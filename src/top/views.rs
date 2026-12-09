//! Quest Spotlight-inspired topology views `[F1]`..`[F6]` and shared header/footer chrome.

use crate::top::canvas::{
    palette, CellCanvas, ConduitSpec, HealthGrade, HitTarget, Rect, Style, ViewTab,
};
use crate::top::model::{
    format_bytes, format_duration_secs, format_rate, AlarmSeverity, ClusterFrame, DvrRingBuffer,
    ProxySample, ScopeViewData, SparklineHistory,
};
use std::collections::{HashMap, HashSet};

pub struct ViewContext<'a> {
    pub tab: ViewTab,
    pub focus_proxy: Option<usize>,
    pub dvr: &'a DvrRingBuffer,
    pub sparks: &'a SparklineHistory,
    pub poll_interval_ms: u64,
    pub phase_tick: u64,
    pub toast: Option<&'a (String, bool)>,
}

pub fn render_screen(canvas: &mut CellCanvas, ctx: &ViewContext<'_>) {
    canvas.clear(palette::text());
    let w = canvas.width();
    let h = canvas.height();
    if w < 24 || h < 10 {
        canvas.draw_str(
            0,
            0,
            w,
            "heliosdb-proxy top: enlarge terminal",
            palette::warn(),
        );
        return;
    }

    let frame = ctx.dvr.active_frame();
    draw_header(canvas, frame, ctx);
    draw_tab_bar(canvas, ctx);

    let body = Rect::new(0, 2, w, h.saturating_sub(3));
    match frame {
        Some(f) => match ctx.tab {
            ViewTab::Topology => draw_topology_view(canvas, body, f, ctx),
            ViewTab::ClusterShards => draw_cluster_shards_view(canvas, body, f, ctx),
            ViewTab::SessionsLocks => draw_sessions_locks_view(canvas, body, f, ctx.focus_proxy),
            ViewTab::SlowSql => draw_slow_sql_view(canvas, body, f, ctx.focus_proxy),
            ViewTab::CacheHeatmap => draw_cache_view(canvas, body, f, ctx.focus_proxy),
            ViewTab::PoolsAndHa => draw_pools_ha_view(canvas, body, f, ctx.focus_proxy),
        },
        None => {
            canvas.draw_box(body, "CONNECTING", palette::border(), palette::title());
            canvas.draw_str(
                2,
                4,
                w.saturating_sub(4),
                "Waiting for first telemetry sample...",
                palette::muted(),
            );
        }
    }

    draw_footer(canvas, ctx);
}

fn draw_header(canvas: &mut CellCanvas, frame: Option<&ClusterFrame>, ctx: &ViewContext<'_>) {
    let w = canvas.width();
    let hdr_bg = Style::fg(palette::TEXT).bg(palette::HEADER_BG).bold();
    canvas.fill_rect(Rect::new(0, 0, w, 1), ' ', hdr_bg);

    let target_label = match frame {
        Some(f) if f.proxies.len() == 1 => f.proxies[0].endpoint.clone(),
        Some(f) => {
            let up = f.proxies.iter().filter(|p| p.reachable).count();
            let focus_str = match ctx.focus_proxy {
                Some(i) if i < f.proxies.len() => format!("focus:{}", f.proxies[i].node_id),
                _ => "ALL FLEET".to_string(),
            };
            format!("cluster {up}/{} ({focus_str})", f.proxies.len())
        }
        None => "connecting".to_string(),
    };

    let title = format!(" HELIOS TOP v{} | {target_label} ", crate::VERSION);
    let mut col = canvas.draw_str(0, 0, w.saturating_sub(28), &title, hdr_bg);

    let (dvr_label, dvr_style) = if ctx.dvr.paused {
        (
            format!(
                "[|| DVR -{}s @ {}]",
                ctx.dvr.offset_from_head,
                frame.map_or("--:--:--", |f| f.captured_at.as_str())
            ),
            Style::fg(palette::AMBER).bg(palette::HEADER_BG).bold(),
        )
    } else {
        (
            format!("[● LIVE {:.1}s]", ctx.poll_interval_ms as f64 / 1000.0),
            Style::fg(palette::GREEN).bg(palette::HEADER_BG).bold(),
        )
    };
    let dvr_x = col.saturating_add(1);
    let written = canvas.draw_str(dvr_x, 0, w.saturating_sub(dvr_x), &dvr_label, dvr_style);
    canvas.register_hit(HitTarget::DvrToggle, Rect::new(dvr_x, 0, written, 1));
    col = dvr_x.saturating_add(written + 2);

    if col + 8 < w {
        let (alarm_str, alarm_style) = match frame.and_then(|f| f.alarms.first()) {
            Some(a) => {
                let (tag, fg) = match a.severity {
                    AlarmSeverity::Critical => ("✖ CRIT", palette::RED),
                    AlarmSeverity::Warning => ("▲ WARN", palette::AMBER),
                    AlarmSeverity::Info => ("i INFO", palette::CYAN),
                };
                (
                    format!("[{tag}: {} - {}]", a.source, a.message),
                    Style::fg(fg).bg(palette::HEADER_BG).bold(),
                )
            }
            None => (
                "[● ALL NOMINAL]".to_string(),
                Style::fg(palette::GREEN).bg(palette::HEADER_BG),
            ),
        };
        let avail = w.saturating_sub(col);
        canvas.draw_str_ellipsis(col, 0, avail, &alarm_str, alarm_style);
    }
}

fn draw_tab_bar(canvas: &mut CellCanvas, ctx: &ViewContext<'_>) {
    let w = canvas.width();
    let bar_bg = Style::fg(palette::MUTED).bg(palette::PANEL_BG);
    canvas.fill_rect(Rect::new(0, 1, w, 1), ' ', bar_bg);

    let mut x = 1u16;
    for (idx, tab) in ViewTab::ALL.iter().enumerate() {
        let text = format!(" F{} {} ", idx + 1, tab.label());
        let tw = text.chars().count() as u16;
        if x + tw + 12 >= w && idx > 0 {
            break;
        }
        let st = if ctx.tab == *tab {
            Style::fg(palette::TEXT).bg(palette::SELECT_BG).bold()
        } else {
            bar_bg
        };
        canvas.draw_str(x, 1, tw, &text, st);
        canvas.register_hit(HitTarget::Tab(*tab), Rect::new(x, 1, tw, 1));
        x = x.saturating_add(tw + 1);
    }

    let tune_btn = " [t] Hot-Tune ";
    let bw = tune_btn.chars().count() as u16;
    if w > bw + 1 {
        let bx = w - bw - 1;
        let bstyle = Style::fg(palette::HEADER_BG).bg(palette::AMBER).bold();
        canvas.draw_str(bx, 1, bw, tune_btn, bstyle);
        canvas.register_hit(HitTarget::TuneOpen, Rect::new(bx, 1, bw, 1));
    }
}

fn draw_footer(canvas: &mut CellCanvas, ctx: &ViewContext<'_>) {
    let w = canvas.width();
    let y = canvas.height() - 1;
    let bg = Style::fg(palette::MUTED).bg(palette::HEADER_BG);
    canvas.fill_rect(Rect::new(0, y, w, 1), ' ', bg);

    if let Some((msg, is_err)) = ctx.toast {
        let fg = if *is_err {
            palette::RED
        } else {
            palette::GREEN
        };
        canvas.draw_str_ellipsis(
            1,
            y,
            w.saturating_sub(2),
            msg,
            Style::fg(fg).bg(palette::HEADER_BG).bold(),
        );
    } else {
        canvas.draw_str_ellipsis(
            1,
            y,
            w.saturating_sub(2),
            "[F1-F6/1-6] Views  [t] Hot-Tune  [Tab/0] Focus  [Space] Pause DVR  [[/]] Rewind  [r] Redraw  [q] Quit",
            bg,
        );
    }
}

fn focused_sample(f: &ClusterFrame, focus: Option<usize>) -> Option<&ProxySample> {
    match focus {
        Some(i) if i < f.proxies.len() => Some(&f.proxies[i]),
        _ => f
            .proxies
            .iter()
            .find(|p| p.reachable)
            .or_else(|| f.proxies.first()),
    }
}

fn scoped_proxies(f: &ClusterFrame, focus: Option<usize>) -> Vec<&ProxySample> {
    match focus {
        Some(i) if i < f.proxies.len() => vec![&f.proxies[i]],
        _ => f.proxies.iter().collect(),
    }
}

fn grade_dot(grade: HealthGrade) -> &'static str {
    match grade {
        HealthGrade::Nominal => "●",
        HealthGrade::Warning => "▲",
        HealthGrade::Critical => "✖",
        HealthGrade::IdleOrHold => "▪",
    }
}

struct LoadBarRow<'a> {
    tag: &'a str,
    addr: &'a str,
    share_pct: f64,
    label_style: Style,
    bar_style: Style,
    tail: &'a str,
}

fn draw_node_load_row(canvas: &mut CellCanvas, x: u16, y: u16, w: u16, row: LoadBarRow<'_>) {
    let left = format!("  {:<7} {:<19} {:>5.1}% ", row.tag, row.addr, row.share_pct);
    let lw = left.chars().count() as u16;
    canvas.draw_str_ellipsis(x, y, w, &left, row.label_style);
    if w > lw + 10 {
        canvas.draw_gauge(
            x + lw,
            y,
            8,
            (row.share_pct / 100.0).clamp(0.0, 1.0),
            row.bar_style,
        );
        canvas.draw_str_ellipsis(
            x + lw + 9,
            y,
            w.saturating_sub(lw + 9),
            row.tail,
            palette::muted(),
        );
    }
}

fn proxy_node_shares(
    p: &ProxySample,
    db_map: &HashMap<&str, &crate::admin::db_vitals::NodeDbVitals>,
) -> Vec<f64> {
    let rep_cnt = p
        .nodes
        .iter()
        .filter(|n| !(n.write_leader || n.role.eq_ignore_ascii_case("primary")))
        .filter(|n| n.healthy && n.enabled)
        .count()
        .max(1) as f64;
    let weights: Vec<f64> = p
        .nodes
        .iter()
        .map(|n| {
            let is_pri = n.write_leader || n.role.eq_ignore_ascii_case("primary");
            let dv = db_map.get(n.address.as_str()).copied();
            dv.and_then(|d| d.commit_tps)
                .filter(|&t| t > 0.5)
                .or_else(|| {
                    p.node_sql_stats
                        .get(&n.address)
                        .map(|(c, _)| *c as f64)
                        .filter(|&c| c > 0.0)
                })
                .unwrap_or_else(|| {
                    if is_pri {
                        p.primary_qps
                    } else if n.healthy && n.enabled {
                        p.offload_read_qps / rep_cnt
                    } else {
                        0.0
                    }
                })
        })
        .collect();
    let sum: f64 = weights.iter().sum();
    if sum > 0.0 {
        return weights.into_iter().map(|w| (w / sum) * 100.0).collect();
    }
    let healthy_cnt = p.nodes.iter().filter(|n| n.healthy && n.enabled).count();
    p.nodes
        .iter()
        .map(|n| {
            if healthy_cnt > 0 && n.healthy && n.enabled {
                100.0 / healthy_cnt as f64
            } else {
                0.0
            }
        })
        .collect()
}

fn draw_proxy_node_bars(
    canvas: &mut CellCanvas,
    p: &ProxySample,
    db_map: &HashMap<&str, &crate::admin::db_vitals::NodeDbVitals>,
    area: Rect,
    y: &mut u16,
    seen: &mut HashSet<String>,
) {
    let shares = proxy_node_shares(p, db_map);
    for (n, share_pct) in p.nodes.iter().zip(shares) {
        if *y >= area.y + area.h {
            break;
        }
        seen.insert(n.address.clone());
        let dv = db_map.get(n.address.as_str()).copied();
        let tps = dv.and_then(|d| d.commit_tps).unwrap_or(0.0);
        let waits = dv.map_or(0, |d| d.lock_waiting_sessions + d.io_waiting_sessions);
        let sql_avg = p.node_sql_stats.get(&n.address).map_or(0.0, |(_, a)| *a);
        let lag = n.lag_bytes.map_or("-".into(), format_bytes);
        let tag = if n.write_leader { "leader" } else { &n.role };
        let tail = format!(
            "tps={tps:.0} rtt={:.1}ms sql={sql_avg:.1}ms w={waits} lag={lag}",
            n.latency_ms
        );
        let (lbl_st, bar_st) = if !n.healthy {
            (palette::crit(), palette::crit())
        } else if waits > 0 {
            (palette::warn(), palette::warn())
        } else {
            (palette::text(), palette::ok())
        };
        draw_node_load_row(
            canvas,
            area.x,
            *y,
            area.w,
            LoadBarRow {
                tag,
                addr: &n.address,
                share_pct,
                label_style: lbl_st,
                bar_style: bar_st,
                tail: &tail,
            },
        );
        *y += 1;
    }
}

fn draw_unseen_worker_bars(
    canvas: &mut CellCanvas,
    db_nodes: &[crate::admin::db_vitals::NodeDbVitals],
    area: Rect,
    y: &mut u16,
    seen: &mut HashSet<String>,
) {
    let unseen: Vec<&crate::admin::db_vitals::NodeDbVitals> = db_nodes
        .iter()
        .filter(|dn| !seen.contains(&dn.address))
        .collect();
    let wrk_sum: f64 = unseen
        .iter()
        .map(|dn| {
            dn.commit_tps
                .filter(|&t| t > 0.5)
                .or(dn.blks_hit_per_sec)
                .unwrap_or(0.0)
        })
        .sum();
    for dn in unseen {
        if !seen.insert(dn.address.clone()) || *y >= area.y + area.h {
            continue;
        }
        let w = dn
            .commit_tps
            .filter(|&t| t > 0.5)
            .or(dn.blks_hit_per_sec)
            .unwrap_or(0.0);
        let share_pct = if wrk_sum > 0.0 {
            (w / wrk_sum) * 100.0
        } else {
            100.0
        };
        let waits = dn.lock_waiting_sessions + dn.io_waiting_sessions;
        let tail = format!(
            "tps={:.0} rtt={:.1}ms blkhit={}/s w={waits}",
            dn.commit_tps.unwrap_or(0.0),
            dn.probe_latency_ms,
            bare_rate(dn.blks_hit_per_sec.unwrap_or(0.0))
        );
        let (lbl_st, bar_st) = if !dn.reachable {
            (palette::crit(), palette::crit())
        } else if waits > 0 {
            (palette::warn(), palette::warn())
        } else {
            (palette::text(), palette::ok())
        };
        draw_node_load_row(
            canvas,
            area.x,
            *y,
            area.w,
            LoadBarRow {
                tag: "worker",
                addr: &dn.address,
                share_pct,
                label_style: lbl_st,
                bar_style: bar_st,
                tail: &tail,
            },
        );
        *y += 1;
    }
}

fn bare_rate(v: f64) -> String {
    format_rate(v).trim_end_matches("/s").to_string()
}

struct BackendCardSpec {
    title_tag: String,
    address: String,
    is_primary_style: bool,
    show_lag: bool,
    healthy: bool,
    enabled: bool,
    circuit: Option<String>,
    latency_ms: f64,
    sql_avg_ms: Option<f64>,
    lag_bytes: Option<u64>,
    replay_lsn: Option<String>,
    conns_in_use: Option<usize>,
    conns_limit: Option<usize>,
    pipe_label: String,
    pipe_rate: Option<f64>,
    extra_line: Option<String>,
}

fn collect_cards_for_proxy(
    p: &ProxySample,
    db_map: &HashMap<&str, &crate::admin::db_vitals::NodeDbVitals>,
    include_proxy_tag: bool,
    cards: &mut Vec<BackendCardSpec>,
    seen_addrs: &mut HashSet<String>,
) {
    let prefix = if include_proxy_tag {
        let short_id = p.node_id.strip_suffix("-proxy").unwrap_or(&p.node_id);
        format!("{short_id}:")
    } else {
        String::new()
    };

    if let Some(sh) = p
        .sharding
        .as_ref()
        .filter(|s| s.enabled && !s.shards.is_empty())
    {
        for s in &sh.shards {
            if !seen_addrs.insert(s.primary.clone()) {
                continue;
            }
            let pnode = p.nodes.iter().find(|n| n.address == s.primary);
            let dv = db_map.get(s.primary.as_str()).copied();
            let healthy = pnode
                .map(|n| n.healthy)
                .unwrap_or_else(|| dv.is_some_and(|d| d.reachable));
            let enabled = pnode.is_none_or(|n| n.enabled);
            let circuit = pnode.and_then(|n| n.circuit.clone());
            let latency_ms = pnode
                .map(|n| n.latency_ms)
                .filter(|&ms| ms > 0.0)
                .or_else(|| dv.map(|d| d.probe_latency_ms))
                .unwrap_or(0.0);
            let sql_avg_ms = p
                .node_sql_stats
                .get(&s.primary)
                .filter(|(c, _)| *c > 0)
                .map(|(_, a)| *a);
            let pipe_label = if !healthy {
                "DOWN".to_string()
            } else if !s.writable {
                "HOLD".to_string()
            } else if s.queries > 0 {
                format!("{:.0}%", s.share_pct)
            } else {
                "SHARD".to_string()
            };
            let pipe_rate = if s.share_pct > 0.0 {
                p.total_qps * (s.share_pct / 100.0)
            } else if !healthy {
                0.0
            } else {
                p.total_qps / (sh.shards.len().max(1) as f64)
            };
            let nano_badge = if s.is_nano { " | NANO" } else { "" };
            let ro_title = if s.replicas.is_empty() {
                String::new()
            } else {
                format!(" (+{}ro)", s.replicas.len())
            };
            cards.push(BackendCardSpec {
                title_tag: format!("◆ {prefix}{}{ro_title}", s.id),
                address: s.primary.clone(),
                is_primary_style: s.writable,
                show_lag: false,
                healthy,
                enabled,
                circuit,
                latency_ms,
                sql_avg_ms,
                lag_bytes: pnode.and_then(|n| n.lag_bytes),
                replay_lsn: pnode.and_then(|n| n.replay_lsn.clone()),
                conns_in_use: pnode.and_then(|n| n.conns_in_use),
                conns_limit: pnode.and_then(|n| n.conns_limit),
                pipe_label,
                pipe_rate: Some(pipe_rate),
                extra_line: Some(format!(
                    "Slots:{} ({:.1}%) | Reqs:{} | Ep:{}{nano_badge}",
                    s.slot_count, s.share_pct, s.queries, s.authority_epoch
                )),
            });
            let total_ro: usize = sh
                .shards
                .iter()
                .map(|x| x.replicas.len())
                .sum::<usize>()
                .max(1);
            for rep in &s.replicas {
                if !seen_addrs.insert(rep.clone()) {
                    continue;
                }
                let rnode = p.nodes.iter().find(|n| n.address == *rep);
                let rdv = db_map.get(rep.as_str()).copied();
                let rhealthy = rnode
                    .map(|n| n.healthy)
                    .unwrap_or_else(|| rdv.is_some_and(|d| d.reachable));
                let rlatency = rnode
                    .map(|n| n.latency_ms)
                    .filter(|&ms| ms > 0.0)
                    .or_else(|| rdv.map(|d| d.probe_latency_ms))
                    .unwrap_or(0.0);
                let rsql_avg = p
                    .node_sql_stats
                    .get(rep)
                    .filter(|(c, _)| *c > 0)
                    .map(|(_, a)| *a);
                let rrate = if rhealthy {
                    p.offload_read_qps / (total_ro as f64)
                } else {
                    0.0
                };
                cards.push(BackendCardSpec {
                    title_tag: format!("◆ {prefix}{}-ro", s.id),
                    address: rep.clone(),
                    is_primary_style: false,
                    show_lag: true,
                    healthy: rhealthy,
                    enabled: rnode.is_none_or(|n| n.enabled),
                    circuit: rnode.and_then(|n| n.circuit.clone()),
                    latency_ms: rlatency,
                    sql_avg_ms: rsql_avg,
                    lag_bytes: rnode.and_then(|n| n.lag_bytes),
                    replay_lsn: rnode.and_then(|n| n.replay_lsn.clone()),
                    conns_in_use: rnode.and_then(|n| n.conns_in_use),
                    conns_limit: rnode.and_then(|n| n.conns_limit),
                    pipe_label: if rhealthy { "RO ok" } else { "DOWN" }.to_string(),
                    pipe_rate: Some(rrate),
                    extra_line: Some(format!("Shard:{} standby | Ep:{}", s.id, s.authority_epoch)),
                });
            }
        }
        return;
    }

    let replica_count = p
        .nodes
        .iter()
        .filter(|n| !(n.write_leader || n.role.eq_ignore_ascii_case("primary")))
        .filter(|n| n.healthy && n.enabled)
        .count()
        .max(1);
    for n in &p.nodes {
        if !seen_addrs.insert(n.address.clone()) {
            continue;
        }
        let is_pri = n.write_leader || n.role.eq_ignore_ascii_case("primary");
        let pipe_label = if is_pri {
            "WR+TR"
        } else if n.healthy {
            "RO ok"
        } else {
            "DOWN"
        };
        let pipe_rate = if is_pri {
            p.primary_qps
        } else if n.healthy && n.enabled {
            p.offload_read_qps / (replica_count as f64)
        } else {
            0.0
        };
        let sql_avg_ms = p
            .node_sql_stats
            .get(&n.address)
            .filter(|(c, _)| *c > 0)
            .map(|(_, a)| *a);
        cards.push(BackendCardSpec {
            title_tag: if is_pri {
                format!("★ {prefix}PRI")
            } else {
                format!("{prefix}REP")
            },
            address: n.address.clone(),
            is_primary_style: is_pri,
            show_lag: !is_pri,
            healthy: n.healthy,
            enabled: n.enabled,
            circuit: n.circuit.clone(),
            latency_ms: n.latency_ms,
            sql_avg_ms,
            lag_bytes: n.lag_bytes,
            replay_lsn: n.replay_lsn.clone(),
            conns_in_use: n.conns_in_use,
            conns_limit: n.conns_limit,
            pipe_label: pipe_label.to_string(),
            pipe_rate: Some(pipe_rate),
            extra_line: None,
        });
    }
}

fn draw_topology_view(
    canvas: &mut CellCanvas,
    area: Rect,
    f: &ClusterFrame,
    ctx: &ViewContext<'_>,
) {
    if area.h < 6 {
        return;
    }
    let scope: ScopeViewData = f.diagnose_scope(ctx.focus_proxy);
    let diag_h = if area.h >= 14 { 1 } else { 0 };
    let spark_h = if area.h >= 19 { 4 } else { 0 };
    let main_y = area.y + diag_h;
    let main_h = area.h.saturating_sub(diag_h + spark_h);

    // 0. TOP PERFORMANCE FACTOR DIAGNOSIS STRIP
    if diag_h == 1 {
        let strip_bg = palette::PANEL_BG;
        canvas.fill_rect(
            Rect::new(0, area.y, area.w, 1),
            ' ',
            Style::fg(palette::TEXT).bg(strip_bg),
        );
        let wire_badge = format!(
            " Wire RX:{}/s TX:{}/s ",
            format_bytes(scope.bytes_in_per_sec as u64),
            format_bytes(scope.bytes_out_per_sec as u64)
        );
        let wire_w = (wire_badge.chars().count() as u16).min(area.w / 3);
        let head_w = area.w.saturating_sub(wire_w + 1);
        let head_txt = format!(" {} {}", grade_dot(scope.headline_grade), scope.headline);
        canvas.draw_str_ellipsis(
            0,
            area.y,
            head_w,
            &head_txt,
            scope.headline_grade.style().bg(strip_bg),
        );
        if area.w >= 64 && wire_w > 4 {
            canvas.draw_str(
                area.w.saturating_sub(wire_w),
                area.y,
                wire_w,
                &wire_badge,
                Style::fg(palette::CYAN).bg(strip_bg),
            );
        }
    }

    // 3 architectural tiers + 2 animated conduit gutters
    let pipe_w = if area.w >= 116 { 6u16 } else { 5u16 };
    let avail = area.w.saturating_sub(pipe_w * 2);
    let left_w = ((avail as u32 * 30) / 100).max(24) as u16;
    let center_w = ((avail as u32 * 34) / 100).max(28) as u16;
    let right_w = avail.saturating_sub(left_w + center_w).max(22);

    let x_left = 0u16;
    let x_pipe1 = x_left + left_w;
    let x_center = x_pipe1 + pipe_w;
    let x_pipe2 = x_center + center_w;
    let x_right = x_pipe2 + pipe_w;

    // 1. LEFT TIER: Ingress & Traffic + Graded Performance Factors
    let gw_h = if main_h >= 16 {
        7u16
    } else {
        (main_h / 2).max(4)
    };
    let fac_h = main_h.saturating_sub(gw_h);
    let gw_rect = Rect::new(x_left, main_y, left_w, gw_h);
    canvas.draw_box(
        gw_rect,
        "INGRESS & TRAFFIC",
        palette::border(),
        palette::title(),
    );
    let gwi = gw_rect.inner();
    if gwi.h >= 1 {
        let mut active_gws = Vec::new();
        let scoped_px = if scope.is_multi_fleet {
            f.proxies.iter().collect()
        } else {
            scoped_proxies(f, ctx.focus_proxy)
        };
        if scoped_px.iter().any(|p| p.http_enabled) {
            active_gws.push("HTTP");
        }
        if scoped_px.iter().any(|p| p.graphql_enabled) {
            active_gws.push("GQL");
        }
        if scoped_px.iter().any(|p| p.mcp_enabled) {
            active_gws.push("MCP");
        }
        let gw_line = if active_gws.is_empty() {
            "Gw    : PG-Wire only".to_string()
        } else {
            format!("Gw    : PG + {}", active_gws.join("/"))
        };
        let sql_mix = if scope.read_sql_pct > 0.0 {
            format!(
                "SQL   : {} ({:.0}%R/{:.0}%W)",
                format_rate(scope.total_qps),
                scope.read_sql_pct,
                (100.0 - scope.read_sql_pct).max(0.0)
            )
        } else {
            format!("QPS   : {}", format_rate(scope.total_qps))
        };
        let split_line = if scope.rate_limited_qps > 0.1 {
            format!(
                "Split : {}c {}ro {}pri RL-{}",
                bare_rate(scope.cache_hit_qps),
                bare_rate(scope.offload_qps),
                bare_rate(scope.primary_qps),
                bare_rate(scope.rate_limited_qps),
            )
        } else {
            format!(
                "Split : {}c | {}ro | {}pri",
                bare_rate(scope.cache_hit_qps),
                bare_rate(scope.offload_qps),
                bare_rate(scope.primary_qps),
            )
        };
        let rows = [
            (
                format!(
                    "Client: {} open ({}a/{}w)",
                    scope.sessions_open, scope.sessions_active, scope.sessions_waiting
                ),
                if scope.sessions_waiting > 0 {
                    palette::warn()
                } else {
                    palette::text()
                },
            ),
            (gw_line, palette::muted()),
            (
                format!(
                    "Wire  : {}/s in | {}/s out",
                    format_bytes(scope.bytes_in_per_sec as u64),
                    format_bytes(scope.bytes_out_per_sec as u64)
                ),
                Style::fg(palette::CYAN),
            ),
            (sql_mix, palette::text().bold()),
            (split_line, palette::text()),
        ];
        for (i, (line, st)) in rows.into_iter().enumerate() {
            let y = gwi.y + i as u16;
            if y >= gwi.y + gwi.h {
                break;
            }
            canvas.draw_str_ellipsis(gwi.x, y, gwi.w, &line, st);
        }
    }

    if fac_h >= 4 {
        let fac_rect = Rect::new(x_left, main_y + gw_h, left_w, fac_h);
        canvas.draw_box(
            fac_rect,
            "PERFORMANCE FACTORS",
            palette::border(),
            palette::title(),
        );
        let fi = fac_rect.inner();
        let mut fy = fi.y;
        for fac in &scope.factors {
            if fy >= fi.y + fi.h {
                break;
            }
            let dot = grade_dot(fac.grade);
            let line = format!("{dot} {} {}", fac.name.trim_end(), fac.summary);
            let st = match fac.grade {
                HealthGrade::Nominal => palette::text(),
                HealthGrade::IdleOrHold => palette::muted(),
                HealthGrade::Warning => palette::warn(),
                HealthGrade::Critical => palette::crit(),
            };
            canvas.draw_str_ellipsis(fi.x, fy, fi.w, &line, st);
            fy += 1;
        }
        if fy < fi.y + fi.h {
            fy += 1;
        }
        if fy < fi.y + fi.h && fi.w >= 16 {
            let buf_r = scope.db_cluster.buffer_hit_ratio.unwrap_or(0.0);
            let label = format!("BufHit {:>5.1}% ", buf_r * 100.0);
            let lw = label.chars().count() as u16;
            canvas.draw_str(fi.x, fy, lw, &label, palette::muted());
            let gw = fi.w.saturating_sub(lw);
            if gw >= 5 {
                let gst = if buf_r >= 0.95 {
                    palette::ok()
                } else {
                    palette::warn()
                };
                canvas.draw_gauge(fi.x + lw, fy, gw, buf_r, gst);
            }
            fy += 1;
        }
        if fy < fi.y + fi.h && fi.w >= 16 {
            let r_pct = scope.pool_reuse_ratio;
            let label = format!("PoolRx {:>5.1}% ", r_pct * 100.0);
            let lw = label.chars().count() as u16;
            canvas.draw_str(fi.x, fy, lw, &label, palette::muted());
            let gw = fi.w.saturating_sub(lw);
            if gw >= 5 {
                canvas.draw_gauge(fi.x + lw, fy, gw, r_pct, Style::fg(palette::CYAN));
            }
        }
    }

    // 2. CONDUIT: Gateways -> Proxy
    let ingress_grade = if scope.headline_grade == HealthGrade::Critical {
        HealthGrade::Critical
    } else if scope.rate_limited_qps > 0.1 || scope.sessions_waiting > 0 {
        HealthGrade::Warning
    } else {
        HealthGrade::Nominal
    };
    canvas.draw_conduit(ConduitSpec {
        x1: x_pipe1,
        y: main_y + (main_h / 3).max(2),
        x2: x_center.saturating_sub(1),
        label: &format_rate(scope.total_qps),
        rate_qps: scope.total_qps,
        grade: ingress_grade,
        phase_tick: ctx.phase_tick,
    });

    // 3. CENTER TIER: Focused Proxy Pipeline OR Reconciled Multi-Proxy Fleet Pipeline
    let center_rect = Rect::new(x_center, main_y, center_w, main_h);
    let rep = focused_sample(f, ctx.focus_proxy);
    if scope.is_multi_fleet {
        let title = format!("FLEET PIPELINE ({} proxies | Tab focus)", f.proxies.len());
        canvas.draw_box(center_rect, &title, palette::border(), palette::title());
        let ci = center_rect.inner();
        let per_rows: u16 = if (f.proxies.len() as u16) * 5 <= ci.h {
            5
        } else {
            4
        };
        for (idx, p) in f.proxies.iter().enumerate() {
            let py = ci.y + (idx as u16) * per_rows;
            if py >= ci.y + ci.h {
                break;
            }
            let st = if !p.reachable || p.circuit_open_nodes > 0 {
                palette::crit()
            } else if p.draining || p.sessions_waiting > 0 {
                palette::warn()
            } else {
                palette::ok()
            };
            let status_word = if !p.reachable {
                "DOWN"
            } else if p.draining {
                "DRAIN"
            } else {
                "OK"
            };
            let row1 = format!(
                "[{}] {} {} {} | {}",
                idx + 1,
                p.node_id,
                grade_dot(if p.reachable {
                    HealthGrade::Nominal
                } else {
                    HealthGrade::Critical
                }),
                status_word,
                format_rate(p.total_qps)
            );
            canvas.draw_str_ellipsis(ci.x, py, ci.w, &row1, st);
            canvas.register_hit(
                HitTarget::ProxyFocus(Some(idx)),
                Rect::new(ci.x, py, ci.w, per_rows.saturating_sub(1).max(1)),
            );

            if py + 1 < ci.y + ci.h {
                let lat_line = if p.sql_avg_ms > 0.0 {
                    format!(
                        "  SQL {:.1}ms avg / {:.1} p99 | RTT {:.1}ms",
                        p.sql_avg_ms, p.sql_p99_ms, p.avg_node_latency_ms
                    )
                } else {
                    format!(
                        "  Probe RTT {:.1}ms | max {:.1}ms",
                        p.avg_node_latency_ms, p.max_node_latency_ms
                    )
                };
                let lst = if p.sql_avg_ms >= 15.0 {
                    palette::warn()
                } else {
                    palette::text()
                };
                canvas.draw_str_ellipsis(ci.x, py + 1, ci.w, &lat_line, lst);
            }
            if py + 2 < ci.y + ci.h {
                let route_s = if let Some(sh) = p.sharding.as_ref().filter(|s| s.enabled) {
                    format!(
                        "  SHARD v{} ({}shd, Gini {:.2}) | Scat {}",
                        sh.map_version,
                        sh.shards.len(),
                        sh.gini_coefficient,
                        format_rate(sh.scatter_qps)
                    )
                } else {
                    let ro = if p.total_qps > 0.5 {
                        (p.offload_read_qps / p.total_qps * 100.0).clamp(0.0, 100.0)
                    } else {
                        0.0
                    };
                    format!(
                        "  LB={} | RO {:.0}% | TR:{}",
                        p.load_balancer, ro, p.tr_mode
                    )
                };
                canvas.draw_str_ellipsis(ci.x, py + 2, ci.w, &route_s, palette::muted());
            }
            if py + 3 < ci.y + ci.h {
                let cache_s = if p.cache_enabled {
                    format!(
                        "{:.0}%h({}/s inv)",
                        p.cache_hit_ratio * 100.0,
                        bare_rate(p.cache_inval_per_sec)
                    )
                } else {
                    "OFF".into()
                };
                let pool_s = format!(
                    "  Cache:{cache_s} | Pool {}/{}i ({:.0}%rx)",
                    p.backend_conns_in_use,
                    p.pool_idle,
                    p.pool_reuse_ratio * 100.0
                );
                canvas.draw_str_ellipsis(ci.x, py + 3, ci.w, &pool_s, palette::muted());
            }
            if per_rows >= 5 && py + 4 < ci.y + ci.h && idx + 1 < f.proxies.len() {
                canvas.draw_hline(ci.x, py + 4, ci.w, palette::border());
            }
        }
    } else {
        let sha_short = rep
            .map(|p| p.config_sha256.chars().take(7).collect::<String>())
            .unwrap_or_else(|| "-------".to_string());
        let tr_badge = if rep.is_some_and(|p| p.tr_enabled) {
            "TR:ON"
        } else {
            "TR:OFF"
        };
        let pname = rep.map_or("proxy", |p| p.node_id.as_str());
        let center_title = format!("PROXY: {pname} #{sha_short} ({tr_badge})");
        canvas.draw_box(
            center_rect,
            &center_title,
            palette::border(),
            palette::title(),
        );
        let ci = center_rect.inner();
        if ci.h >= 4 {
            let mut cy = ci.y;
            // Stage 1: Rate Limit & Admission Guard
            let rl_cap: u32 = rep.map(|p| p.rate_limit_qps_cap).unwrap_or(0);
            let rl_status = if rep.is_some_and(|p| p.rate_limit_enabled) {
                format!(
                    "ON ({rl_cap}/s, {}w)",
                    rep.map_or(0, |p| p.rate_limit_waiting)
                )
            } else {
                "OFF".to_string()
            };
            let t_cnt: usize = rep.map(|p| p.tenants.len()).unwrap_or(0);
            canvas.draw_str_ellipsis(
                ci.x,
                cy,
                ci.w,
                &format!(
                    "1. GUARD: RL {rl_status} | Ten {t_cnt} | Rej {}",
                    scope.sessions_rejected_total
                ),
                palette::text(),
            );
            cy += 1;
            if cy < ci.y + ci.h {
                canvas.draw_hline(ci.x, cy, ci.w, palette::border());
                cy += 1;
            }
            // Stage 2: SQL Execution Latency vs Network Probe RTT
            if cy < ci.y + ci.h {
                let lat_st = if scope.sql_avg_ms >= 60.0 || scope.sql_p99_ms >= 200.0 {
                    palette::crit()
                } else if scope.sql_avg_ms >= 15.0 || scope.sql_p99_ms >= 50.0 {
                    palette::warn()
                } else {
                    palette::ok()
                };
                canvas.draw_str_ellipsis(
                    ci.x,
                    cy,
                    ci.w,
                    &format!(
                        "2. SQL LAT: {:.1}ms avg | p50 {:.1} | p99 {:.1}",
                        scope.sql_avg_ms, scope.sql_p50_ms, scope.sql_p99_ms
                    ),
                    lat_st,
                );
                cy += 1;
            }
            if cy < ci.y + ci.h {
                canvas.draw_str_ellipsis(
                    ci.x,
                    cy,
                    ci.w,
                    &format!(
                        "   ProbeRTT: {:.1}ms | Slow: {} | Err: {}",
                        scope.avg_rtt_ms, scope.slow_queries_total, scope.sql_errors_total
                    ),
                    if scope.sql_errors_total > 0 {
                        palette::warn()
                    } else {
                        palette::muted()
                    },
                );
                cy += 1;
            }
            if cy < ci.y + ci.h {
                canvas.draw_hline(ci.x, cy, ci.w, palette::border());
                cy += 1;
            }
            // Stage 3: Query Cache Efficacy & Invalidation Churn
            if cy < ci.y + ci.h {
                if scope.cache_enabled {
                    let cst = if scope.total_qps >= 5.0 && scope.cache_hit_ratio < 0.10 {
                        palette::warn()
                    } else {
                        palette::ok()
                    };
                    canvas.draw_str_ellipsis(
                        ci.x,
                        cy,
                        ci.w,
                        &format!(
                            "3. CACHE: {:.1}% hit ({}) | Mem {}",
                            scope.cache_hit_ratio * 100.0,
                            format_rate(scope.cache_hit_qps),
                            format_bytes(scope.cache_bytes),
                        ),
                        cst,
                    );
                    cy += 1;
                    if cy < ci.y + ci.h {
                        let inv_s = bare_rate(scope.cache_inval_per_sec);
                        let skp_s = bare_rate(scope.cache_skip_qps);
                        let sf = rep.map_or(0, |p| p.single_flight_collapsed_total);
                        canvas.draw_str_ellipsis(
                            ci.x,
                            cy,
                            ci.w,
                            &format!("   Inval:{inv_s}/s | Skip:{skp_s}/s | SF:{sf}"),
                            palette::muted(),
                        );
                        cy += 1;
                    }
                    if cy < ci.y + ci.h && ci.w >= 16 {
                        canvas.draw_gauge(
                            ci.x + 3,
                            cy,
                            ci.w.saturating_sub(6).min(24),
                            scope.cache_hit_ratio,
                            if scope.cache_hit_ratio < 0.10 && scope.total_qps >= 5.0 {
                                palette::warn()
                            } else {
                                palette::ok()
                            },
                        );
                        cy += 1;
                    }
                } else {
                    canvas.draw_str_ellipsis(
                        ci.x,
                        cy,
                        ci.w,
                        "3. CACHE: disabled ([t] Cache to enable)",
                        palette::muted(),
                    );
                    cy += 1;
                }
            }
            if cy < ci.y + ci.h {
                canvas.draw_hline(ci.x, cy, ci.w, palette::border());
                cy += 1;
            }
            // Stage 4: Router / Sharding / HA HoldGate / TR Journal
            let active_sharding = rep.and_then(|p| p.sharding.as_ref()).filter(|s| s.enabled);
            if cy < ci.y + ci.h {
                if let Some(sh) = active_sharding {
                    let st = if sh.in_doubt_2pc > 0 || sh.handover_ranges_active > 0 {
                        palette::warn()
                    } else {
                        palette::text()
                    };
                    let engine_prefix = if sh.backend_engine == "heliosdb-nano" {
                        "1-hop NANO "
                    } else {
                        ""
                    };
                    canvas.draw_str_ellipsis(
                        ci.x,
                        cy,
                        ci.w,
                        &format!(
                            "4. ROUTE: {engine_prefix}SHARD v{} ({}shd | Gini {:.2})",
                            sh.map_version,
                            sh.shards.len(),
                            sh.gini_coefficient
                        ),
                        st,
                    );
                } else {
                    let lb = rep.map_or("static", |p| p.load_balancer.as_str());
                    let hold = rep.map_or("open", |p| p.switchover_state.as_str());
                    let held_n = rep.map_or(0, |p| p.switchover_held_requests);
                    canvas.draw_str_ellipsis(
                        ci.x,
                        cy,
                        ci.w,
                        &format!("4. ROUTE: LB={lb} | Hold={hold}({held_n})"),
                        if hold.eq_ignore_ascii_case("holding") {
                            palette::warn()
                        } else {
                            palette::text()
                        },
                    );
                }
                cy += 1;
            }
            if cy < ci.y + ci.h {
                if let Some(sh) = active_sharding {
                    let hold = rep.map_or("open", |p| p.switchover_state.as_str());
                    let mode_s = if sh.two_phase_mode == "auto_1pc_nano" {
                        "auto(1PC)".to_string()
                    } else {
                        format!("{}", sh.in_doubt_2pc)
                    };
                    let hold_s = if sh.handover_ranges_active > 0 {
                        format!("NSHRD001({})", sh.handover_ranges_active)
                    } else {
                        hold.to_string()
                    };
                    let ro_s = if sh.shards.iter().any(|s| !s.replicas.is_empty())
                        || scope.offload_qps > 0.0
                    {
                        format!(" | RO:{}", format_rate(scope.offload_qps))
                    } else {
                        String::new()
                    };
                    canvas.draw_str_ellipsis(
                        ci.x,
                        cy,
                        ci.w,
                        &format!(
                            "   Scat: {} | 2PC:{mode_s}{ro_s} | Hold:{hold_s}",
                            format_rate(sh.scatter_qps),
                        ),
                        if sh.in_doubt_2pc > 0 || sh.handover_ranges_active > 0 {
                            palette::warn()
                        } else {
                            palette::muted()
                        },
                    );
                } else {
                    let tr_m = rep.map_or("none", |p| p.tr_mode.as_str());
                    let rep_ok = rep.map_or(0, |p| p.tr_replayed_total);
                    let rep_fail = rep.map_or(0, |p| p.tr_replay_failures_total);
                    let j_c = rep.map_or(0, |p| p.tr_journal_committed);
                    canvas.draw_str_ellipsis(
                        ci.x,
                        cy,
                        ci.w,
                        &format!("   TR({tr_m}): {j_c} tx | {rep_ok}ok/{rep_fail}fail"),
                        if rep_fail > 0 {
                            palette::warn()
                        } else {
                            palette::muted()
                        },
                    );
                }
                cy += 1;
            }
            if cy < ci.y + ci.h {
                canvas.draw_hline(ci.x, cy, ci.w, palette::border());
                cy += 1;
            }
            // Stage 5: Connection Pools, Multiplexing & Circuit Breaker
            if cy < ci.y + ci.h {
                let pm = rep.map_or("session", |p| p.pool_mode.as_str());
                canvas.draw_str_ellipsis(
                    ci.x,
                    cy,
                    ci.w,
                    &format!(
                        "5. POOLS({pm}): {}a/{}i | {:.0}% reuse",
                        scope.backend_in_use,
                        scope.pool_idle,
                        scope.pool_reuse_ratio * 100.0
                    ),
                    palette::text(),
                );
                cy += 1;
            }
            if cy < ci.y + ci.h {
                let open_cb = rep.map_or(0, |p| p.circuit_open_nodes);
                let cb_on = rep.is_some_and(|p| p.circuit_enabled);
                let cb_txt = if !cb_on {
                    "CB:off".to_string()
                } else if open_cb > 0 {
                    format!("CB:{open_cb} OPEN!")
                } else {
                    "CB:OK".to_string()
                };
                canvas.draw_str_ellipsis(
                    ci.x,
                    cy,
                    ci.w,
                    &format!(
                        "   Reuse:{} | Waits:{} T/O:{} | {cb_txt}",
                        scope.pool_reuses_total,
                        scope.backend_slot_waits_total,
                        scope.pool_acquire_timeouts_total,
                    ),
                    if open_cb > 0 {
                        palette::crit()
                    } else if scope.backend_slot_waits_total > 0
                        || scope.pool_acquire_timeouts_total > 0
                    {
                        palette::warn()
                    } else {
                        palette::muted()
                    },
                );
            }
        }
    }

    // 4. RIGHT TIER + PIPES: Backend Databases, Shards, Workers & Internal Vitals
    let db_map: HashMap<&str, &crate::admin::db_vitals::NodeDbVitals> = scope
        .db_nodes
        .iter()
        .map(|d| (d.address.as_str(), d))
        .collect();
    let mut cards: Vec<BackendCardSpec> = Vec::new();
    let mut seen_addrs: HashSet<String> = HashSet::new();

    if scope.is_multi_fleet {
        for p in &f.proxies {
            collect_cards_for_proxy(p, &db_map, true, &mut cards, &mut seen_addrs);
        }
    } else if let Some(p) = rep {
        collect_cards_for_proxy(p, &db_map, false, &mut cards, &mut seen_addrs);
    }

    for dn in &scope.db_nodes {
        if !seen_addrs.insert(dn.address.clone()) {
            continue;
        }
        let is_direct_worker =
            !cards.is_empty() && dn.configured_role.eq_ignore_ascii_case("direct");
        let is_pri = dn.in_recovery == Some(false) && !is_direct_worker;
        let flow = dn
            .commit_tps
            .filter(|&c| c > 0.1)
            .or(dn.blks_hit_per_sec)
            .unwrap_or(0.0);
        cards.push(BackendCardSpec {
            title_tag: if is_direct_worker {
                "◈ WRK".to_string()
            } else if is_pri {
                "★ PRI".to_string()
            } else {
                "REP".to_string()
            },
            address: dn.address.clone(),
            is_primary_style: is_pri || is_direct_worker,
            show_lag: !is_pri && !is_direct_worker,
            healthy: dn.reachable,
            enabled: true,
            circuit: None,
            latency_ms: dn.probe_latency_ms,
            sql_avg_ms: None,
            lag_bytes: dn.standby_lag_bytes.map(|b| b.max(0) as u64),
            replay_lsn: None,
            conns_in_use: None,
            conns_limit: None,
            pipe_label: if !dn.reachable {
                "DOWN".to_string()
            } else if is_direct_worker {
                "DB-SHD".to_string()
            } else if is_pri {
                "WR+TR".to_string()
            } else {
                "RO ok".to_string()
            },
            pipe_rate: Some(flow),
            extra_line: None,
        });
    }

    if cards.is_empty() {
        let r = Rect::new(x_right, main_y, right_w, main_h);
        canvas.draw_box(r, "DATABASE NODES", palette::border(), palette::title());
        canvas.draw_str(
            r.x + 2,
            r.y + 2,
            right_w.saturating_sub(4),
            "No backend nodes reported",
            palette::muted(),
        );
    } else {
        let min_card_h = if cards.len() > 6 && main_h >= 20 {
            3u16
        } else {
            4u16
        };
        let max_cards = (main_h / min_card_h).max(1) as usize;
        let show = cards.len().min(max_cards);
        let overflow = cards.len().saturating_sub(show);
        let footer_h = if overflow > 0 && main_h >= 12 {
            1u16
        } else {
            0u16
        };
        let cards_area_h = main_h.saturating_sub(footer_h);
        let card_h = (cards_area_h / show as u16).max(3);

        for (idx, card_spec) in cards.iter().take(show).enumerate() {
            let cy = main_y + (idx as u16) * card_h;
            let ch = if idx + 1 == show {
                cards_area_h.saturating_sub((idx as u16) * card_h)
            } else {
                card_h
            };
            let card = Rect::new(x_right, cy, right_w, ch);
            let dv = db_map.get(card_spec.address.as_str()).copied();
            let has_waits =
                dv.is_some_and(|d| d.lock_waiting_sessions > 0 || d.io_waiting_sessions > 0);
            let border = if !card_spec.healthy
                || !card_spec.enabled
                || card_spec.circuit.as_deref() == Some("open")
            {
                palette::crit()
            } else if card_spec.lag_bytes.unwrap_or(0) > 8 * 1024 * 1024 || has_waits {
                palette::warn()
            } else {
                palette::border()
            };
            let title_st = if card_spec.is_primary_style {
                palette::ok()
            } else {
                palette::title()
            };
            canvas.draw_box(
                card,
                &format!("{} {}", card_spec.title_tag, card_spec.address),
                border,
                title_st,
            );

            let pipe_rate = card_spec.pipe_rate.unwrap_or(0.0);
            let pipe_grade = if !card_spec.healthy
                || !card_spec.enabled
                || card_spec.circuit.as_deref() == Some("open")
            {
                HealthGrade::Critical
            } else if card_spec.lag_bytes.unwrap_or(0) > 8 * 1024 * 1024 || has_waits {
                HealthGrade::Warning
            } else {
                HealthGrade::Nominal
            };
            canvas.draw_conduit(ConduitSpec {
                x1: x_pipe2,
                y: cy + (ch / 2).max(1),
                x2: x_right.saturating_sub(1),
                label: &card_spec.pipe_label,
                rate_qps: pipe_rate,
                grade: pipe_grade,
                phase_tick: ctx.phase_tick,
            });

            let inner = card.inner();
            if inner.h >= 1 {
                let status_led = if !card_spec.enabled {
                    "DIS"
                } else if !card_spec.healthy {
                    "DOWN"
                } else if card_spec.circuit.as_deref() == Some("open") {
                    "CB-OPEN"
                } else {
                    "OK"
                };
                let ver = dv
                    .and_then(|d| d.server_version.as_deref())
                    .map(|v| v.split_whitespace().next().unwrap_or(v))
                    .unwrap_or("PG");
                let rtt_ms = if card_spec.latency_ms > 0.0 {
                    card_spec.latency_ms
                } else {
                    dv.map_or(0.0, |d| d.probe_latency_ms)
                };
                let sql_part = card_spec
                    .sql_avg_ms
                    .map_or_else(String::new, |ms| format!(" SQL:{ms:.1}ms"));
                let conns = match (card_spec.conns_in_use, card_spec.conns_limit) {
                    (Some(u), Some(l)) if l > 0 => format!(" {u}/{l}c"),
                    (Some(u), _) => format!(" {u}c"),
                    _ => String::new(),
                };
                let flow_compact = if inner.h == 1 && pipe_rate > 0.5 {
                    format!(" | {}", format_rate(pipe_rate))
                } else {
                    String::new()
                };
                canvas.draw_str_ellipsis(
                    inner.x,
                    inner.y,
                    inner.w,
                    &format!(
                        "● {status_led} {ver} RTT:{rtt_ms:.1}ms{sql_part}{conns}{flow_compact}"
                    ),
                    if status_led == "OK" {
                        palette::ok()
                    } else {
                        palette::crit()
                    },
                );
            }
            if inner.h >= 2 {
                if let Some(d) = dv {
                    let tps = d.commit_tps.unwrap_or(0.0);
                    let rps = d.rollback_tps.unwrap_or(0.0);
                    let buf = d
                        .buffer_hit_ratio
                        .map_or_else(|| "--".to_string(), |r| format!("{:.1}%", r * 100.0));
                    let line = if tps > 0.5 || rps > 0.1 {
                        let tr = bare_rate(d.tup_read_per_sec.unwrap_or(0.0));
                        let tw = bare_rate(d.tup_write_per_sec.unwrap_or(0.0));
                        format!("TPS:{tps:.0}c/{rps:.0}r | Tup:{tr}r/{tw}w | Buf:{buf}")
                    } else {
                        let bh = bare_rate(d.blks_hit_per_sec.unwrap_or(0.0));
                        format!(
                            "Flow:{} | BlkHit:{bh}/s | Buf:{buf}",
                            format_rate(pipe_rate)
                        )
                    };
                    canvas.draw_str_ellipsis(inner.x, inner.y + 1, inner.w, &line, palette::text());
                } else if let Some(lag) = card_spec.lag_bytes {
                    canvas.draw_str_ellipsis(
                        inner.x,
                        inner.y + 1,
                        inner.w,
                        &format!(
                            "WAL Lag: {} | LSN: {}",
                            format_bytes(lag),
                            card_spec.replay_lsn.as_deref().unwrap_or("-")
                        ),
                        palette::muted(),
                    );
                } else {
                    canvas.draw_str_ellipsis(
                        inner.x,
                        inner.y + 1,
                        inner.w,
                        &format!("Flow: {} | DB vitals: proxy-only", format_rate(pipe_rate)),
                        palette::muted(),
                    );
                }
            }
            if inner.h >= 3 {
                if let Some(ref extra) = card_spec.extra_line {
                    canvas.draw_str_ellipsis(inner.x, inner.y + 2, inner.w, extra, palette::text());
                } else if let Some(d) = dv {
                    let wait_part = if let Some(ref ev) = d.top_wait_event {
                        format!("▲ {ev} ({}ms)", d.max_query_age_ms)
                    } else {
                        format!("{}lck {}io", d.lock_waiting_sessions, d.io_waiting_sessions)
                    };
                    let lag_part = if card_spec.show_lag {
                        format!(
                            " | Lag:{}",
                            card_spec
                                .lag_bytes
                                .or(d.standby_lag_bytes.map(|v| v.max(0) as u64))
                                .map_or("--".into(), format_bytes)
                        )
                    } else {
                        String::new()
                    };
                    canvas.draw_str_ellipsis(
                        inner.x,
                        inner.y + 2,
                        inner.w,
                        &format!(
                            "Sess:{}a/{}i | {wait_part}{lag_part}",
                            d.active_sessions, d.idle_sessions
                        ),
                        if has_waits || d.top_wait_event.is_some() {
                            palette::warn()
                        } else {
                            palette::muted()
                        },
                    );
                }
            }
            if inner.h >= 4 && card_spec.extra_line.is_some() {
                if let Some(d) = dv {
                    let bh = bare_rate(d.blks_hit_per_sec.unwrap_or(0.0));
                    let wait_part = if let Some(ref ev) = d.top_wait_event {
                        format!(" | ▲ {ev}")
                    } else {
                        format!(" | {}lck", d.lock_waiting_sessions)
                    };
                    canvas.draw_str_ellipsis(
                        inner.x,
                        inner.y + 3,
                        inner.w,
                        &format!(
                            "Sess:{}a/{}i | BlkHit:{bh}/s{wait_part}",
                            d.active_sessions, d.idle_sessions
                        ),
                        if has_waits {
                            palette::warn()
                        } else {
                            palette::muted()
                        },
                    );
                }
            }
        }
        if footer_h == 1 {
            canvas.draw_str_ellipsis(
                x_right + 1,
                main_y + cards_area_h,
                right_w.saturating_sub(2),
                &format!(
                    "+ {overflow} more backend node(s) — see [F2] Cluster/Shards or [Tab] focus"
                ),
                Style::fg(palette::CYAN),
            );
        }
    }

    // 5. BOTTOM TRAY: 60s Sparklines
    if spark_h >= 4 {
        let srect = Rect::new(0, main_y + main_h, area.w, spark_h);
        canvas.draw_box(
            srect,
            "TELEMETRY SPARKLINES (60s)",
            palette::border(),
            palette::title(),
        );
        let si = srect.inner();
        let col_w = (si.w / 3).max(16);
        let draw_metric = |c: &mut CellCanvas,
                           x: u16,
                           y: u16,
                           label: &str,
                           vals: &[f64],
                           tail: String,
                           st: Style| {
            if x + 12 >= si.x + si.w || y >= si.y + si.h {
                return;
            }
            let lw = label.chars().count() as u16;
            let tw = tail.chars().count() as u16;
            c.draw_str(x, y, lw, label, palette::muted());
            let sw = col_w.saturating_sub(lw + tw + 3);
            c.draw_sparkline(x + lw + 1, y, sw, vals, st);
            c.draw_str(x + lw + 2 + sw, y, tw + 1, &tail, st);
        };
        draw_metric(
            canvas,
            si.x,
            si.y,
            "ProxyQPS",
            &ctx.sparks.proxy_qps,
            format_rate(f.agg_qps),
            palette::ok(),
        );
        let (lat_lbl, lat_val) = if f.agg_sql_avg_ms > 0.0 {
            ("SQL Lat ", f.agg_sql_avg_ms)
        } else {
            ("ProbeRTT", f.agg_avg_latency_ms)
        };
        draw_metric(
            canvas,
            si.x + col_w,
            si.y,
            lat_lbl,
            &ctx.sparks.latency_ms,
            format!("{lat_val:.1}ms"),
            if lat_val >= 15.0 {
                palette::warn()
            } else {
                Style::fg(palette::CYAN)
            },
        );
        draw_metric(
            canvas,
            si.x + col_w * 2,
            si.y,
            "CacheHit",
            &ctx.sparks.cache_hit_pct,
            format!("{:.1}%", f.agg_cache_hit_ratio * 100.0),
            palette::ok(),
        );
        if si.h >= 2 {
            draw_metric(
                canvas,
                si.x,
                si.y + 1,
                "DBCommit",
                &ctx.sparks.db_commit_tps,
                format!("{:.0}/s", f.db_cluster.commit_tps),
                Style::fg(palette::VIOLET),
            );
            draw_metric(
                canvas,
                si.x + col_w,
                si.y + 1,
                "DBBufHit",
                &ctx.sparks.db_buf_hit_pct,
                f.db_cluster
                    .buffer_hit_ratio
                    .map_or("--".into(), |r| format!("{:.1}%", r * 100.0)),
                palette::ok(),
            );
            draw_metric(
                canvas,
                si.x + col_w * 2,
                si.y + 1,
                "MaxLag  ",
                &ctx.sparks.max_wal_lag_mb,
                format_bytes(f.agg_max_wal_lag_bytes),
                if f.agg_max_wal_lag_bytes > 8 * 1024 * 1024 {
                    palette::warn()
                } else {
                    palette::text()
                },
            );
        }
    }
}

fn draw_cluster_shards_view(
    canvas: &mut CellCanvas,
    area: Rect,
    f: &ClusterFrame,
    ctx: &ViewContext<'_>,
) {
    if area.h < 6 {
        return;
    }
    // Focus selector bar
    let mut fx = 1u16;
    let all_label = " [0: ALL FLEET] ";
    let all_w = all_label.chars().count() as u16;
    canvas.draw_str(
        fx,
        area.y,
        all_w,
        all_label,
        if ctx.focus_proxy.is_none() {
            Style::fg(palette::TEXT).bg(palette::SELECT_BG).bold()
        } else {
            palette::muted()
        },
    );
    canvas.register_hit(HitTarget::ProxyFocus(None), Rect::new(fx, area.y, all_w, 1));
    fx += all_w + 1;
    for (idx, p) in f.proxies.iter().enumerate() {
        let lbl = format!(" [{}: {}] ", idx + 1, p.node_id);
        let lw = lbl.chars().count() as u16;
        if fx + lw >= area.w {
            break;
        }
        let st = if ctx.focus_proxy == Some(idx) {
            Style::fg(palette::TEXT).bg(palette::SELECT_BG).bold()
        } else if !p.reachable {
            palette::crit()
        } else if p.draining {
            palette::warn()
        } else {
            palette::text()
        };
        canvas.draw_str(fx, area.y, lw, &lbl, st);
        canvas.register_hit(
            HitTarget::ProxyFocus(Some(idx)),
            Rect::new(fx, area.y, lw, 1),
        );
        fx += lw + 1;
    }

    let drift_badge = if f.config_in_sync {
        "Config: IN-SYNC".to_string()
    } else {
        format!("▲ CONFIG DRIFT ({} hashes)", f.distinct_hashes.len())
    };
    if fx + 10 < area.w {
        canvas.draw_str_ellipsis(
            area.w
                .saturating_sub(drift_badge.chars().count() as u16 + 1),
            area.y,
            drift_badge.chars().count() as u16 + 1,
            &drift_badge,
            if f.config_in_sync {
                palette::ok()
            } else {
                palette::warn()
            },
        );
    }

    let body = Rect::new(0, area.y + 1, area.w, area.h - 1);
    let left_w = ((body.w as u32 * 44) / 100).max(24) as u16;
    let pipe_w = 6u16.min(body.w.saturating_sub(left_w + 20));
    let right_w = body.w.saturating_sub(left_w + pipe_w);

    let left_box = Rect::new(0, body.y, left_w, body.h);
    canvas.draw_box(
        left_box,
        &format!("PROXY FLEET ({} instances)", f.proxies.len()),
        palette::border(),
        palette::title(),
    );
    let li = left_box.inner();
    let per_proxy_rows: u16 = if (f.proxies.len() as u16) * 3 <= li.h {
        3
    } else {
        2
    };
    for (idx, p) in f.proxies.iter().enumerate() {
        let row = li.y + (idx as u16) * per_proxy_rows;
        if row >= li.y + li.h {
            break;
        }
        let state_str = if !p.reachable {
            "✖ DOWN"
        } else if p.draining {
            "|| DRAIN"
        } else {
            "● OK"
        };
        let l1 = format!(
            "[{}] {} {state_str} | {} | SQL {:.1}ms (p99 {:.1})",
            idx + 1,
            p.node_id,
            format_rate(p.total_qps),
            p.sql_avg_ms,
            p.sql_p99_ms
        );
        canvas.draw_str_ellipsis(
            li.x,
            row,
            li.w,
            &l1,
            if !p.reachable {
                palette::crit()
            } else if p.draining {
                palette::warn()
            } else {
                palette::text()
            },
        );
        if row + 1 < li.y + li.h {
            let l2 = format!(
                "  RX:{}/s TX:{}/s | Hit:{:.0}% | Reuse:{:.0}%",
                format_bytes(p.bytes_in_per_sec as u64),
                format_bytes(p.bytes_out_per_sec as u64),
                p.cache_hit_ratio * 100.0,
                p.pool_reuse_ratio * 100.0,
            );
            canvas.draw_str_ellipsis(li.x, row + 1, li.w, &l2, palette::text());
        }
        if per_proxy_rows >= 3 && row + 2 < li.y + li.h {
            let sha7: String = p.config_sha256.chars().take(7).collect();
            let l3 = format!(
                "  Sess:{} ({}w) | #{} | up {} | Leader:{}",
                p.sessions_open,
                p.sessions_waiting,
                sha7,
                format_duration_secs(p.uptime_secs),
                p.write_leader.as_deref().unwrap_or("none")
            );
            canvas.draw_str_ellipsis(li.x, row + 2, li.w, &l3, palette::muted());
        }
    }

    canvas.draw_conduit(ConduitSpec {
        x1: left_w,
        y: body.y + (body.h / 2).max(1),
        x2: left_w + pipe_w - 1,
        label: &format_rate(f.agg_qps),
        rate_qps: f.agg_qps,
        grade: if f.config_in_sync {
            HealthGrade::Nominal
        } else {
            HealthGrade::Warning
        },
        phase_tick: ctx.phase_tick,
    });

    let scope = f.diagnose_scope(ctx.focus_proxy);
    let db_map: HashMap<&str, &crate::admin::db_vitals::NodeDbVitals> = scope
        .db_nodes
        .iter()
        .map(|d| (d.address.as_str(), d))
        .collect();
    let rep = focused_sample(f, ctx.focus_proxy);
    let right_box = Rect::new(left_w + pipe_w, body.y, right_w, body.h);

    if scope.is_multi_fleet {
        canvas.draw_box(
            right_box,
            "FLEET SHARDS & BACKEND NODES",
            palette::border(),
            palette::title(),
        );
        let ri = right_box.inner();
        let mut y = ri.y;
        let mut seen = HashSet::new();
        for (idx, p) in f.proxies.iter().enumerate() {
            if y >= ri.y + ri.h {
                break;
            }
            let hdr = format!(
                "[{}] {} | {} | SQL {:.1}ms (p99 {:.1})",
                idx + 1,
                p.node_id,
                format_rate(p.total_qps),
                p.sql_avg_ms,
                p.sql_p99_ms
            );
            canvas.draw_str_ellipsis(ri.x, y, ri.w, &hdr, palette::title());
            y += 1;
            if let Some(sh) = p
                .sharding
                .as_ref()
                .filter(|s| s.enabled && !s.shards.is_empty())
            {
                for s in &sh.shards {
                    if y >= ri.y + ri.h {
                        break;
                    }
                    seen.insert(s.primary.clone());
                    let bh = db_map
                        .get(s.primary.as_str())
                        .and_then(|d| d.blks_hit_per_sec)
                        .unwrap_or(0.0);
                    let qps_est = if s.share_pct > 0.0 {
                        p.total_qps * (s.share_pct / 100.0)
                    } else {
                        0.0
                    };
                    let tail = format!("{} | BlkHit {}/s", format_rate(qps_est), bare_rate(bh));
                    let bar_st = if !s.writable {
                        palette::warn()
                    } else {
                        palette::ok()
                    };
                    let lbl_st = if !s.writable {
                        palette::warn()
                    } else {
                        palette::text()
                    };
                    draw_node_load_row(
                        canvas,
                        ri.x,
                        y,
                        ri.w,
                        LoadBarRow {
                            tag: &s.id,
                            addr: &s.primary,
                            share_pct: s.share_pct,
                            label_style: lbl_st,
                            bar_style: bar_st,
                            tail: &tail,
                        },
                    );
                    y += 1;
                }
            } else {
                draw_proxy_node_bars(canvas, p, &db_map, ri, &mut y, &mut seen);
            }
        }
        draw_unseen_worker_bars(canvas, &scope.db_nodes, ri, &mut y, &mut seen);
    } else if let Some(sh) = rep.and_then(|p| p.sharding.as_ref()).filter(|s| s.enabled) {
        let nano_badge = if sh.backend_engine == "heliosdb-nano" {
            " | NANO 1-HOP"
        } else {
            ""
        };
        let two_pc_badge = if sh.two_phase_mode == "auto_1pc_nano" {
            "2PC:auto(1PC)".to_string()
        } else {
            format!("2PC in-doubt: {}", sh.in_doubt_2pc)
        };
        let hold_badge = if sh.handover_ranges_active > 0 {
            format!(" | MOVE HOLD: {}", sh.handover_ranges_active)
        } else {
            String::new()
        };
        canvas.draw_box(
            right_box,
            &format!(
                "SHARDS v{}{nano_badge} ({two_pc_badge}, Gini {:.2}{hold_badge})",
                sh.map_version, sh.gini_coefficient
            ),
            palette::border(),
            palette::title(),
        );
        let ri = right_box.inner();
        let ro_part = if sh.shards.iter().any(|s| !s.replicas.is_empty()) || scope.offload_qps > 0.0
        {
            format!(" | RO Offload: {}", format_rate(scope.offload_qps))
        } else {
            String::new()
        };
        canvas.draw_str_ellipsis(
            ri.x,
            ri.y,
            ri.w,
            &format!(
                "Reqs: {} | Scatter QPS: {} | Proxy QPS: {}{ro_part} | SQL avg: {:.1}ms",
                sh.requests_total,
                format_rate(sh.scatter_qps),
                format_rate(scope.total_qps),
                scope.sql_avg_ms
            ),
            palette::muted(),
        );
        for (i, s) in sh.shards.iter().enumerate() {
            let y = ri.y + 1 + i as u16;
            if y >= ri.y + ri.h {
                break;
            }
            let dv = db_map.get(s.primary.as_str()).copied();
            let bh = dv.and_then(|d| d.blks_hit_per_sec).unwrap_or(0.0);
            let rtt = dv.map_or(0.0, |d| d.probe_latency_ms);
            let (lbl_st, bar_st) = if !s.writable {
                (palette::warn(), palette::warn())
            } else {
                (palette::text(), palette::ok())
            };
            let ro_s = if s.replicas.is_empty() {
                String::new()
            } else {
                format!("+{}ro | ", s.replicas.len())
            };
            let tail = format!(
                "Ep:{} | {ro_s}BlkHit:{}/s | RTT:{rtt:.1}ms | {} slots",
                s.authority_epoch,
                bare_rate(bh),
                s.slot_count
            );
            draw_node_load_row(
                canvas,
                ri.x,
                y,
                ri.w,
                LoadBarRow {
                    tag: &s.id,
                    addr: &s.primary,
                    share_pct: s.share_pct,
                    label_style: lbl_st,
                    bar_style: bar_st,
                    tail: &tail,
                },
            );
        }
    } else {
        canvas.draw_box(
            right_box,
            "BACKEND NODES & DB ENGINE STATS",
            palette::border(),
            palette::title(),
        );
        let ri = right_box.inner();
        let mut y = ri.y;
        let mut seen = HashSet::new();
        if let Some(p) = rep {
            draw_proxy_node_bars(canvas, p, &db_map, ri, &mut y, &mut seen);
        }
        draw_unseen_worker_bars(canvas, &scope.db_nodes, ri, &mut y, &mut seen);
    }
}

fn draw_sessions_locks_view(
    canvas: &mut CellCanvas,
    area: Rect,
    f: &ClusterFrame,
    focus: Option<usize>,
) {
    let scope = f.diagnose_scope(focus);
    let summary_h = 5u16.min(area.h / 3).max(4);
    let top_box = Rect::new(0, area.y, area.w, summary_h);
    canvas.draw_box(
        top_box,
        &format!("SESSIONS, WAIT EVENTS & ENGINE I/O [{}]", scope.scope_label),
        palette::border(),
        palette::title(),
    );
    let ti = top_box.inner();
    let dc = &scope.db_cluster;
    canvas.draw_str_ellipsis(
        ti.x,
        ti.y,
        ti.w,
        &format!(
            "Proxy Clients: {} open ({} active, {} wait) | DB Backends: {} active, {} idle, {} idle-in-tx",
            scope.sessions_open,
            scope.sessions_active,
            scope.sessions_waiting,
            dc.active_sessions,
            dc.idle_sessions,
            dc.idle_in_tx_sessions
        ),
        palette::text(),
    );
    if ti.h >= 2 {
        let waits = dc.lock_waiting_sessions + dc.io_waiting_sessions;
        canvas.draw_str_ellipsis(
            ti.x,
            ti.y + 1,
            ti.w,
            &format!(
                "Wait Factors : Lock/LWLock: {} | IO: {} | Dominant: {} | Max Age: {}ms | Deadlocks: {}",
                dc.lock_waiting_sessions,
                dc.io_waiting_sessions,
                dc.top_wait_event.as_deref().unwrap_or("none"),
                dc.max_query_age_ms,
                dc.deadlocks_total
            ),
            if waits > 0 || dc.deadlocks_total > 0 {
                palette::warn()
            } else {
                palette::muted()
            },
        );
    }
    if ti.h >= 3 {
        let buf = dc
            .buffer_hit_ratio
            .map_or_else(|| "--".into(), |r| format!("{:.1}%", r * 100.0));
        canvas.draw_str_ellipsis(
            ti.x,
            ti.y + 2,
            ti.w,
            &format!(
                "Engine IO    : Commit TPS: {} | Rollback: {} | Tup R/W: {} / {} | BlkHit: {} (Buf {buf})",
                format_rate(dc.commit_tps),
                format_rate(dc.rollback_tps),
                format_rate(dc.tup_read_per_sec),
                format_rate(dc.tup_write_per_sec),
                format_rate(dc.blks_hit_per_sec)
            ),
            Style::fg(palette::CYAN),
        );
    }

    let tbl_box = Rect::new(
        0,
        area.y + summary_h,
        area.w,
        area.h.saturating_sub(summary_h),
    );
    canvas.draw_box(
        tbl_box,
        "PG_STAT_ACTIVITY & LOCK WAITERS (blockers & waiters first)",
        palette::border(),
        palette::title(),
    );
    let gi = tbl_box.inner();
    if gi.h < 2 {
        return;
    }
    canvas.draw_str_ellipsis(
        gi.x,
        gi.y,
        gi.w,
        "NODE                 PID     USER       STATE            WAIT                 AGE(ms)  BLOCKERS   QUERY",
        palette::title(),
    );

    let mut blocker_pids: HashSet<i64> = HashSet::new();
    for node in &scope.db_nodes {
        for s in &node.sessions {
            for &bp in &s.blocking_pids {
                blocker_pids.insert(bp);
            }
        }
    }
    let mut rows: Vec<(&str, &crate::admin::db_vitals::DbSessionInfo, bool)> = Vec::new();
    for node in &scope.db_nodes {
        for s in &node.sessions {
            let is_blocker = blocker_pids.contains(&s.pid);
            rows.push((node.address.as_str(), s, is_blocker));
        }
    }
    rows.sort_by(|a, b| {
        (!b.1.blocking_pids.is_empty())
            .cmp(&(!a.1.blocking_pids.is_empty()))
            .then_with(|| b.2.cmp(&a.2))
            .then_with(|| {
                b.1.wait_event_type
                    .is_some()
                    .cmp(&a.1.wait_event_type.is_some())
            })
            .then_with(|| b.1.age_ms.cmp(&a.1.age_ms))
    });

    let mut row_y = gi.y + 1;
    for &(addr, s, is_blocker) in &rows {
        if row_y >= gi.y + gi.h {
            return;
        }
        let blockers = if !s.blocking_pids.is_empty() {
            s.blocking_pids
                .iter()
                .map(|p| p.to_string())
                .collect::<Vec<_>>()
                .join(",")
        } else if is_blocker {
            "[BLOCKER]".to_string()
        } else {
            "-".to_string()
        };
        let wait = match (&s.wait_event_type, &s.wait_event) {
            (Some(t), Some(e)) => format!("{t}:{e}"),
            (Some(t), None) => t.clone(),
            _ => "-".to_string(),
        };
        let st = if !s.blocking_pids.is_empty() || is_blocker {
            palette::crit()
        } else if wait != "-" {
            palette::warn()
        } else {
            palette::text()
        };
        let line = format!(
            "{:<20} {:<7} {:<10} {:<16} {:<20} {:>7}  {:<10} {}",
            addr,
            s.pid,
            s.user,
            s.state,
            wait,
            s.age_ms,
            blockers,
            s.query.as_deref().unwrap_or("")
        );
        canvas.draw_str_ellipsis(gi.x, row_y, gi.w, &line, st);
        row_y += 1;
    }
    if rows.is_empty() {
        canvas.draw_str_ellipsis(
            gi.x,
            row_y,
            gi.w,
            if scope.db_nodes.is_empty() {
                "No live DB vitals available yet (check [admin.db_vitals] / --db-url)"
            } else {
                "No non-idle database queries executing right now."
            },
            palette::muted(),
        );
    }
}

fn draw_slow_sql_view(canvas: &mut CellCanvas, area: Rect, f: &ClusterFrame, focus: Option<usize>) {
    let half = (area.h / 2).max(4);
    let top_box = Rect::new(0, area.y, area.w, half);
    let bot_box = Rect::new(0, area.y + half, area.w, area.h.saturating_sub(half));
    canvas.draw_box(
        top_box,
        "TOP QUERY FINGERPRINTS BY TIME IMPACT (/api/analytics)",
        palette::border(),
        palette::title(),
    );
    canvas.draw_box(
        bot_box,
        "SLOW QUERIES & ANTI-PATTERNS (/api/analytics/slow, /patterns)",
        palette::border(),
        palette::title(),
    );

    let targets = scoped_proxies(f, focus);
    let multi = targets.len() > 1;
    let ti = top_box.inner();
    if ti.h >= 2 {
        canvas.draw_str_ellipsis(
            ti.x,
            ti.y,
            ti.w,
            "TIME%   CALLS     AVG(ms)  P50(ms)  P99(ms)  ERR  SQL FINGERPRINT",
            palette::title(),
        );
        let mut merged_queries: Vec<(f64, u64, f64, f64, f64, u64, String)> = Vec::new();
        let mut grand_total_ms = 0.0_f64;
        for p in &targets {
            for q in &p.top_queries {
                let tot = if q.total_ms > 0.0 {
                    q.total_ms
                } else {
                    q.avg_ms * (q.calls as f64)
                };
                grand_total_ms += tot;
                let text = if multi {
                    format!("[{}] {}", p.node_id, q.normalized)
                } else {
                    q.normalized.clone()
                };
                merged_queries.push((tot, q.calls, q.avg_ms, q.p50_ms, q.p99_ms, q.errors, text));
            }
        }
        merged_queries.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
        if merged_queries.is_empty() {
            canvas.draw_str_ellipsis(
                ti.x,
                ti.y + 1,
                ti.w,
                "No analytics entries yet ([analytics] enabled=true).",
                palette::muted(),
            );
        } else {
            let denom = grand_total_ms.max(1e-6);
            for (i, (tot_ms, calls, avg_ms, p50_ms, p99_ms, errors, norm)) in
                merged_queries.iter().enumerate()
            {
                let y = ti.y + 1 + i as u16;
                if y >= ti.y + ti.h {
                    break;
                }
                let pct = (*tot_ms / denom * 100.0).clamp(0.0, 100.0);
                let line = format!(
                    "{:>4.1}%   {:<9} {:>7.2}  {:>7.2}  {:>7.2}  {:<4} {}",
                    pct, calls, avg_ms, p50_ms, p99_ms, errors, norm
                );
                let st = if *errors > 0 {
                    palette::crit()
                } else if pct >= 40.0 && *avg_ms >= 10.0 {
                    palette::warn()
                } else {
                    palette::text()
                };
                canvas.draw_str_ellipsis(ti.x, y, ti.w, &line, st);
            }
        }
    }

    let bi = bot_box.inner();
    if bi.h >= 1 {
        let mut y = bi.y;
        for p in &targets {
            for pat in &p.patterns {
                if y >= bi.y + bi.h {
                    break;
                }
                let prefix = if multi {
                    format!("[{}] ", p.node_id)
                } else {
                    String::new()
                };
                canvas.draw_str_ellipsis(
                    bi.x,
                    y,
                    bi.w,
                    &format!(
                        "▲ {prefix}PATTERN [{} x{}]: {}",
                        pat.kind, pat.occurrences, pat.description
                    ),
                    palette::warn(),
                );
                y += 1;
            }
        }
        let mut merged_slow: Vec<&crate::top::model::SlowQueryEntry> =
            targets.iter().flat_map(|p| p.slow_queries.iter()).collect();
        merged_slow.sort_by(|a, b| b.duration_ms.total_cmp(&a.duration_ms));
        let had_any = !merged_slow.is_empty() || targets.iter().any(|p| !p.patterns.is_empty());
        for sq in merged_slow {
            if y >= bi.y + bi.h {
                break;
            }
            canvas.draw_str_ellipsis(
                bi.x,
                y,
                bi.w,
                &format!(
                    "{:>7.1}ms | {}@{} -> {} | {}",
                    sq.duration_ms, sq.user, sq.database, sq.node, sq.query
                ),
                palette::text(),
            );
            y += 1;
        }
        if !had_any && y < bi.y + bi.h {
            canvas.draw_str_ellipsis(
                bi.x,
                y,
                bi.w,
                "No slow queries or N+1/burst patterns recorded.",
                palette::muted(),
            );
        }
    }
}

fn draw_cache_view(canvas: &mut CellCanvas, area: Rect, f: &ClusterFrame, focus: Option<usize>) {
    let top_h = 6u16.min(area.h / 2).max(4);
    let top = Rect::new(0, area.y, area.w, top_h);
    let bot = Rect::new(0, area.y + top_h, area.w, area.h.saturating_sub(top_h));
    canvas.draw_box(
        top,
        "QUERY CACHE TIERS, HIT RATIO & WRITE-CHURN FACTORS",
        palette::border(),
        palette::title(),
    );
    canvas.draw_box(
        bot,
        "TABLE HEATMAP & ADVISOR RECOMMENDATIONS",
        palette::border(),
        palette::title(),
    );

    let ti = top.inner();
    let targets = scoped_proxies(f, focus);
    if !targets.is_empty() {
        let enabled = targets.iter().any(|p| p.cache_enabled);
        let l1: u64 = targets.iter().map(|p| p.cache_l1_bytes).sum();
        let l2: u64 = targets.iter().map(|p| p.cache_l2_bytes).sum();
        let l3: u64 = targets.iter().map(|p| p.cache_l3_bytes).sum();
        let hits_qps: f64 = targets.iter().map(|p| p.cache_hit_qps).sum();
        let miss_qps: f64 = targets.iter().map(|p| p.cache_miss_qps).sum();
        let inval_qps: f64 = targets.iter().map(|p| p.cache_inval_per_sec).sum();
        let skip_qps: f64 = targets.iter().map(|p| p.cache_skip_qps).sum();
        let puts: u64 = targets.iter().map(|p| p.cache_puts_total).sum();
        let evict: u64 = targets.iter().map(|p| p.cache_evictions_total).sum();
        let skips_tot: u64 = targets.iter().map(|p| p.cache_skips_total).sum();
        let oversize: u64 = targets.iter().map(|p| p.cache_not_cached_oversize).sum();
        let excluded: u64 = targets.iter().map(|p| p.cache_not_cached_excluded).sum();
        let comp_saved: u64 = targets
            .iter()
            .map(|p| p.cache_compression_saved_bytes)
            .sum();
        let sf: u64 = targets
            .iter()
            .map(|p| p.single_flight_collapsed_total)
            .sum();
        let hit_ratio = if targets.len() == 1 {
            targets[0].cache_hit_ratio
        } else {
            f.agg_cache_hit_ratio
        };
        if ti.h >= 1 {
            let status_part = format!("Enabled: {} | Hit: {:>5.1}% ", enabled, hit_ratio * 100.0);
            let sw = status_part.chars().count() as u16;
            canvas.draw_str_ellipsis(
                ti.x,
                ti.y,
                ti.w,
                &status_part,
                if enabled {
                    palette::ok()
                } else {
                    palette::muted()
                },
            );
            if ti.w > sw + 20 {
                canvas.draw_gauge(
                    ti.x + sw,
                    ti.y,
                    12,
                    hit_ratio,
                    if enabled && hit_ratio < 0.10 {
                        palette::warn()
                    } else {
                        palette::ok()
                    },
                );
                canvas.draw_str_ellipsis(
                    ti.x + sw + 13,
                    ti.y,
                    ti.w.saturating_sub(sw + 13),
                    &format!(
                        "L1:{}  L2:{}  L3:{}",
                        format_bytes(l1),
                        format_bytes(l2),
                        format_bytes(l3)
                    ),
                    palette::text(),
                );
            }
        }
        if ti.h >= 2 {
            canvas.draw_str_ellipsis(
                ti.x,
                ti.y + 1,
                ti.w,
                &format!(
                    "Rates/s  : Hits {} | Miss {} | Write Inval {} | Skips {}",
                    format_rate(hits_qps),
                    format_rate(miss_qps),
                    format_rate(inval_qps),
                    format_rate(skip_qps)
                ),
                if inval_qps >= 1.0 && hit_ratio < 0.15 {
                    palette::warn()
                } else {
                    palette::text()
                },
            );
        }
        if ti.h >= 3 {
            canvas.draw_str_ellipsis(
                ti.x,
                ti.y + 2,
                ti.w,
                &format!(
                    "Volume   : Puts {puts} | Evictions {evict} | Single-Flight Saved {sf} | Comp Saved {}",
                    format_bytes(comp_saved)
                ),
                palette::text(),
            );
        }
        if ti.h >= 4 {
            canvas.draw_str_ellipsis(
                ti.x,
                ti.y + 3,
                ti.w,
                &format!(
                    "Bypass   : Oversize {oversize} | Excluded {excluded} | Total Skips (DML/Tx/Uncacheable) {skips_tot}"
                ),
                palette::muted(),
            );
        }
    }

    let bi = bot.inner();
    if bi.h < 2 {
        return;
    }
    canvas.draw_str_ellipsis(
        bi.x,
        bi.y,
        bi.w,
        "TABLE                     HITS       MISSES     WRITES     HIT %",
        palette::title(),
    );
    let mut y = bi.y + 1;
    let multi = targets.len() > 1;
    let mut any_heat = false;
    for p in &targets {
        for t in &p.cache_heatmap {
            any_heat = true;
            if y >= bi.y + bi.h {
                break;
            }
            let tbl_name = if multi {
                format!("{}:{}", p.node_id, t.table)
            } else {
                t.table.clone()
            };
            canvas.draw_str_ellipsis(
                bi.x,
                y,
                bi.w,
                &format!(
                    "{:<25} {:<10} {:<10} {:<10} {:.1}%",
                    tbl_name,
                    t.hits,
                    t.misses,
                    t.writes,
                    t.hit_ratio * 100.0
                ),
                palette::text(),
            );
            y += 1;
        }
    }
    if !any_heat && y < bi.y + bi.h {
        canvas.draw_str_ellipsis(
            bi.x,
            y,
            bi.w,
            "No heatmap table activity ([cache] heatmap_enabled).",
            palette::muted(),
        );
        y += 1;
    }
    for p in &targets {
        for rec in &p.cache_recommendations {
            if y >= bi.y + bi.h {
                break;
            }
            canvas.draw_str_ellipsis(
                bi.x,
                y,
                bi.w,
                &format!("TIP: {rec}"),
                Style::fg(palette::CYAN),
            );
            y += 1;
        }
    }
}

fn draw_pools_ha_view(canvas: &mut CellCanvas, area: Rect, f: &ClusterFrame, focus: Option<usize>) {
    let half = (area.h / 2).max(4);
    let top = Rect::new(0, area.y, area.w, half);
    let bot = Rect::new(0, area.y + half, area.w, area.h.saturating_sub(half));
    canvas.draw_box(
        top,
        "BACKEND POOLS, MULTIPLEXING, CIRCUIT BREAKERS & SWITCHOVER/TR",
        palette::border(),
        palette::title(),
    );
    canvas.draw_box(
        bot,
        "MULTI-TENANCY SLOTS & ANOMALIES",
        palette::border(),
        palette::title(),
    );

    let targets = scoped_proxies(f, focus);
    let multi = targets.len() > 1;
    let ti = top.inner();
    let mut y = ti.y;
    for p in &targets {
        if y >= ti.y + ti.h {
            break;
        }
        let pfx = if multi {
            format!("[{}] ", p.node_id)
        } else {
            String::new()
        };
        canvas.draw_str_ellipsis(
            ti.x,
            y,
            ti.w,
            &format!(
                "{pfx}Pool:{} (cap {}) | Cli {}->InUse {}/{} ({}i) | Reuse {:.1}% ({}, {}/s) | SlotW:{} AdmW:{} T/O:{} | Hold:{}({}) | TR:{}/{}fail",
                p.pool_mode,
                p.pool_max_size,
                p.sessions_open,
                p.backend_conns_in_use,
                p.backend_conns_limit,
                p.pool_idle,
                p.pool_reuse_ratio * 100.0,
                p.pool_reuses_total,
                bare_rate(p.pool_reuse_per_sec),
                p.backend_slot_waits_total,
                p.admission_waited_total,
                p.pool_acquire_timeouts_total,
                p.switchover_state,
                p.switchover_held_requests,
                p.tr_replayed_total,
                p.tr_replay_failures_total
            ),
            if p.pool_acquire_timeouts_total > 0 || p.backend_slot_waits_total > 0 {
                palette::warn()
            } else {
                palette::text()
            },
        );
        y += 1;
        for n in &p.nodes {
            if y >= ti.y + ti.h {
                break;
            }
            let st = if !n.healthy || n.circuit.as_deref() == Some("open") {
                palette::crit()
            } else {
                palette::text()
            };
            let sql_avg = p.node_sql_stats.get(&n.address).map_or(0.0, |(_, a)| *a);
            canvas.draw_str_ellipsis(
                ti.x,
                y,
                ti.w,
                &format!(
                    "  {:<22} {:<8} conns={}/{} cb={} rtt={:.1}ms sql={:.1}ms lag={}",
                    n.address,
                    n.role,
                    n.conns_in_use.unwrap_or(0),
                    n.conns_limit.unwrap_or(0),
                    n.circuit.as_deref().unwrap_or("off"),
                    n.latency_ms,
                    sql_avg,
                    n.lag_bytes.map_or("-".into(), format_bytes)
                ),
                st,
            );
            y += 1;
        }
    }

    let bi = bot.inner();
    let mut by = bi.y;
    let mut any_tenant_or_anom = false;
    for p in &targets {
        let pfx = if multi {
            format!("[{}] ", p.node_id)
        } else {
            String::new()
        };
        for t in &p.tenants {
            any_tenant_or_anom = true;
            if by >= bi.y + bi.h {
                break;
            }
            canvas.draw_str_ellipsis(
                bi.x,
                by,
                bi.w,
                &format!(
                    "{pfx}Tenant {:<14} | sess {}/{} | queries {}/{} | replay {}/{} | refusals {}",
                    t.tenant,
                    t.sessions_active,
                    t.sessions_limit,
                    t.queries_active,
                    t.queries_limit,
                    format_bytes(t.replay_bytes as u64),
                    format_bytes(t.replay_limit as u64),
                    t.refusals_total
                ),
                if t.refusals_total > 0 {
                    palette::warn()
                } else {
                    palette::text()
                },
            );
            by += 1;
        }
        for a in &p.anomalies {
            any_tenant_or_anom = true;
            if by >= bi.y + bi.h {
                break;
            }
            canvas.draw_str_ellipsis(
                bi.x,
                by,
                bi.w,
                &format!("{pfx}ANOMALY [{} {}]: {}", a.severity, a.kind, a.detail),
                palette::warn(),
            );
            by += 1;
        }
    }
    if !any_tenant_or_anom && by < bi.y + bi.h {
        canvas.draw_str_ellipsis(
            bi.x,
            by,
            bi.w,
            "No tenant caps configured and no recent anomalies.",
            palette::muted(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_all_views_in_unicode_and_ascii_without_panic() {
        let p = ProxySample {
            endpoint: "http://127.0.0.1:9090".into(),
            node_id: "proxy-1".into(),
            reachable: true,
            total_qps: 4200.0,
            cache_enabled: true,
            cache_hit_ratio: 0.72,
            nodes: vec![crate::top::model::ProxyNodeInfo {
                address: "127.0.0.1:5432".into(),
                role: "primary".into(),
                enabled: true,
                healthy: true,
                write_leader: true,
                latency_ms: 1.2,
                ..Default::default()
            }],
            ..Default::default()
        };
        let frame = ClusterFrame::build("12:00:00".into(), vec![p], Vec::new(), None);
        let mut dvr = DvrRingBuffer::new(16);
        dvr.push(frame.clone());
        let mut sparks = SparklineHistory::new(60);
        sparks.push_frame(&frame);

        for ascii in [false, true] {
            for (w, h) in [(120u16, 36u16), (80, 24), (40, 12)] {
                for tab in ViewTab::ALL {
                    let mut canvas = CellCanvas::new(w, h, ascii, false);
                    let ctx = ViewContext {
                        tab,
                        focus_proxy: None,
                        dvr: &dvr,
                        sparks: &sparks,
                        poll_interval_ms: 1000,
                        phase_tick: 3,
                        toast: None,
                    };
                    render_screen(&mut canvas, &ctx);
                    let txt = canvas.render_plain_text(false);
                    assert!(!txt.is_empty());
                    if ascii {
                        assert!(txt.is_ascii(), "non-ASCII leaked in {tab:?} {w}x{h}: {txt}");
                        assert!(
                            !txt.contains('?'),
                            "unsanitized '?' in ASCII mode for {tab:?} {w}x{h}:\n{txt}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn renders_sharded_and_extra_direct_worker_topologies() {
        let sharded_proxy = ProxySample {
            endpoint: "http://127.0.0.1:9090".into(),
            node_id: "nano-proxy".into(),
            reachable: true,
            total_qps: 1500.0,
            sharding: Some(crate::top::model::ShardingSummary {
                enabled: true,
                backend_engine: "heliosdb-nano".into(),
                two_phase_mode: "auto_1pc_nano".into(),
                map_version: 2,
                requests_total: 900,
                fanout_queries_total: 90,
                replica_reads_total: 0,
                scatter_qps: 120.0,
                in_doubt_2pc: 0,
                handover_ranges_active: 0,
                handover_holds_total: 0,
                gini_coefficient: 0.08,
                max_to_median_ratio: 1.05,
                shards: vec![
                    crate::top::model::ShardSummary {
                        id: "shard-0".into(),
                        primary: "nano-shard-0:5432".into(),
                        replicas: Vec::new(),
                        slot_count: 5462,
                        writable: true,
                        is_nano: true,
                        authority_epoch: 1,
                        queries: 300,
                        share_pct: 33.3,
                    },
                    crate::top::model::ShardSummary {
                        id: "shard-1".into(),
                        primary: "nano-shard-1:5432".into(),
                        replicas: vec!["nano-shard-1-ro:5432".into()],
                        slot_count: 5461,
                        writable: true,
                        is_nano: true,
                        authority_epoch: 1,
                        queries: 300,
                        share_pct: 33.3,
                    },
                ],
            }),
            ..Default::default()
        };
        let frame = ClusterFrame::build(
            "12:00:00".into(),
            vec![sharded_proxy],
            vec![crate::admin::db_vitals::NodeDbVitals {
                address: "nano-shard-0:5432".into(),
                configured_role: "primary".into(),
                reachable: true,
                commit_tps: Some(410.0),
                probe_latency_ms: 1.4,
                ..Default::default()
            }],
            None,
        );
        let mut dvr = DvrRingBuffer::new(8);
        dvr.push(frame.clone());
        let mut sparks = SparklineHistory::new(16);
        sparks.push_frame(&frame);
        let mut canvas = CellCanvas::new(130, 38, false, false);
        render_screen(
            &mut canvas,
            &ViewContext {
                tab: ViewTab::Topology,
                focus_proxy: None,
                dvr: &dvr,
                sparks: &sparks,
                poll_interval_ms: 1000,
                phase_tick: 2,
                toast: None,
            },
        );
        let txt = canvas.render_plain_text(false);
        assert!(txt.contains("SHARD v2"), "{txt}");
        assert!(txt.contains("NANO"), "{txt}");
        assert!(txt.contains("+1ro"), "{txt}");
        assert!(txt.contains("shard-0"), "{txt}");
        assert!(txt.contains("Slots:5462"), "{txt}");

        // Direct DB worker appended alongside coordinator card
        let coord_proxy = ProxySample {
            endpoint: "http://127.0.0.1:9091".into(),
            node_id: "citus-proxy".into(),
            reachable: true,
            nodes: vec![crate::top::model::ProxyNodeInfo {
                address: "citus-coord:5432".into(),
                role: "primary".into(),
                enabled: true,
                healthy: true,
                write_leader: true,
                latency_ms: 1.1,
                ..Default::default()
            }],
            ..Default::default()
        };
        let citus_frame = ClusterFrame::build(
            "12:00:01".into(),
            vec![coord_proxy],
            vec![crate::admin::db_vitals::NodeDbVitals {
                address: "citus-worker-1:5432".into(),
                configured_role: "direct".into(),
                reachable: true,
                commit_tps: Some(250.0),
                probe_latency_ms: 0.9,
                ..Default::default()
            }],
            None,
        );
        let mut dvr2 = DvrRingBuffer::new(8);
        dvr2.push(citus_frame.clone());
        let mut sparks2 = SparklineHistory::new(16);
        sparks2.push_frame(&citus_frame);
        let mut canvas2 = CellCanvas::new(130, 38, false, false);
        render_screen(
            &mut canvas2,
            &ViewContext {
                tab: ViewTab::Topology,
                focus_proxy: None,
                dvr: &dvr2,
                sparks: &sparks2,
                poll_interval_ms: 1000,
                phase_tick: 1,
                toast: None,
            },
        );
        let txt2 = canvas2.render_plain_text(false);
        assert!(txt2.contains("citus-coord:5432"), "{txt2}");
        assert!(txt2.contains("WRK citus-worker-1:5432"), "{txt2}");

        // ASCII mode renders sharded badges and worker cards without '?' fallback
        let mut ascii_canvas = CellCanvas::new(130, 38, true, false);
        render_screen(
            &mut ascii_canvas,
            &ViewContext {
                tab: ViewTab::Topology,
                focus_proxy: None,
                dvr: &dvr,
                sparks: &sparks,
                poll_interval_ms: 1000,
                phase_tick: 2,
                toast: None,
            },
        );
        let ascii_txt = ascii_canvas.render_plain_text(false);
        assert!(ascii_txt.is_ascii(), "{ascii_txt}");
        assert!(!ascii_txt.contains('?'), "ASCII emitted '?':\n{ascii_txt}");
    }

    #[test]
    fn multi_proxy_fleet_reconciles_factors_and_diagnosis() {
        let p_nano = ProxySample {
            endpoint: "http://nano-proxy:9090".into(),
            node_id: "nano-proxy".into(),
            reachable: true,
            total_qps: 1800.0,
            sql_avg_ms: 0.7,
            sql_p99_ms: 1.9,
            avg_node_latency_ms: 0.5,
            sessions_open: 8,
            sessions_active: 8,
            pool_enabled: true,
            pool_mode: "transaction".into(),
            pool_reuse_ratio: 0.99,
            sharding: Some(crate::top::model::ShardingSummary {
                enabled: true,
                map_version: 1,
                gini_coefficient: 0.01,
                shards: vec![crate::top::model::ShardSummary {
                    id: "shard-0".into(),
                    primary: "nano-shard-0:5432".into(),
                    slot_count: 5462,
                    writable: true,
                    share_pct: 100.0,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            db_vitals: Some(crate::admin::db_vitals::DbVitalsResponse {
                enabled: true,
                generated_at: "t0".into(),
                cached: false,
                cache_ttl_ms: 1000,
                cluster: Default::default(),
                nodes: vec![crate::admin::db_vitals::NodeDbVitals {
                    address: "nano-shard-0:5432".into(),
                    reachable: true,
                    commit_tps: Some(0.0),
                    blks_hit_per_sec: Some(2400.0),
                    buffer_hit_ratio: Some(1.0),
                    probe_latency_ms: 0.5,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        let p_pg = ProxySample {
            endpoint: "http://pg-proxy:9090".into(),
            node_id: "pg-proxy".into(),
            reachable: true,
            write_leader: Some("pg-primary:5432".into()),
            total_qps: 160.0,
            primary_qps: 100.0,
            offload_read_qps: 60.0,
            sql_avg_ms: 55.0,
            sql_p99_ms: 140.0,
            avg_node_latency_ms: 0.8,
            cache_enabled: true,
            cache_hit_ratio: 0.01,
            cache_inval_per_sec: 35.0,
            sessions_open: 8,
            sessions_active: 8,
            nodes: vec![crate::top::model::ProxyNodeInfo {
                address: "pg-primary:5432".into(),
                role: "primary".into(),
                enabled: true,
                healthy: true,
                write_leader: true,
                latency_ms: 0.8,
                ..Default::default()
            }],
            db_vitals: Some(crate::admin::db_vitals::DbVitalsResponse {
                enabled: true,
                generated_at: "t0".into(),
                cached: false,
                cache_ttl_ms: 1000,
                cluster: Default::default(),
                nodes: vec![crate::admin::db_vitals::NodeDbVitals {
                    address: "pg-primary:5432".into(),
                    reachable: true,
                    commit_tps: Some(32.0),
                    lock_waiting_sessions: 4,
                    max_query_age_ms: 95,
                    top_wait_event: Some("LWLock:WALWrite (4)".into()),
                    buffer_hit_ratio: Some(0.998),
                    probe_latency_ms: 0.8,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        let frame = ClusterFrame::build("12:00:00".into(), vec![p_nano, p_pg], Vec::new(), None);
        let scope_nano = frame.diagnose_scope(Some(0));
        assert_eq!(scope_nano.headline_grade, HealthGrade::Nominal);
        assert!(
            scope_nano.headline.contains("Sharded"),
            "{}",
            scope_nano.headline
        );

        let scope_pg = frame.diagnose_scope(Some(1));
        assert_eq!(scope_pg.headline_grade, HealthGrade::Critical);
        assert!(
            scope_pg.headline.contains("LWLock:WALWrite"),
            "{}",
            scope_pg.headline
        );

        let mut dvr = DvrRingBuffer::new(4);
        dvr.push(frame.clone());
        let mut sparks = SparklineHistory::new(16);
        sparks.push_frame(&frame);
        let mut canvas = CellCanvas::new(126, 36, false, false);
        render_screen(
            &mut canvas,
            &ViewContext {
                tab: ViewTab::Topology,
                focus_proxy: None,
                dvr: &dvr,
                sparks: &sparks,
                poll_interval_ms: 1000,
                phase_tick: 1,
                toast: None,
            },
        );
        let fleet_txt = canvas.render_plain_text(false);
        assert!(fleet_txt.contains("FLEET PIPELINE"), "{fleet_txt}");
        assert!(fleet_txt.contains("nano-proxy"), "{fleet_txt}");
        assert!(fleet_txt.contains("pg-proxy"), "{fleet_txt}");
        assert!(fleet_txt.contains("Flow:1.8k/s"), "{fleet_txt}");

        // F2 Cluster/Shards renders load-share gauges for BOTH sharded and non-sharded clusters.
        for ascii in [false, true] {
            let mut f2 = CellCanvas::new(130, 36, ascii, false);
            render_screen(
                &mut f2,
                &ViewContext {
                    tab: ViewTab::ClusterShards,
                    focus_proxy: None,
                    dvr: &dvr,
                    sparks: &sparks,
                    poll_interval_ms: 1000,
                    phase_tick: 1,
                    toast: None,
                },
            );
            let f2_txt = f2.render_plain_text(false);
            let gauge_lines: Vec<&str> = f2_txt
                .lines()
                .filter(|l| {
                    l.contains(if ascii { "[#" } else { "[█" })
                        || l.contains(if ascii { "[-" } else { "[░" })
                })
                .collect();
            assert!(
                gauge_lines.iter().any(|l| l.contains("nano-shard-0:5432")),
                "missing Nano shard gauge line in F2 (ascii={ascii}):\n{f2_txt}"
            );
            assert!(
                gauge_lines.iter().any(|l| l.contains("pg-primary:5432")),
                "missing PG backend gauge line in F2 (ascii={ascii}):\n{f2_txt}"
            );
            if ascii {
                assert!(!f2_txt.contains('?'), "ASCII F2 emitted '?':\n{f2_txt}");
            }
        }
    }
}
