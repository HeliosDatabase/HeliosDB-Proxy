//! Interactive Hot, Live Control Plane overlay (`t` key) in `heliosdb-proxy top`.
//!
//! `Enter` applies changes ephemerally in RAM (`POST /api/admin/tune` with `persist: false`).
//! `Ctrl+S` applies live AND writes atomically to `proxy.toml` (`persist: true`).
//! `u` triggers `POST /api/admin/tune/undo`.

use crate::admin::tune::TunePatch;
use crate::config::{RateLimitExceededAction, StandbyReads, Strategy, TrMode};
use crate::top::canvas::{palette, CellCanvas, HitTarget, Rect, Style};
use crate::top::model::{format_bytes, ClusterFrame, ProxySample};
use crate::top::term::KeyCode;
use serde_json::{json, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlCategory {
    RoutingAndHa = 0,
    RateLimitAndTenants = 1,
    CacheAndAnalytics = 2,
    CircuitBreaker = 3,
    QuickOps = 4,
}

impl ControlCategory {
    pub const ALL: [Self; 5] = [
        Self::RoutingAndHa,
        Self::RateLimitAndTenants,
        Self::CacheAndAnalytics,
        Self::CircuitBreaker,
        Self::QuickOps,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::RoutingAndHa => "1.Routing/HA",
            Self::RateLimitAndTenants => "2.RateLimit",
            Self::CacheAndAnalytics => "3.Cache/SQL",
            Self::CircuitBreaker => "4.Circuit",
            Self::QuickOps => "5.QuickOps",
        }
    }
}

#[derive(Debug, Clone)]
pub enum ControlActionRequest {
    Tune {
        patch: TunePatch,
        persist: bool,
        fleet_fanout: bool,
    },
    Undo {
        fleet_fanout: bool,
    },
    HttpPost {
        path: String,
        body: Option<Value>,
        fleet_fanout: bool,
        summary: String,
    },
}

#[derive(Debug, Clone)]
pub struct ControlDrawer {
    pub open: bool,
    pub category: ControlCategory,
    pub selected_row: usize,
    pub fleet_fanout: bool,
    pub pending: TunePatch,
    pub pending_op_confirm: Option<usize>,
}

impl Default for ControlDrawer {
    fn default() -> Self {
        Self::new()
    }
}

impl ControlDrawer {
    pub fn new() -> Self {
        Self {
            open: false,
            category: ControlCategory::RoutingAndHa,
            selected_row: 0,
            fleet_fanout: false,
            pending: TunePatch::default(),
            pending_op_confirm: None,
        }
    }

    pub fn open_for(&mut self, cluster_len: usize) {
        self.open = true;
        self.fleet_fanout = cluster_len > 1;
        self.pending = TunePatch::default();
        self.pending_op_confirm = None;
        self.selected_row = 0;
    }

    pub fn close(&mut self) {
        self.open = false;
        self.pending_op_confirm = None;
    }

    fn row_count(&self, frame: Option<&ClusterFrame>, focus: Option<usize>) -> usize {
        match self.category {
            ControlCategory::RoutingAndHa => 9,
            ControlCategory::RateLimitAndTenants => 4,
            ControlCategory::CacheAndAnalytics => 4,
            ControlCategory::CircuitBreaker => 4,
            ControlCategory::QuickOps => {
                let node_ops = frame
                    .and_then(|f| active_proxy(f, focus))
                    .map(|p| p.nodes.len())
                    .unwrap_or(0);
                6 + node_ops
            }
        }
    }

    /// Handle a keystroke while the Hot-Tune drawer is visible.
    pub fn handle_key(
        &mut self,
        key: KeyCode,
        frame: Option<&ClusterFrame>,
        focus: Option<usize>,
    ) -> Option<ControlActionRequest> {
        let rows = self.row_count(frame, focus).max(1);
        match key {
            KeyCode::Esc | KeyCode::Char('t') => {
                self.close();
                None
            }
            KeyCode::Tab => {
                let next = ((self.category as usize) + 1) % ControlCategory::ALL.len();
                self.category = ControlCategory::ALL[next];
                self.selected_row = 0;
                self.pending_op_confirm = None;
                None
            }
            KeyCode::BackTab => {
                let next = (self.category as usize + ControlCategory::ALL.len() - 1)
                    % ControlCategory::ALL.len();
                self.category = ControlCategory::ALL[next];
                self.selected_row = 0;
                self.pending_op_confirm = None;
                None
            }
            KeyCode::Char('s') => {
                self.fleet_fanout = !self.fleet_fanout;
                None
            }
            KeyCode::Up | KeyCode::Char('k') => {
                self.selected_row = self.selected_row.saturating_sub(1);
                self.pending_op_confirm = None;
                None
            }
            KeyCode::Down | KeyCode::Char('j') => {
                if self.selected_row + 1 < rows {
                    self.selected_row += 1;
                }
                self.pending_op_confirm = None;
                None
            }
            KeyCode::Left | KeyCode::Char('h') => {
                self.adjust_selected(-1, frame, focus);
                None
            }
            KeyCode::Right | KeyCode::Char('l') => {
                self.adjust_selected(1, frame, focus);
                None
            }
            KeyCode::Char('u') => Some(ControlActionRequest::Undo {
                fleet_fanout: self.fleet_fanout,
            }),
            KeyCode::Enter => {
                if self.category == ControlCategory::QuickOps {
                    if self.pending_op_confirm == Some(self.selected_row) {
                        self.pending_op_confirm = None;
                        return self.build_quick_op(self.selected_row, frame, focus);
                    }
                    self.pending_op_confirm = Some(self.selected_row);
                    return None;
                }
                if !self.pending.is_empty() {
                    let patch = std::mem::take(&mut self.pending);
                    return Some(ControlActionRequest::Tune {
                        patch,
                        persist: false,
                        fleet_fanout: self.fleet_fanout,
                    });
                }
                None
            }
            KeyCode::Char('y') if self.category == ControlCategory::QuickOps => {
                if self.pending_op_confirm == Some(self.selected_row) {
                    self.pending_op_confirm = None;
                    return self.build_quick_op(self.selected_row, frame, focus);
                }
                None
            }
            KeyCode::CtrlS => {
                if self.category != ControlCategory::QuickOps && !self.pending.is_empty() {
                    let patch = std::mem::take(&mut self.pending);
                    return Some(ControlActionRequest::Tune {
                        patch,
                        persist: true,
                        fleet_fanout: self.fleet_fanout,
                    });
                }
                None
            }
            KeyCode::Char(c @ '1'..='5') => {
                let idx = (c as usize) - ('1' as usize);
                self.category = ControlCategory::ALL[idx];
                self.selected_row = 0;
                self.pending_op_confirm = None;
                None
            }
            _ => None,
        }
    }

    fn adjust_selected(&mut self, dir: i32, frame: Option<&ClusterFrame>, focus: Option<usize>) {
        let Some(cur) = frame
            .and_then(|f| active_proxy(f, focus))
            .and_then(|p| p.tune_state.as_ref())
            .map(|t| &t.current)
        else {
            return;
        };

        match self.category {
            ControlCategory::RoutingAndHa => match self.selected_row {
                0 => {
                    let base = self
                        .pending
                        .read_write_split
                        .unwrap_or(cur.read_write_split);
                    self.pending.read_write_split = Some(!base);
                }
                1 => {
                    let opts = [
                        Strategy::RoundRobin,
                        Strategy::LeastConnections,
                        Strategy::PowerOfTwo,
                        Strategy::LatencyBased,
                        Strategy::WeightedRoundRobin,
                        Strategy::Random,
                    ];
                    let cur_s = self.pending.read_strategy.unwrap_or(cur.read_strategy);
                    let pos = opts.iter().position(|&s| s == cur_s).unwrap_or(0);
                    let next = (pos as i32 + dir).rem_euclid(opts.len() as i32) as usize;
                    self.pending.read_strategy = Some(opts[next]);
                }
                2 => {
                    let opts = [
                        StandbyReads::Async,
                        StandbyReads::Sync,
                        StandbyReads::Primary,
                    ];
                    let cur_s = self.pending.standby_reads.unwrap_or(cur.standby_reads);
                    let pos = opts.iter().position(|&s| s == cur_s).unwrap_or(0);
                    let next = (pos as i32 + dir).rem_euclid(opts.len() as i32) as usize;
                    self.pending.standby_reads = Some(opts[next]);
                }
                3 => {
                    let b = self
                        .pending
                        .latency_threshold_ms
                        .unwrap_or(cur.latency_threshold_ms);
                    self.pending.latency_threshold_ms = Some(step_u64(b, dir, 10, 0, 5_000));
                }
                4 => {
                    let b = self
                        .pending
                        .lag_routing_enabled
                        .unwrap_or(cur.lag_routing_enabled);
                    self.pending.lag_routing_enabled = Some(!b);
                }
                5 => {
                    let b = self.pending.max_lag_bytes.unwrap_or(cur.max_lag_bytes);
                    self.pending.max_lag_bytes =
                        Some(step_u64(b, dir, 1024 * 1024, 0, 512 * 1024 * 1024));
                }
                6 => {
                    let b = self.pending.ryw_window_ms.unwrap_or(cur.ryw_window_ms);
                    self.pending.ryw_window_ms = Some(step_u64(b, dir, 100, 0, 30_000));
                }
                7 => {
                    let b = self
                        .pending
                        .write_timeout_secs
                        .unwrap_or(cur.write_timeout_secs);
                    self.pending.write_timeout_secs = Some(step_u64(b, dir, 5, 1, 300));
                }
                8 => {
                    let opts = [
                        TrMode::None,
                        TrMode::Session,
                        TrMode::Select,
                        TrMode::Transaction,
                    ];
                    let cur_s = self.pending.tr_mode.unwrap_or(cur.tr_mode);
                    let pos = opts.iter().position(|&s| s == cur_s).unwrap_or(0);
                    let next = (pos as i32 + dir).rem_euclid(opts.len() as i32) as usize;
                    self.pending.tr_mode = Some(opts[next]);
                    self.pending.tr_enabled = Some(opts[next] != TrMode::None);
                }
                _ => {}
            },
            ControlCategory::RateLimitAndTenants => match self.selected_row {
                0 => {
                    let b = self.pending.rate_limit_qps.unwrap_or(cur.rate_limit_qps);
                    self.pending.rate_limit_qps =
                        Some(step_u64(b as u64, dir, 250, 1, 1_000_000) as u32);
                }
                1 => {
                    let b = self
                        .pending
                        .rate_limit_burst
                        .unwrap_or(cur.rate_limit_burst);
                    self.pending.rate_limit_burst =
                        Some(step_u64(b as u64, dir, 500, 1, 2_000_000) as u32);
                }
                2 => {
                    let b = self
                        .pending
                        .rate_limit_max_concurrent
                        .unwrap_or(cur.rate_limit_max_concurrent);
                    self.pending.rate_limit_max_concurrent =
                        Some(step_u64(b as u64, dir, 5, 0, 10_000) as u32);
                }
                3 => {
                    let opts = ["reject", "queue", "throttle"];
                    let cur_s = self.pending.rate_limit_on_limit.as_deref().unwrap_or(
                        match cur.rate_limit_on_limit {
                            RateLimitExceededAction::Reject => "reject",
                            RateLimitExceededAction::Queue => "queue",
                            RateLimitExceededAction::Throttle => "throttle",
                        },
                    );
                    let pos = opts.iter().position(|&s| s == cur_s).unwrap_or(0);
                    let next = (pos as i32 + dir).rem_euclid(opts.len() as i32) as usize;
                    self.pending.rate_limit_on_limit = Some(opts[next].to_string());
                }
                _ => {}
            },
            ControlCategory::CacheAndAnalytics => match self.selected_row {
                0 => {
                    let b = self
                        .pending
                        .max_cacheable_response_bytes
                        .unwrap_or(cur.max_cacheable_response_bytes);
                    self.pending.max_cacheable_response_bytes =
                        Some(step_u64(b as u64, dir, 64 * 1024, 4096, 64 * 1024 * 1024) as usize);
                }
                1 => {
                    let b = self.pending.slow_query_ms.unwrap_or(cur.slow_query_ms);
                    self.pending.slow_query_ms = Some(step_u64(b, dir, 25, 0, 60_000));
                }
                2 => {
                    let b = self
                        .pending
                        .analytics_sample_rate
                        .unwrap_or(cur.analytics_sample_rate);
                    let next = (b + (dir as f64) * 0.1).clamp(0.0, 1.0);
                    self.pending.analytics_sample_rate = Some((next * 100.0).round() / 100.0);
                }
                3 => {
                    let b = self
                        .pending
                        .expose_query_text
                        .unwrap_or(cur.expose_query_text);
                    self.pending.expose_query_text = Some(!b);
                }
                _ => {}
            },
            ControlCategory::CircuitBreaker => match self.selected_row {
                0 => {
                    let b = self
                        .pending
                        .circuit_failure_threshold
                        .unwrap_or(cur.circuit_failure_threshold);
                    self.pending.circuit_failure_threshold =
                        Some(step_u64(b as u64, dir, 1, 1, 100) as u32);
                }
                1 => {
                    let b = self
                        .pending
                        .circuit_open_secs
                        .unwrap_or(cur.circuit_open_secs);
                    self.pending.circuit_open_secs = Some(step_u64(b, dir, 2, 1, 300));
                }
                2 => {
                    let b = self
                        .pending
                        .circuit_adaptive_enabled
                        .unwrap_or(cur.circuit_adaptive_enabled);
                    self.pending.circuit_adaptive_enabled = Some(!b);
                }
                3 => {
                    let b = self
                        .pending
                        .circuit_adaptive_sigma
                        .unwrap_or(cur.circuit_adaptive_sigma);
                    let next = (b + (dir as f64) * 0.5).clamp(0.5, 10.0);
                    self.pending.circuit_adaptive_sigma = Some((next * 10.0).round() / 10.0);
                }
                _ => {}
            },
            ControlCategory::QuickOps => {}
        }
    }

    fn build_quick_op(
        &self,
        row: usize,
        frame: Option<&ClusterFrame>,
        focus: Option<usize>,
    ) -> Option<ControlActionRequest> {
        let p = frame.and_then(|f| active_proxy(f, focus))?;
        let req = match row {
            0 => ControlActionRequest::HttpPost {
                path: if p.draining {
                    "/api/admin/undrain"
                } else {
                    "/api/admin/drain"
                }
                .to_string(),
                body: None,
                fleet_fanout: self.fleet_fanout,
                summary: if p.draining { "undrain" } else { "drain" }.to_string(),
            },
            1 => {
                let is_holding = p.switchover_state.eq_ignore_ascii_case("holding");
                ControlActionRequest::HttpPost {
                    path: "/api/switchover".to_string(),
                    body: Some(json!({ "action": if is_holding { "release" } else { "hold" } })),
                    fleet_fanout: self.fleet_fanout,
                    summary: if is_holding {
                        "switchover release"
                    } else {
                        "switchover hold"
                    }
                    .to_string(),
                }
            }
            2 => ControlActionRequest::HttpPost {
                path: "/api/cache/flush".to_string(),
                body: Some(json!({})),
                fleet_fanout: self.fleet_fanout,
                summary: "cache flush".to_string(),
            },
            3 => ControlActionRequest::HttpPost {
                path: "/plugins/reload".to_string(),
                body: None,
                fleet_fanout: self.fleet_fanout,
                summary: "plugins reload".to_string(),
            },
            4 => ControlActionRequest::HttpPost {
                path: "/api/admin/reload".to_string(),
                body: None,
                fleet_fanout: self.fleet_fanout,
                summary: "reload proxy.toml".to_string(),
            },
            5 => {
                let target_node = p
                    .nodes
                    .iter()
                    .find(|n| n.circuit.as_deref() != Some("closed"))
                    .or_else(|| p.nodes.first())?
                    .address
                    .clone();
                ControlActionRequest::HttpPost {
                    path: "/api/circuit".to_string(),
                    body: Some(json!({ "node": target_node, "action": "reset" })),
                    fleet_fanout: self.fleet_fanout,
                    summary: format!("reset circuit ({target_node})"),
                }
            }
            idx => {
                let n = p.nodes.get(idx - 6)?;
                let op = if n.enabled { "disable" } else { "enable" };
                ControlActionRequest::HttpPost {
                    path: format!("/nodes/{}/{op}", n.address),
                    body: None,
                    fleet_fanout: self.fleet_fanout,
                    summary: format!("{op} {}", n.address),
                }
            }
        };
        Some(req)
    }

    pub fn render(
        &self,
        canvas: &mut CellCanvas,
        frame: Option<&ClusterFrame>,
        focus: Option<usize>,
    ) {
        if !self.open {
            return;
        }
        let w = canvas.width();
        let h = canvas.height();
        let mw = w.saturating_sub(6).min(104).max(34.min(w));
        let mh = h.saturating_sub(4).min(22).max(10.min(h));
        let mx = (w - mw) / 2;
        let my = (h - mh) / 2;
        let modal = Rect::new(mx, my, mw, mh);

        let bg = Style::fg(palette::TEXT).bg(palette::PANEL_BG);
        canvas.fill_rect(modal, ' ', bg);
        let p = frame.and_then(|f| active_proxy(f, focus));
        let can_persist = p
            .and_then(|s| s.tune_state.as_ref())
            .is_some_and(|t| t.can_persist);
        let scope = if self.fleet_fanout && frame.is_some_and(|f| f.proxies.len() > 1) {
            format!(
                "Entire Fleet ({}/{})",
                frame.map_or(1, |f| f.proxies.len()),
                frame.map_or(1, |f| f.proxies.len())
            )
        } else {
            p.map_or("localhost".to_string(), |s| s.node_id.clone())
        };
        canvas.draw_box(
            modal,
            &format!("LIVE CONTROL PLANE | Target [s]: {scope}"),
            Style::fg(palette::AMBER).bg(palette::PANEL_BG).bold(),
            Style::fg(palette::AMBER).bg(palette::PANEL_BG).bold(),
        );

        let inner = modal.inner();
        if inner.h < 4 {
            return;
        }

        // Category strip
        let mut cx = inner.x;
        for (i, cat) in ControlCategory::ALL.iter().enumerate() {
            let lbl = format!(" {} ", cat.label());
            let lw = lbl.chars().count() as u16;
            if cx + lw >= inner.x + inner.w {
                break;
            }
            let st = if self.category == *cat {
                Style::fg(palette::TEXT).bg(palette::SELECT_BG).bold()
            } else {
                Style::fg(palette::MUTED).bg(palette::PANEL_BG)
            };
            canvas.draw_str(cx, inner.y, lw, &lbl, st);
            canvas.register_hit(HitTarget::TuneCategory(i), Rect::new(cx, inner.y, lw, 1));
            cx += lw + 1;
        }
        canvas.draw_hline(
            inner.x,
            inner.y + 1,
            inner.w,
            Style::fg(palette::BORDER).bg(palette::PANEL_BG),
        );

        let rows = self.build_display_rows(p);
        let content_top = inner.y + 2;
        let content_h = inner.h.saturating_sub(4);
        for (i, (label, val, scope_tag)) in rows.iter().enumerate() {
            let y = content_top + i as u16;
            if y >= content_top + content_h {
                break;
            }
            let selected = i == self.selected_row;
            let row_st = if selected {
                Style::fg(palette::TEXT).bg(palette::SELECT_BG).bold()
            } else {
                bg
            };
            canvas.fill_rect(Rect::new(inner.x, y, inner.w, 1), ' ', row_st);
            let confirm_tag = if self.category == ControlCategory::QuickOps
                && self.pending_op_confirm == Some(i)
            {
                " [CONFIRM: Enter/y] "
            } else {
                ""
            };
            let line = format!(
                "{} {:<30} : {:<20} {confirm_tag}{}",
                if selected { "▸" } else { " " },
                label,
                val,
                scope_tag
            );
            canvas.draw_str_ellipsis(inner.x, y, inner.w, &line, row_st);
        }

        // Bottom legend inside modal
        let ly = inner.y + inner.h.saturating_sub(2);
        canvas.draw_hline(
            inner.x,
            ly,
            inner.w,
            Style::fg(palette::BORDER).bg(palette::PANEL_BG),
        );
        let persist_hint = if can_persist {
            "[Ctrl+S] Apply+Save proxy.toml"
        } else {
            "[Ctrl+S] Save disabled (no --config)"
        };
        let footer = format!(
            "[◀▶] Adjust  [Enter] Ephemeral RAM Apply  {persist_hint}  [u] Undo  [Esc] Close"
        );
        canvas.draw_str_ellipsis(
            inner.x,
            ly + 1,
            inner.w,
            &footer,
            Style::fg(palette::CYAN).bg(palette::PANEL_BG).bold(),
        );
    }

    fn build_display_rows(&self, p: Option<&ProxySample>) -> Vec<(String, String, &'static str)> {
        let Some(cur) = p.and_then(|s| s.tune_state.as_ref()).map(|t| &t.current) else {
            if self.category == ControlCategory::QuickOps {
                return self.quick_ops_rows(p);
            }
            return vec![("No /api/admin/tune state yet".into(), "--".into(), "")];
        };

        match self.category {
            ControlCategory::RoutingAndHa => vec![
                (
                    "Read/Write Split".into(),
                    if self
                        .pending
                        .read_write_split
                        .unwrap_or(cur.read_write_split)
                    {
                        "ON"
                    } else {
                        "OFF"
                    }
                    .into(),
                    "[live: new sess]",
                ),
                (
                    "Replica LB Strategy".into(),
                    format!(
                        "{:?}",
                        self.pending.read_strategy.unwrap_or(cur.read_strategy)
                    ),
                    "[live: new sess]",
                ),
                (
                    "Standby Reads".into(),
                    format!(
                        "{:?}",
                        self.pending.standby_reads.unwrap_or(cur.standby_reads)
                    ),
                    "[live: new sess]",
                ),
                (
                    "Latency Exclusion (ms)".into(),
                    format!(
                        "{} ms",
                        self.pending
                            .latency_threshold_ms
                            .unwrap_or(cur.latency_threshold_ms)
                    ),
                    "[live: all sess]",
                ),
                (
                    "Lag Routing".into(),
                    if self
                        .pending
                        .lag_routing_enabled
                        .unwrap_or(cur.lag_routing_enabled)
                    {
                        "ON"
                    } else {
                        "OFF"
                    }
                    .into(),
                    "[live: new sess]",
                ),
                (
                    "Max WAL Lag Cutoff".into(),
                    format_bytes(self.pending.max_lag_bytes.unwrap_or(cur.max_lag_bytes)),
                    "[live: new sess]",
                ),
                (
                    "Read-Your-Writes Window".into(),
                    format!(
                        "{} ms",
                        self.pending.ryw_window_ms.unwrap_or(cur.ryw_window_ms)
                    ),
                    "[live: new sess]",
                ),
                (
                    "Write Recovery Timeout".into(),
                    format!(
                        "{} s",
                        self.pending
                            .write_timeout_secs
                            .unwrap_or(cur.write_timeout_secs)
                    ),
                    "[live: new sess]",
                ),
                (
                    "Transaction Replay Mode".into(),
                    format!("{:?}", self.pending.tr_mode.unwrap_or(cur.tr_mode)),
                    "[live: all/new]",
                ),
            ],
            ControlCategory::RateLimitAndTenants => vec![
                (
                    "Rate Limit QPS".into(),
                    format!(
                        "{}",
                        self.pending.rate_limit_qps.unwrap_or(cur.rate_limit_qps)
                    ),
                    "[live: all sess]",
                ),
                (
                    "Rate Limit Burst".into(),
                    format!(
                        "{}",
                        self.pending
                            .rate_limit_burst
                            .unwrap_or(cur.rate_limit_burst)
                    ),
                    "[live: all sess]",
                ),
                (
                    "Max Concurrent In-Flight".into(),
                    format!(
                        "{}",
                        self.pending
                            .rate_limit_max_concurrent
                            .unwrap_or(cur.rate_limit_max_concurrent)
                    ),
                    "[live: all sess]",
                ),
                (
                    "Exceeded Action".into(),
                    self.pending
                        .rate_limit_on_limit
                        .clone()
                        .unwrap_or_else(|| format!("{:?}", cur.rate_limit_on_limit)),
                    "[live: all sess]",
                ),
            ],
            ControlCategory::CacheAndAnalytics => vec![
                (
                    "Max Cacheable Bytes".into(),
                    format_bytes(
                        self.pending
                            .max_cacheable_response_bytes
                            .unwrap_or(cur.max_cacheable_response_bytes)
                            as u64,
                    ),
                    "[live: all sess]",
                ),
                (
                    "Slow Query Threshold".into(),
                    format!(
                        "{} ms",
                        self.pending.slow_query_ms.unwrap_or(cur.slow_query_ms)
                    ),
                    "[live: all sess]",
                ),
                (
                    "Analytics Sample Rate".into(),
                    format!(
                        "{:.0}%",
                        self.pending
                            .analytics_sample_rate
                            .unwrap_or(cur.analytics_sample_rate)
                            * 100.0
                    ),
                    "[live: all sess]",
                ),
                (
                    "Expose Query Text".into(),
                    if self
                        .pending
                        .expose_query_text
                        .unwrap_or(cur.expose_query_text)
                    {
                        "ON"
                    } else {
                        "OFF"
                    }
                    .into(),
                    "[live: all sess]",
                ),
            ],
            ControlCategory::CircuitBreaker => vec![
                (
                    "Failure Threshold".into(),
                    format!(
                        "{}",
                        self.pending
                            .circuit_failure_threshold
                            .unwrap_or(cur.circuit_failure_threshold)
                    ),
                    "[live: all sess]",
                ),
                (
                    "Cooldown / Open (s)".into(),
                    format!(
                        "{} s",
                        self.pending
                            .circuit_open_secs
                            .unwrap_or(cur.circuit_open_secs)
                    ),
                    "[live: all sess]",
                ),
                (
                    "Adaptive Threshold".into(),
                    if self
                        .pending
                        .circuit_adaptive_enabled
                        .unwrap_or(cur.circuit_adaptive_enabled)
                    {
                        "ON"
                    } else {
                        "OFF"
                    }
                    .into(),
                    "[live: all sess]",
                ),
                (
                    "Adaptive Sigma (σ)".into(),
                    format!(
                        "{:.1}",
                        self.pending
                            .circuit_adaptive_sigma
                            .unwrap_or(cur.circuit_adaptive_sigma)
                    ),
                    "[live: all sess]",
                ),
            ],
            ControlCategory::QuickOps => self.quick_ops_rows(p),
        }
    }

    fn quick_ops_rows(&self, p: Option<&ProxySample>) -> Vec<(String, String, &'static str)> {
        let mut rows = vec![
            (
                "Toggle Proxy Drain".into(),
                if p.is_some_and(|s| s.draining) {
                    "UNDRAIN"
                } else {
                    "DRAIN"
                }
                .into(),
                "[POST /api/admin/...]",
            ),
            (
                "Switchover Write-Hold Gate".into(),
                if p.is_some_and(|s| s.switchover_state.eq_ignore_ascii_case("holding")) {
                    "RELEASE"
                } else {
                    "HOLD"
                }
                .into(),
                "[POST /api/switchover]",
            ),
            (
                "Flush Query & Edge Caches".into(),
                "EXECUTE".into(),
                "[POST /api/cache/flush]",
            ),
            (
                "Reload WASM Plugins".into(),
                "EXECUTE".into(),
                "[POST /plugins/reload]",
            ),
            (
                "Reload proxy.toml from Disk".into(),
                "EXECUTE".into(),
                "[POST /api/admin/reload]",
            ),
            (
                "Reset Node Circuit Breaker".into(),
                "EXECUTE".into(),
                "[POST /api/circuit]",
            ),
        ];
        if let Some(s) = p {
            for n in &s.nodes {
                rows.push((
                    format!("Node {}", n.address),
                    if n.enabled { "DISABLE" } else { "ENABLE" }.into(),
                    "[POST /nodes/...]",
                ));
            }
        }
        rows
    }
}

fn active_proxy(f: &ClusterFrame, focus: Option<usize>) -> Option<&ProxySample> {
    match focus {
        Some(i) if i < f.proxies.len() => Some(&f.proxies[i]),
        _ => f
            .proxies
            .iter()
            .find(|p| p.reachable)
            .or_else(|| f.proxies.first()),
    }
}

fn step_u64(val: u64, dir: i32, step: u64, min: u64, max: u64) -> u64 {
    if dir >= 0 {
        val.saturating_add(step).min(max)
    } else {
        val.saturating_sub(step).max(min)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::tune::current_snapshot;
    use crate::config::ProxyConfig;
    use crate::top::model::{ClusterFrame, TuneStateSummary};

    #[test]
    fn enter_sends_ephemeral_and_ctrl_s_sends_persisted_tune_request() {
        let cfg = ProxyConfig::default();
        let sample = ProxySample {
            endpoint: "http://127.0.0.1:9090".into(),
            node_id: "proxy-1".into(),
            reachable: true,
            tune_state: Some(TuneStateSummary {
                config_sha256: "abc".into(),
                can_persist: true,
                config_path: Some("/etc/helios/proxy.toml".into()),
                can_undo: false,
                undo_depth: 0,
                current: current_snapshot(&cfg),
            }),
            ..Default::default()
        };
        let frame = ClusterFrame::build("12:00:00".into(), vec![sample], Vec::new(), None);

        let mut drawer = ControlDrawer::new();
        drawer.open_for(1);
        // Toggle read_write_split (row 0)
        assert!(drawer
            .handle_key(KeyCode::Right, Some(&frame), None)
            .is_none());
        match drawer.handle_key(KeyCode::Enter, Some(&frame), None) {
            Some(ControlActionRequest::Tune { patch, persist, .. }) => {
                assert!(!persist, "Enter must apply ephemerally");
                assert_eq!(patch.read_write_split, Some(false));
            }
            other => panic!("unexpected action: {other:?}"),
        }

        // Toggle again and press Ctrl+S -> persist = true
        assert!(drawer
            .handle_key(KeyCode::Right, Some(&frame), None)
            .is_none());
        match drawer.handle_key(KeyCode::CtrlS, Some(&frame), None) {
            Some(ControlActionRequest::Tune { patch, persist, .. }) => {
                assert!(persist, "Ctrl+S must persist");
                assert_eq!(patch.read_write_split, Some(false));
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }
}
