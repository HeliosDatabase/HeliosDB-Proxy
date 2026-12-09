//! Double-buffered 24-bit ANSI/Unicode & 7-bit ASCII terminal cell renderer.
//!
//! Computes minimal cell diffs between frames and clips all drawing coordinates
//! safely so narrow or resized terminals never panic.

use std::io::Write as _;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Color {
    #[default]
    Reset,
    Rgb(u8, u8, u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Style {
    pub fg: Color,
    pub bg: Color,
    pub bold: bool,
    pub dim: bool,
    pub underline: bool,
}

impl Style {
    pub fn fg(fg: Color) -> Self {
        Self {
            fg,
            ..Default::default()
        }
    }

    pub fn bold(mut self) -> Self {
        self.bold = true;
        self
    }

    pub fn dim(mut self) -> Self {
        self.dim = true;
        self
    }

    pub fn bg(mut self, bg: Color) -> Self {
        self.bg = bg;
        self
    }
}

/// Quest Spotlight high-contrast dark terminal palette.
pub mod palette {
    use super::{Color, Style};

    pub const GREEN: Color = Color::Rgb(57, 211, 83);
    pub const AMBER: Color = Color::Rgb(240, 180, 41);
    pub const RED: Color = Color::Rgb(248, 81, 73);
    pub const CYAN: Color = Color::Rgb(88, 166, 255);
    pub const VIOLET: Color = Color::Rgb(188, 140, 255);
    pub const TEXT: Color = Color::Rgb(230, 237, 243);
    pub const MUTED: Color = Color::Rgb(139, 148, 158);
    pub const BORDER: Color = Color::Rgb(72, 79, 88);
    pub const PANEL_BG: Color = Color::Rgb(22, 27, 34);
    pub const HEADER_BG: Color = Color::Rgb(33, 38, 45);
    pub const SELECT_BG: Color = Color::Rgb(31, 66, 117);

    pub fn text() -> Style {
        Style::fg(TEXT)
    }

    pub fn muted() -> Style {
        Style::fg(MUTED)
    }

    pub fn border() -> Style {
        Style::fg(BORDER)
    }

    pub fn title() -> Style {
        Style::fg(CYAN).bold()
    }

    pub fn ok() -> Style {
        Style::fg(GREEN).bold()
    }

    pub fn warn() -> Style {
        Style::fg(AMBER).bold()
    }

    pub fn crit() -> Style {
        Style::fg(RED).bold()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthGrade {
    Nominal,
    Warning,
    Critical,
    IdleOrHold,
}

impl HealthGrade {
    pub fn style(self) -> Style {
        match self {
            Self::Nominal => palette::ok(),
            Self::Warning => palette::warn(),
            Self::Critical => palette::crit(),
            Self::IdleOrHold => Style::fg(palette::CYAN).bold(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rect {
    pub x: u16,
    pub y: u16,
    pub w: u16,
    pub h: u16,
}

impl Rect {
    pub fn new(x: u16, y: u16, w: u16, h: u16) -> Self {
        Self { x, y, w, h }
    }

    pub fn contains(&self, col: u16, row: u16) -> bool {
        col >= self.x
            && col < self.x.saturating_add(self.w)
            && row >= self.y
            && row < self.y.saturating_add(self.h)
    }

    pub fn inner(&self) -> Self {
        Self {
            x: self.x.saturating_add(1),
            y: self.y.saturating_add(1),
            w: self.w.saturating_sub(2),
            h: self.h.saturating_sub(2),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewTab {
    Topology = 1,
    ClusterShards = 2,
    SessionsLocks = 3,
    SlowSql = 4,
    CacheHeatmap = 5,
    PoolsAndHa = 6,
}

impl ViewTab {
    pub const ALL: [ViewTab; 6] = [
        ViewTab::Topology,
        ViewTab::ClusterShards,
        ViewTab::SessionsLocks,
        ViewTab::SlowSql,
        ViewTab::CacheHeatmap,
        ViewTab::PoolsAndHa,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::Topology => "Topology",
            Self::ClusterShards => "Cluster/Shards",
            Self::SessionsLocks => "Sessions&Locks",
            Self::SlowSql => "SlowSQL",
            Self::CacheHeatmap => "Cache",
            Self::PoolsAndHa => "Pools&HA",
        }
    }

    pub fn from_cli_name(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "topo" | "topology" => Some(Self::Topology),
            "2" | "cluster" | "shards" | "shard" => Some(Self::ClusterShards),
            "3" | "sessions" | "locks" => Some(Self::SessionsLocks),
            "4" | "slow" | "slowsql" | "sql" => Some(Self::SlowSql),
            "5" | "cache" | "heatmap" => Some(Self::CacheHeatmap),
            "6" | "pools" | "ha" => Some(Self::PoolsAndHa),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HitTarget {
    Tab(ViewTab),
    ProxyFocus(Option<usize>),
    TuneOpen,
    TuneCategory(usize),
    DvrToggle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HitBox {
    pub target: HitTarget,
    pub rect: Rect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cell {
    ch: char,
    style: Style,
    continuation: bool,
}

impl Default for Cell {
    fn default() -> Self {
        Self {
            ch: ' ',
            style: Style::default(),
            continuation: false,
        }
    }
}

/// Pure-Rust Unicode terminal cell display width without external crates.
pub fn char_width(c: char) -> usize {
    let cp = c as u32;
    if cp < 0x20 || (0x7f..0xa0).contains(&cp) {
        return 0;
    }
    // Combining diacritics / variation selectors / zero-width joiner.
    if (0x0300..=0x036F).contains(&cp)
        || (0x1AB0..=0x1AFF).contains(&cp)
        || (0x1DC0..=0x1DFF).contains(&cp)
        || (0x200B..=0x200F).contains(&cp)
        || (0xFE00..=0xFE0F).contains(&cp)
        || (0xE0100..=0xE01EF).contains(&cp)
    {
        return 0;
    }
    // Double-width CJK, wide emoji blocks, and emoji-presentation symbols in Miscellaneous Technical/Symbols/Dingbats.
    if (0x1100..=0x115F).contains(&cp)
        || (0x231A..=0x231B).contains(&cp)
        || (0x23E9..=0x23FA).contains(&cp)
        || (0x2614..=0x2615).contains(&cp)
        || (0x2648..=0x2653).contains(&cp)
        || (0x26A0..=0x26A1).contains(&cp)
        || (0x26AA..=0x26AB).contains(&cp)
        || (0x2705..=0x270B).contains(&cp)
        || cp == 0x2728
        || (0x274C..=0x2757).contains(&cp)
        || (0x2E80..=0xA4CF).contains(&cp)
        || (0xAC00..=0xD7A3).contains(&cp)
        || (0xF900..=0xFAFF).contains(&cp)
        || (0xFE10..=0xFE6F).contains(&cp)
        || (0xFF01..=0xFF60).contains(&cp)
        || (0xFFE0..=0xFFE6).contains(&cp)
        || (0x1F300..=0x1FAFF).contains(&cp)
        || (0x20000..=0x3FFFF).contains(&cp)
    {
        return 2;
    }
    1
}

/// Geometry and flow state for [`CellCanvas::draw_conduit`].
pub struct ConduitSpec<'a> {
    pub x1: u16,
    pub y: u16,
    pub x2: u16,
    pub label: &'a str,
    pub rate_qps: f64,
    pub grade: HealthGrade,
    pub phase_tick: u64,
}

/// Double-buffered terminal canvas.
pub struct CellCanvas {
    width: u16,
    height: u16,
    cur: Vec<Cell>,
    prev: Vec<Cell>,
    pub ascii: bool,
    pub color_enabled: bool,
    hit_boxes: Vec<HitBox>,
}

impl CellCanvas {
    pub fn new(width: u16, height: u16, ascii: bool, color_enabled: bool) -> Self {
        let len = usize::from(width) * usize::from(height);
        Self {
            width,
            height,
            cur: vec![Cell::default(); len],
            prev: vec![Cell::default(); len],
            ascii,
            color_enabled,
            hit_boxes: Vec::with_capacity(32),
        }
    }

    pub fn width(&self) -> u16 {
        self.width
    }

    pub fn height(&self) -> u16 {
        self.height
    }

    pub fn resize(&mut self, width: u16, height: u16) {
        if self.width == width && self.height == height {
            return;
        }
        self.width = width;
        self.height = height;
        let len = usize::from(width) * usize::from(height);
        self.cur.resize(len, Cell::default());
        self.cur.fill(Cell::default());
        self.prev.resize(len, Cell::default());
        self.prev.fill(Cell::default());
        self.hit_boxes.clear();
    }

    pub fn clear(&mut self, base_style: Style) {
        self.cur.fill(Cell {
            ch: ' ',
            style: base_style,
            continuation: false,
        });
        self.hit_boxes.clear();
    }

    pub fn register_hit(&mut self, target: HitTarget, rect: Rect) {
        if rect.w > 0 && rect.h > 0 {
            self.hit_boxes.push(HitBox { target, rect });
        }
    }

    pub fn hit_test(&self, col: u16, row: u16) -> Option<HitTarget> {
        self.hit_boxes
            .iter()
            .rev()
            .find(|hb| hb.rect.contains(col, row))
            .map(|hb| hb.target)
    }

    #[inline]
    fn idx(&self, x: u16, y: u16) -> Option<usize> {
        if x < self.width && y < self.height {
            Some(usize::from(y) * usize::from(self.width) + usize::from(x))
        } else {
            None
        }
    }

    pub fn put_char(&mut self, x: u16, y: u16, ch: char, style: Style) {
        let ch = sanitize_char(ch, self.ascii);
        let Some(i) = self.idx(x, y) else {
            return;
        };
        self.cur[i] = Cell {
            ch,
            style,
            continuation: false,
        };
    }

    /// Write a string clipped cleanly to `max_w` columns starting at `(x, y)`.
    pub fn draw_str(&mut self, x: u16, y: u16, max_w: u16, text: &str, style: Style) -> u16 {
        if y >= self.height || x >= self.width || max_w == 0 {
            return 0;
        }
        let limit = x.saturating_add(max_w).min(self.width);
        let mut col = x;
        for ch in text.chars() {
            if ch == '\n' || ch == '\r' {
                break;
            }
            let w = char_width(ch);
            if w == 0 {
                continue;
            }
            if col.saturating_add(w as u16) > limit {
                break;
            }
            if let Some(idx) = self.idx(col, y) {
                self.cur[idx] = Cell {
                    ch: sanitize_char(ch, self.ascii),
                    style,
                    continuation: false,
                };
                if w == 2 {
                    if let Some(cont) = self.idx(col + 1, y) {
                        self.cur[cont] = Cell {
                            ch: ' ',
                            style,
                            continuation: true,
                        };
                    }
                }
            }
            col = col.saturating_add(w as u16);
        }
        col.saturating_sub(x)
    }

    pub fn draw_str_ellipsis(&mut self, x: u16, y: u16, max_w: u16, text: &str, style: Style) {
        if max_w == 0 {
            return;
        }
        let trunc = truncate_display(text, max_w as usize, self.ascii);
        self.draw_str(x, y, max_w, &trunc, style);
    }

    pub fn fill_rect(&mut self, r: Rect, ch: char, style: Style) {
        let max_y = r.y.saturating_add(r.h).min(self.height);
        let max_x = r.x.saturating_add(r.w).min(self.width);
        for y in r.y..max_y {
            for x in r.x..max_x {
                self.put_char(x, y, ch, style);
            }
        }
    }

    pub fn draw_box(&mut self, r: Rect, title: &str, border: Style, title_style: Style) {
        if r.w < 2 || r.h < 2 {
            return;
        }
        let (tl, tr, bl, br, hz, vt) = if self.ascii {
            ('+', '+', '+', '+', '-', '|')
        } else {
            ('╭', '╮', '╰', '╯', '─', '│')
        };
        let x2 = r.x.saturating_add(r.w - 1);
        let y2 = r.y.saturating_add(r.h - 1);
        self.put_char(r.x, r.y, tl, border);
        self.put_char(x2, r.y, tr, border);
        self.put_char(r.x, y2, bl, border);
        self.put_char(x2, y2, br, border);

        for x in (r.x + 1)..x2 {
            self.put_char(x, r.y, hz, border);
            self.put_char(x, y2, hz, border);
        }
        for y in (r.y + 1)..y2 {
            self.put_char(r.x, y, vt, border);
            self.put_char(x2, y, vt, border);
        }

        if !title.is_empty() && r.w > 4 {
            let max_title = (r.w - 4) as usize;
            let trimmed = truncate_display(title, max_title, self.ascii);
            let mut col = r.x + 2;
            self.put_char(col - 1, r.y, ' ', title_style);
            col = col.saturating_add(self.draw_str(
                col,
                r.y,
                r.w.saturating_sub(4),
                &trimmed,
                title_style,
            ));
            if col < x2 {
                self.put_char(col, r.y, ' ', title_style);
            }
        }
    }

    pub fn draw_hline(&mut self, x: u16, y: u16, w: u16, style: Style) {
        let ch = if self.ascii { '-' } else { '─' };
        for cx in x..x.saturating_add(w).min(self.width) {
            self.put_char(cx, y, ch, style);
        }
    }

    /// Horizontal gauge `[██████░░░░]` or `[######----]`.
    pub fn draw_gauge(&mut self, x: u16, y: u16, w: u16, ratio: f64, fill_style: Style) {
        if w < 3 {
            return;
        }
        let inner = w - 2;
        let clamped = ratio.clamp(0.0, 1.0);
        let filled = ((inner as f64) * clamped).round() as u16;
        let (l, r, full, empty) = if self.ascii {
            ('[', ']', '#', '-')
        } else {
            ('[', ']', '█', '░')
        };
        self.put_char(x, y, l, palette::muted());
        for i in 0..inner {
            if i < filled {
                self.put_char(x + 1 + i, y, full, fill_style);
            } else {
                self.put_char(x + 1 + i, y, empty, palette::muted());
            }
        }
        self.put_char(x + w - 1, y, r, palette::muted());
    }

    /// 60-sample single-row sparkline (`▁▂▃▄▅▆▇█` in Unicode, `_.-:=*#@` in ASCII).
    pub fn draw_sparkline(&mut self, x: u16, y: u16, w: u16, values: &[f64], style: Style) {
        if w == 0 || y >= self.height {
            return;
        }
        const UNI_BARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
        const ASC_BARS: [char; 8] = ['_', '.', '-', ':', '=', '*', '#', '@'];
        let glyphs = if self.ascii { &ASC_BARS } else { &UNI_BARS };

        let slice = if values.len() > w as usize {
            &values[values.len() - w as usize..]
        } else {
            values
        };
        let max_v = slice
            .iter()
            .copied()
            .filter(|v| v.is_finite())
            .fold(0.0_f64, f64::max)
            .max(1e-9);
        let pad = (w as usize).saturating_sub(slice.len());
        for i in 0..pad {
            self.put_char(x + i as u16, y, glyphs[0], palette::muted());
        }
        for (i, &val) in slice.iter().enumerate() {
            let norm = if val.is_finite() {
                (val / max_v).clamp(0.0, 1.0)
            } else {
                0.0
            };
            let bucket = ((norm * 7.0).round() as usize).min(7);
            self.put_char(x + (pad + i) as u16, y, glyphs[bucket], style);
        }
    }

    /// Quest Spotlight animated directional conduit between `(x1..=x2)` on row `y`.
    /// Speed & pulse cadence scale smoothly with `rate_qps`, and color follows `grade`.
    pub fn draw_conduit(&mut self, spec: ConduitSpec<'_>) {
        let ConduitSpec {
            x1,
            y,
            x2,
            label,
            rate_qps,
            grade,
            phase_tick,
        } = spec;
        if x2 <= x1 + 2 || y >= self.height {
            return;
        }
        let style = grade.style();
        let arrow = if self.ascii { '>' } else { '▶' };

        let (base_ch, pulse_ch, divisor) = if rate_qps <= 0.5 || grade == HealthGrade::IdleOrHold {
            (
                if self.ascii { '.' } else { '·' },
                if self.ascii { 'o' } else { '•' },
                8u64,
            )
        } else if rate_qps < 100.0 {
            (
                if self.ascii { '-' } else { '─' },
                if self.ascii { '>' } else { '›' },
                3u64,
            )
        } else if rate_qps < 2_000.0 {
            (
                if self.ascii { '=' } else { '═' },
                if self.ascii { '>' } else { '▸' },
                2u64,
            )
        } else {
            (
                if self.ascii { '=' } else { '═' },
                if self.ascii { '#' } else { '▶' },
                1u64,
            )
        };

        let offset = (phase_tick / divisor) as usize;
        let span = usize::from(x2 - x1);
        for step in 0..span {
            let pos = x1 + step as u16;
            let is_pulse = rate_qps > 0.5 && ((step + 1_000_000 - (offset % 4)) % 4 == 0);
            let ch = if is_pulse { pulse_ch } else { base_ch };
            self.put_char(pos, y, ch, style);
        }
        self.put_char(x2, y, arrow, style);

        if !label.is_empty() && y > 0 {
            let avail = x2.saturating_sub(x1).saturating_add(1);
            self.draw_str_ellipsis(x1, y - 1, avail, label, style);
        }
    }

    /// Emit minimal ANSI cursor+SGR diff relative to previous frame.
    pub fn render_diff(&mut self, force_full: bool) -> Vec<u8> {
        let mut out = Vec::with_capacity(8192);
        let mut cur_style: Option<Style> = None;
        let mut last_cursor: Option<(u16, u16)> = None;

        // Wrap non-empty updates in DEC Synchronized Output (?2026h / ?2026l) so compatible terminals paint atomically.
        out.extend_from_slice(b"\x1b[?2026h");
        let base_len = out.len();
        if force_full {
            out.extend_from_slice(b"\x1b[0m\x1b[H\x1b[2J");
        }

        for y in 0..self.height {
            for x in 0..self.width {
                let idx = usize::from(y) * usize::from(self.width) + usize::from(x);
                let cell = self.cur[idx];
                if !force_full && cell == self.prev[idx] {
                    continue;
                }
                if cell.continuation {
                    continue;
                }
                if last_cursor != Some((x, y)) {
                    let _ = write!(out, "\x1b[{};{}H", y + 1, x + 1);
                }
                if self.color_enabled && cur_style != Some(cell.style) {
                    write_sgr(&mut out, cell.style);
                    cur_style = Some(cell.style);
                }
                let mut enc = [0u8; 4];
                out.extend_from_slice(cell.ch.encode_utf8(&mut enc).as_bytes());
                let adv = char_width(cell.ch).max(1) as u16;
                last_cursor = Some((x.saturating_add(adv), y));
            }
        }
        if cur_style.is_some() {
            out.extend_from_slice(b"\x1b[0m");
        }
        self.prev.copy_from_slice(&self.cur);
        if out.len() == base_len {
            out.clear();
        } else {
            out.extend_from_slice(b"\x1b[?2026l");
        }
        out
    }

    /// Render the entire buffer as a printable snapshot for `--once` & tests.
    pub fn render_plain_text(&self, with_ansi: bool) -> String {
        let mut out = String::with_capacity(usize::from(self.width + 1) * usize::from(self.height));
        for y in 0..self.height {
            let row_start = usize::from(y) * usize::from(self.width);
            let row_end = row_start + usize::from(self.width);
            let mut last_non_space = 0usize;
            for (i, c) in self.cur[row_start..row_end].iter().enumerate() {
                if !c.continuation && (c.ch != ' ' || (with_ansi && c.style.bg != Color::Reset)) {
                    last_non_space = i + 1;
                }
            }
            let mut active: Option<Style> = None;
            for i in 0..last_non_space {
                let cell = self.cur[row_start + i];
                if cell.continuation {
                    continue;
                }
                if with_ansi && active != Some(cell.style) {
                    let mut buf = Vec::new();
                    write_sgr(&mut buf, cell.style);
                    if let Ok(s) = std::str::from_utf8(&buf) {
                        out.push_str(s);
                    }
                    active = Some(cell.style);
                }
                out.push(cell.ch);
            }
            if with_ansi && active.is_some() {
                out.push_str("\x1b[0m");
            }
            if y + 1 < self.height {
                out.push('\n');
            }
        }
        out
    }
}

fn sanitize_char(c: char, ascii: bool) -> char {
    if !ascii {
        return c;
    }
    if c.is_ascii() {
        return c;
    }
    match c {
        '─' | '═' | '━' => '-',
        '│' | '║' | '┃' => '|',
        '╭' | '╮' | '╰' | '╯' | '┌' | '┐' | '└' | '┘' | '├' | '┤' | '┬' | '┴' | '┼' | '╔' | '╗'
        | '╚' | '╝' | '╠' | '╣' => '+',
        '▶' | '▸' | '›' | '→' => '>',
        '▼' => 'v',
        '▲' => '^',
        '◀' | '←' => '<',
        '●' | '•' | '·' | '▪' | '▫' => '*',
        '★' => '*',
        '◆' => '#',
        '◈' => '@',
        'ℹ' => 'i',
        '✓' | '✔' => '+',
        '✗' => 'x',
        '…' => '.',
        '█' | '▓' | '▒' => '#',
        '░' => '.',
        '⏸' => '|',
        '✖' => 'X',
        '⚡' => '!',
        _ => '?',
    }
}

pub fn truncate_display(text: &str, max_cols: usize, ascii: bool) -> String {
    if max_cols == 0 {
        return String::new();
    }
    let mut cols = 0usize;
    let mut out = String::new();
    let chars: Vec<char> = text.chars().collect();
    for (idx, &ch) in chars.iter().enumerate() {
        let w = char_width(ch);
        if cols + w > max_cols {
            if max_cols >= 1 && !out.is_empty() && idx < chars.len() {
                // Trim back until we fit the ellipsis character.
                let ell = if ascii { '.' } else { '…' };
                while cols + 1 > max_cols {
                    if let Some(popped) = out.pop() {
                        cols = cols.saturating_sub(char_width(popped));
                    } else {
                        break;
                    }
                }
                out.push(ell);
            }
            break;
        }
        out.push(sanitize_char(ch, ascii));
        cols += w;
    }
    out
}

fn write_sgr(out: &mut Vec<u8>, style: Style) {
    out.extend_from_slice(b"\x1b[0");
    if style.bold {
        out.extend_from_slice(b";1");
    }
    if style.dim {
        out.extend_from_slice(b";2");
    }
    if style.underline {
        out.extend_from_slice(b";4");
    }
    if let Color::Rgb(r, g, b) = style.fg {
        let _ = write!(out, ";38;2;{r};{g};{b}");
    }
    if let Color::Rgb(r, g, b) = style.bg {
        let _ = write!(out, ";48;2;{r};{g};{b}");
    }
    out.push(b'm');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canvas_handles_tiny_bounds_and_ascii_sanitization() {
        let mut c = CellCanvas::new(10, 4, true, false);
        c.clear(Style::default());
        c.draw_box(
            Rect::new(0, 0, 10, 4),
            "TEST",
            Style::default(),
            Style::default(),
        );
        assert!(c.render_plain_text(false).contains("+ TEST"));
        c.draw_conduit(ConduitSpec {
            x1: 1,
            y: 1,
            x2: 8,
            label: "RO ok",
            rate_qps: 500.0,
            grade: HealthGrade::Nominal,
            phase_tick: 3,
        });
        c.draw_sparkline(1, 2, 8, &[1.0, 5.0, 10.0, 2.0], Style::default());
        let plain = c.render_plain_text(false);
        assert!(plain.contains("RO ok"), "plain box:\n{plain}");
        assert!(plain.contains("=>"), "plain box:\n{plain}");
        assert!(plain.is_ascii());

        // Tiny bounds clipping never panics
        let mut tiny = CellCanvas::new(2, 1, false, true);
        tiny.clear(Style::default());
        tiny.draw_box(
            Rect::new(0, 0, 50, 50),
            "HUGE TITLE",
            Style::default(),
            Style::default(),
        );
        tiny.draw_conduit(ConduitSpec {
            x1: 0,
            y: 0,
            x2: 40,
            label: "X",
            rate_qps: 9999.0,
            grade: HealthGrade::Critical,
            phase_tick: 1,
        });
        let _diff = tiny.render_diff(false);

        assert_eq!(char_width('⚡'), 2);
        assert_eq!(char_width('▪'), 1);
        let mut sync_canvas = CellCanvas::new(8, 3, false, true);
        sync_canvas.clear(Style::default());
        sync_canvas.draw_str(0, 0, 8, "OK", palette::ok());
        let diff_bytes = sync_canvas.render_diff(true);
        let diff_str = String::from_utf8(diff_bytes).unwrap();
        assert!(diff_str.starts_with("\x1b[?2026h\x1b[0m\x1b[H\x1b[2J"));
        assert!(diff_str.ends_with("\x1b[?2026l"));
    }

    #[test]
    fn cli_tab_name_parser_covers_all_aliases() {
        assert_eq!(ViewTab::from_cli_name("topology"), Some(ViewTab::Topology));
        assert_eq!(
            ViewTab::from_cli_name("shards"),
            Some(ViewTab::ClusterShards)
        );
        assert_eq!(
            ViewTab::from_cli_name("sessions"),
            Some(ViewTab::SessionsLocks)
        );
        assert_eq!(ViewTab::from_cli_name("slow"), Some(ViewTab::SlowSql));
        assert_eq!(ViewTab::from_cli_name("cache"), Some(ViewTab::CacheHeatmap));
        assert_eq!(ViewTab::from_cli_name("pools"), Some(ViewTab::PoolsAndHa));
        assert_eq!(ViewTab::from_cli_name("2"), Some(ViewTab::ClusterShards));
        assert_eq!(ViewTab::from_cli_name("unknown"), None);
    }
}
