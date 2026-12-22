//! Zero-dependency POSIX raw-mode terminal & SGR-1006 mouse input driver.

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};

/// High-level terminal input event decoded from raw stdin / SIGWINCH.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InputEvent {
    Key(KeyCode),
    MouseClick {
        col: u16,
        row: u16,
        button: MouseButton,
    },
    MouseScroll {
        col: u16,
        row: u16,
        up: bool,
    },
    Resize(u16, u16),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MouseButton {
    Left,
    Middle,
    Right,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyCode {
    Char(char),
    CtrlC,
    CtrlS,
    Enter,
    Esc,
    Tab,
    BackTab,
    Backspace,
    Up,
    Down,
    Left,
    Right,
    PageUp,
    PageDown,
    Home,
    End,
    F(u8),
}

static ALT_SCREEN_ACTIVE: AtomicBool = AtomicBool::new(false);

const EXIT_SEQ: &[u8] = b"\x1b[?1006l\x1b[?1000l\x1b[?7h\x1b[?25h\x1b[?1049l\x1b[0m";
const ENTER_SEQ: &[u8] = b"\x1b[?1049h\x1b[?7l\x1b[?25l\x1b[?1000h\x1b[?1006h\x1b[2J";

#[cfg(unix)]
mod unix_impl {
    use super::*;
    use rustix::event::{poll, PollFd, PollFlags, Timespec};
    use rustix::io::{read as fd_read, Errno};
    use rustix::stdio::{stderr, stdin, stdout};
    use rustix::termios::{
        tcgetattr, tcgetwinsize, tcsetattr, OptionalActions, SpecialCodeIndex, Termios,
    };
    use std::sync::{Mutex, OnceLock};

    static SAVED_TERMIOS: OnceLock<Mutex<Option<Termios>>> = OnceLock::new();
    static PANIC_HOOK_INSTALLED: OnceLock<()> = OnceLock::new();

    fn saved_slot() -> &'static Mutex<Option<Termios>> {
        SAVED_TERMIOS.get_or_init(|| Mutex::new(None))
    }

    pub(super) fn restore_terminal_sync() {
        if ALT_SCREEN_ACTIVE.swap(false, Ordering::SeqCst) {
            let mut out = std::io::stdout();
            let _ = out.write_all(EXIT_SEQ);
            let _ = out.flush();
        }
        if let Ok(mut slot) = saved_slot().lock() {
            if let Some(orig) = slot.take() {
                let _ = tcsetattr(stdin(), OptionalActions::Flush, &orig);
            }
        }
    }

    fn install_panic_restore() {
        PANIC_HOOK_INSTALLED.get_or_init(|| {
            let prev = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                restore_terminal_sync();
                prev(info);
            }));
        });
    }

    pub struct RawTerminal {
        _private: (),
    }

    impl RawTerminal {
        /// Enter alternate screen, hide cursor, enable raw mode + SGR mouse tracking.
        pub fn enter() -> std::io::Result<Self> {
            install_panic_restore();
            let in_fd = stdin();
            let orig = tcgetattr(in_fd).map_err(std::io::Error::from)?;
            if let Ok(mut slot) = saved_slot().lock() {
                *slot = Some(orig.clone());
            }

            let mut raw = orig;
            raw.make_raw();
            raw.special_codes[SpecialCodeIndex::VMIN] = 0;
            raw.special_codes[SpecialCodeIndex::VTIME] = 0;

            if let Err(err) = tcsetattr(in_fd, OptionalActions::Flush, &raw) {
                if let Ok(mut slot) = saved_slot().lock() {
                    *slot = None;
                }
                return Err(std::io::Error::from(err));
            }

            let mut out = std::io::stdout();
            out.write_all(ENTER_SEQ)?;
            out.flush()?;
            ALT_SCREEN_ACTIVE.store(true, Ordering::SeqCst);
            Ok(Self { _private: () })
        }
    }

    impl Drop for RawTerminal {
        fn drop(&mut self) {
            restore_terminal_sync();
        }
    }

    /// Query current terminal `(cols, rows)` via `TIOCGWINSZ`.
    pub fn query_terminal_size() -> Option<(u16, u16)> {
        for fd in [stdout(), stdin(), stderr()] {
            if let Ok(ws) = tcgetwinsize(fd) {
                if ws.ws_col > 0 && ws.ws_row > 0 {
                    return Some((ws.ws_col, ws.ws_row));
                }
            }
        }
        None
    }

    /// Spawn a lightweight stdin reader thread decoding ANSI/SGR mouse sequences.
    pub fn spawn_input_reader(
        tx: tokio::sync::mpsc::UnboundedSender<InputEvent>,
        stop: std::sync::Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let mut pending: Vec<u8> = Vec::with_capacity(64);
            let mut esc_deadline: Option<std::time::Instant> = None;
            let mut buf = [0u8; 256];
            let in_fd = stdin();

            while !stop.load(Ordering::Relaxed) {
                let mut fds = [PollFd::new(&in_fd, PollFlags::IN)];
                let timeout_ms: u64 = if esc_deadline.is_some() { 20 } else { 80 };
                let timeout = Timespec::try_from(std::time::Duration::from_millis(timeout_ms)).ok();
                match poll(&mut fds, timeout.as_ref()) {
                    Ok(rc) if rc > 0 && fds[0].revents().contains(PollFlags::IN) => {
                        match fd_read(in_fd, &mut buf[..]) {
                            Ok(0) => break,
                            Ok(n) => {
                                pending.extend_from_slice(&buf[..n]);
                                esc_deadline = None;
                            }
                            Err(Errno::INTR) => continue,
                            Err(_) => break,
                        }
                    }
                    Ok(_) => {}
                    Err(Errno::INTR) => continue,
                    Err(_) => break,
                }

                // Consume complete sequences; pause briefly if a bare 0x1b is buffered.
                loop {
                    let (ev, consumed, need_more) = parse_next_event(&pending);
                    if let Some(event) = ev {
                        pending.drain(..consumed);
                        esc_deadline = None;
                        if tx.send(event).is_err() {
                            return;
                        }
                        if pending.is_empty() {
                            break;
                        }
                    } else if need_more {
                        let deadline = esc_deadline.get_or_insert_with(|| {
                            std::time::Instant::now() + std::time::Duration::from_millis(35)
                        });
                        if std::time::Instant::now() >= *deadline {
                            // Bare Escape key or incomplete trailing bytes.
                            pending.remove(0);
                            esc_deadline = None;
                            if tx.send(InputEvent::Key(KeyCode::Esc)).is_err() {
                                return;
                            }
                            if pending.is_empty() {
                                break;
                            }
                        } else {
                            break;
                        }
                    } else if consumed > 0 {
                        pending.drain(..consumed);
                        if pending.is_empty() {
                            break;
                        }
                    } else {
                        break;
                    }
                }
            }
        })
    }
}

#[cfg(not(unix))]
mod unix_impl {
    use super::*;

    pub struct RawTerminal;

    impl RawTerminal {
        pub fn enter() -> std::io::Result<Self> {
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "interactive raw terminal requires Unix POSIX termios",
            ))
        }
    }

    pub fn query_terminal_size() -> Option<(u16, u16)> {
        None
    }

    pub fn spawn_input_reader(
        _tx: tokio::sync::mpsc::UnboundedSender<InputEvent>,
        _stop: std::sync::Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(|| {})
    }
}

pub use unix_impl::{query_terminal_size, spawn_input_reader, RawTerminal};

/// Parse one input event from `buf`. Returns `(Some(event), bytes_consumed, false)`
/// on match, `(None, 0, true)` when an escape prefix needs more bytes, or
/// `(None, bytes_consumed, false)` when an unknown byte should be discarded.
pub fn parse_next_event(buf: &[u8]) -> (Option<InputEvent>, usize, bool) {
    let Some(&b0) = buf.first() else {
        return (None, 0, false);
    };

    if b0 != 0x1b {
        return match b0 {
            0x03 => (Some(InputEvent::Key(KeyCode::CtrlC)), 1, false),
            0x13 => (Some(InputEvent::Key(KeyCode::CtrlS)), 1, false),
            b'\r' | b'\n' => (Some(InputEvent::Key(KeyCode::Enter)), 1, false),
            b'\t' => (Some(InputEvent::Key(KeyCode::Tab)), 1, false),
            0x7f | 0x08 => (Some(InputEvent::Key(KeyCode::Backspace)), 1, false),
            0x20..=0x7e => (Some(InputEvent::Key(KeyCode::Char(b0 as char))), 1, false),
            _ if b0 >= 0x80 => {
                let s = String::from_utf8_lossy(buf);
                if let Some(ch) = s.chars().next() {
                    (
                        Some(InputEvent::Key(KeyCode::Char(ch))),
                        ch.len_utf8(),
                        false,
                    )
                } else {
                    (None, 1, false)
                }
            }
            _ => (None, 1, false),
        };
    }

    if buf.len() == 1 {
        return (None, 0, true);
    }

    match buf[1] {
        b'O' => {
            if buf.len() < 3 {
                return (None, 0, true);
            }
            let key = match buf[2] {
                b'P' => KeyCode::F(1),
                b'Q' => KeyCode::F(2),
                b'R' => KeyCode::F(3),
                b'S' => KeyCode::F(4),
                b'A' => KeyCode::Up,
                b'B' => KeyCode::Down,
                b'C' => KeyCode::Right,
                b'D' => KeyCode::Left,
                b'H' => KeyCode::Home,
                b'F' => KeyCode::End,
                _ => return (None, 3, false),
            };
            (Some(InputEvent::Key(key)), 3, false)
        }
        b'[' => {
            if buf.len() < 3 {
                return (None, 0, true);
            }
            // SGR 1006 mouse event: \x1b[<b;x;yM or \x1b[<b;x;ym
            if buf[2] == b'<' {
                let max_scan = buf.len().min(32);
                if let Some(end_rel) = buf[3..max_scan]
                    .iter()
                    .position(|&b| b == b'M' || b == b'm')
                {
                    let term_ch = buf[3 + end_rel];
                    let payload = std::str::from_utf8(&buf[3..3 + end_rel]).unwrap_or("");
                    let consumed = 4 + end_rel;
                    let mut parts = payload.split(';');
                    if let (Some(btn), Some(cx), Some(cy)) = (
                        parts.next().and_then(|s| s.parse::<u16>().ok()),
                        parts.next().and_then(|s| s.parse::<u16>().ok()),
                        parts.next().and_then(|s| s.parse::<u16>().ok()),
                    ) {
                        let col = cx.saturating_sub(1);
                        let row = cy.saturating_sub(1);
                        if btn & 64 != 0 {
                            return (
                                Some(InputEvent::MouseScroll {
                                    col,
                                    row,
                                    up: (btn & 1) == 0,
                                }),
                                consumed,
                                false,
                            );
                        }
                        if term_ch == b'M' && (btn & 32) == 0 {
                            let button = match btn & 3 {
                                0 => MouseButton::Left,
                                1 => MouseButton::Middle,
                                _ => MouseButton::Right,
                            };
                            return (
                                Some(InputEvent::MouseClick { col, row, button }),
                                consumed,
                                false,
                            );
                        }
                    }
                    return (None, consumed, false);
                }
                if buf.len() >= 32 {
                    return (None, 2, false);
                }
                return (None, 0, true);
            }

            // Standard CSI: read until final byte 0x40..=0x7E
            let max_scan = buf.len().min(16);
            if let Some(rel) = buf[2..max_scan]
                .iter()
                .position(|&b| (0x40..=0x7e).contains(&b))
            {
                let final_byte = buf[2 + rel];
                let param = std::str::from_utf8(&buf[2..2 + rel]).unwrap_or("");
                let consumed = 3 + rel;
                let key = match final_byte {
                    b'A' => Some(KeyCode::Up),
                    b'B' => Some(KeyCode::Down),
                    b'C' => Some(KeyCode::Right),
                    b'D' => Some(KeyCode::Left),
                    b'Z' => Some(KeyCode::BackTab),
                    b'H' => Some(KeyCode::Home),
                    b'F' => Some(KeyCode::End),
                    b'P' => Some(KeyCode::F(1)),
                    b'Q' => Some(KeyCode::F(2)),
                    b'R' => Some(KeyCode::F(3)),
                    b'S' => Some(KeyCode::F(4)),
                    b'~' => {
                        let code = param.split(';').next().unwrap_or("");
                        match code {
                            "1" | "7" => Some(KeyCode::Home),
                            "4" | "8" => Some(KeyCode::End),
                            "5" => Some(KeyCode::PageUp),
                            "6" => Some(KeyCode::PageDown),
                            "11" => Some(KeyCode::F(1)),
                            "12" => Some(KeyCode::F(2)),
                            "13" => Some(KeyCode::F(3)),
                            "14" => Some(KeyCode::F(4)),
                            "15" => Some(KeyCode::F(5)),
                            "17" => Some(KeyCode::F(6)),
                            "18" => Some(KeyCode::F(7)),
                            "19" => Some(KeyCode::F(8)),
                            "20" => Some(KeyCode::F(9)),
                            "21" => Some(KeyCode::F(10)),
                            "23" => Some(KeyCode::F(11)),
                            "24" => Some(KeyCode::F(12)),
                            _ => None,
                        }
                    }
                    _ => None,
                };
                return (key.map(InputEvent::Key), consumed, false);
            }
            if buf.len() >= 16 {
                return (None, 2, false);
            }
            (None, 0, true)
        }
        other if (0x20..=0x7e).contains(&other) => (Some(InputEvent::Key(KeyCode::Esc)), 1, false),
        _ => (Some(InputEvent::Key(KeyCode::Esc)), 1, false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ctrl_s_enter_function_keys_and_sgr_mouse() {
        assert_eq!(
            parse_next_event(&[0x13]),
            (Some(InputEvent::Key(KeyCode::CtrlS)), 1, false)
        );
        assert_eq!(
            parse_next_event(b"\r"),
            (Some(InputEvent::Key(KeyCode::Enter)), 1, false)
        );
        assert_eq!(
            parse_next_event(b"\x1bOP"),
            (Some(InputEvent::Key(KeyCode::F(1))), 3, false)
        );
        assert_eq!(
            parse_next_event(b"\x1b[17~"),
            (Some(InputEvent::Key(KeyCode::F(6))), 5, false)
        );
        assert_eq!(
            parse_next_event(b"\x1b[Z"),
            (Some(InputEvent::Key(KeyCode::BackTab)), 3, false)
        );
        assert_eq!(
            parse_next_event(b"\x1b[<0;15;4M"),
            (
                Some(InputEvent::MouseClick {
                    col: 14,
                    row: 3,
                    button: MouseButton::Left
                }),
                10,
                false
            )
        );
        assert_eq!(
            parse_next_event(b"\x1b[<64;10;8M"),
            (
                Some(InputEvent::MouseScroll {
                    col: 9,
                    row: 7,
                    up: true
                }),
                11,
                false
            )
        );
    }
}
