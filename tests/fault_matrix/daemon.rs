//! The proxy under test: the real program, as a child process.

use std::collections::VecDeque;
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::watch;
use tokio::time::timeout;

use crate::common_tmp;
use crate::model::Kind;

/// The proxy prints its port within this time, also on a busy host.
const START_LIMIT: Duration = Duration::from_secs(30);
/// Longest wait for the log line that confirms a signal.
const SIGNAL_LIMIT: Duration = Duration::from_secs(5);
/// Time the proxy may drain. It is far above the time the test waits for the
/// exit, because the proxy also exits with 0 when this limit ends the drain,
/// and a drain that hangs must not pass for a finished one.
const DRAIN_LIMIT_SECS: &str = "60";
/// Log lines kept for a failure report.
const LOG_LINES: usize = 400;

/// The settings a run uses beside the common ones.
pub struct Profile {
    tr_mode: &'static str,
    pool_mode: &'static str,
    /// `[limits] tr_buffer_small_reads_bytes`: 0 is its default, off.
    held_read_bytes: u32,
}

/// Every replay mode, and both pool modes that keep transactions whole.
pub const PROFILES: [Profile; 4] = [
    Profile {
        tr_mode: "transaction",
        pool_mode: "session",
        held_read_bytes: 0,
    },
    Profile {
        tr_mode: "transaction",
        pool_mode: "transaction",
        held_read_bytes: 65_536,
    },
    Profile {
        tr_mode: "session",
        pool_mode: "session",
        held_read_bytes: 0,
    },
    Profile {
        tr_mode: "select",
        pool_mode: "transaction",
        held_read_bytes: 0,
    },
];

/// Whether the profile promises to replay a transaction that has written.
pub fn replays_writes(profile: usize) -> bool {
    PROFILES[profile].tr_mode == "transaction"
}

/// The profiles this build can run. Transaction pooling is a feature.
pub fn available_profiles() -> Vec<usize> {
    (0..PROFILES.len())
        .filter(|&at| PROFILES[at].pool_mode == "session" || cfg!(feature = "pool-modes"))
        .collect()
}

/// Two static nodes, tried in this order. The proxy has no topology provider
/// here, so it finds the primary by which node answers and by what a node
/// says about itself at the login.
///
/// The time limits are short, because a stalled server costs a run one of
/// them, but still long for a server in the same process: 2 s for an answer
/// and 4 s for a whole recovery, in which the 1 s health sweep runs at least
/// twice.
fn config(profile: &Profile, nodes: [u16; 2], listen: u16) -> String {
    let Profile {
        tr_mode,
        pool_mode,
        held_read_bytes,
    } = profile;
    let mut text = format!(
        r#"strict_config = true
listen_address = "127.0.0.1:{listen}"
admin_address = "127.0.0.1:0"
tr_enabled = true
tr_mode = "{tr_mode}"
write_timeout_secs = 4

[pool_mode]
mode = "{pool_mode}"

[load_balancer]
read_write_split = false

[health]
check_interval_secs = 1
check_timeout_secs = 1
failure_threshold = 1
success_threshold = 1

[limits]
backend_read_timeout_secs = 2
backend_write_timeout_secs = 2
reprepare_timeout_secs = 2
tr_buffer_small_reads_bytes = {held_read_bytes}
"#
    );
    for port in nodes {
        text.push_str(&format!(
            "\n[[nodes]]\nhost = \"127.0.0.1\"\nport = {port}\nrole = \"primary\"\n"
        ));
    }
    text
}

/// What the proxy logged last, and a way to wait for a line.
struct Log {
    lines: Mutex<VecDeque<String>>,
    /// Counts the lines.
    written: watch::Sender<usize>,
}

impl Log {
    fn lock(&self) -> MutexGuard<'_, VecDeque<String>> {
        self.lines.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, line: String) {
        let mut lines = self.lock();
        if lines.len() == LOG_LINES {
            lines.pop_front();
        }
        lines.push_back(line);
        drop(lines);
        self.written.send_modify(|count| *count += 1);
    }

    fn find_map<T>(&self, mut f: impl FnMut(&str) -> Option<T>) -> Option<(String, T)> {
        let lines = self.lock();
        lines
            .iter()
            .find_map(|line| f(line).map(|val| (line.clone(), val)))
    }

    /// The first line that contains `text`, now or within `limit`.
    async fn wait(&self, text: &str, limit: Duration) -> Option<String> {
        self.wait_map(|line| line.contains(text).then_some(()), limit)
            .await
            .map(|(line, ())| line)
    }

    /// The first line for which `f` returns `Some`, now or within `limit`.
    async fn wait_map<T>(
        &self,
        mut f: impl FnMut(&str) -> Option<T>,
        limit: Duration,
    ) -> Option<(String, T)> {
        let mut written = self.written.subscribe();
        let line = async {
            loop {
                if let Some(hit) = self.find_map(&mut f) {
                    return Some(hit);
                }
                if written.changed().await.is_err() {
                    return None;
                }
            }
        };
        timeout(limit, line).await.ok().flatten()
    }
}

fn listening_port(line: &str) -> Option<u16> {
    let address = if let Some((_, rest)) = line.split_once("Proxy listening on ") {
        rest.split_whitespace().next()?
    } else if line.contains("Proxy listening with SO_REUSEPORT (mode=thread_per_core)") {
        let (_, rest) = line.split_once("address=")?;
        rest.split_whitespace().next()?
    } else {
        return None;
    };
    address.rsplit_once(':')?.1.parse().ok()
}

/// Copies one output of the proxy into the log until it is closed.
async fn follow(output: impl AsyncRead + Unpin, log: Arc<Log>) {
    let mut lines = BufReader::new(output).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        log.push(line);
    }
}

/// Sends signals to a running proxy.
#[derive(Clone)]
pub struct Signaller {
    pid: u32,
    log: Arc<Log>,
}

impl Signaller {
    /// Returns once the proxy has logged that it got the signal.
    pub async fn send(&self, kind: Kind) -> Result<(), String> {
        let (signal, line) = match kind {
            Kind::Term => ("-TERM", "SIGTERM: shutting down"),
            Kind::Usr2 => ("-USR2", "SIGUSR2: graceful binary-handoff"),
            other => return Err(format!("{} is not a signal", other.name())),
        };
        let pid = self.pid.to_string();
        let status = Command::new("kill").args([signal, &pid]).status().await;
        let status = status.map_err(|e| format!("cannot run kill: {e}"))?;
        if !status.success() {
            return Err(format!("kill {signal} ended with {status}"));
        }
        match self.log.wait(line, SIGNAL_LIMIT).await {
            Some(_) => Ok(()),
            None => Err(format!("the proxy did not log {line:?}")),
        }
    }
}

/// A running proxy. It is killed when this is dropped.
pub struct Daemon {
    process: Child,
    pid: u32,
    port: u16,
    log: Arc<Log>,
    _config: tempfile::TempDir,
}

impl Daemon {
    /// Starts the proxy in front of `nodes` and waits until it listens: on
    /// `listen` beside the proxy that already does, or else on a free port.
    pub async fn start(
        nodes: [u16; 2],
        profile: usize,
        listen: Option<u16>,
    ) -> Result<Daemon, String> {
        let directory = common_tmp::tempdir();
        let path = directory.path().join("proxy.toml");
        let text = config(&PROFILES[profile], nodes, listen.unwrap_or(0));
        std::fs::write(&path, text).map_err(|e| format!("cannot write the config: {e}"))?;

        let program = std::env::var("FAULT_MATRIX_PROXY")
            .unwrap_or_else(|_| env!("CARGO_BIN_EXE_heliosdb-proxy").to_string());
        let mut process = Command::new(&program)
            .arg("--config")
            .arg(&path)
            // Many proxies run side by side, each for one client.
            .env("TOKIO_WORKER_THREADS", "2")
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .env("HELIOS_DRAIN_TIMEOUT_SECS", DRAIN_LIMIT_SECS)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("cannot start {program}: {e}"))?;
        let log = Arc::new(Log {
            lines: Mutex::new(VecDeque::new()),
            written: watch::Sender::new(0),
        });
        if let Some(output) = process.stdout.take() {
            tokio::spawn(follow(output, Arc::clone(&log)));
        }
        if let Some(output) = process.stderr.take() {
            tokio::spawn(follow(output, Arc::clone(&log)));
        }
        let pid = process.id().ok_or("the proxy ended at once")?;
        let Some((_, port)) = log.wait_map(listening_port, START_LIMIT).await else {
            let lines = log.lock().make_contiguous().join("\n");
            return Err(format!("the proxy did not start:\n{lines}"));
        };
        Ok(Daemon {
            process,
            pid,
            port,
            log,
            _config: directory,
        })
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn signaller(&self) -> Signaller {
        Signaller {
            pid: self.pid,
            log: Arc::clone(&self.log),
        }
    }

    /// Waits for the end of a proxy that was told to stop, which must be a
    /// clean one.
    pub async fn wait_exit(&mut self, limit: Duration) -> Result<(), String> {
        match timeout(limit, self.process.wait()).await {
            Ok(Ok(status)) if status.success() => Ok(()),
            Ok(Ok(status)) => Err(format!("the proxy ended with {status}")),
            Ok(Err(e)) => Err(format!("cannot wait for the proxy: {e}")),
            Err(_) => Err(format!("the proxy still runs after {limit:?}")),
        }
    }

    /// Ends the proxy without notice. One that has ended already is fine.
    pub async fn kill(&mut self) {
        let _ = self.process.kill().await;
    }

    /// The last `count` log lines.
    pub fn log_tail(&self, count: usize) -> Vec<String> {
        let lines = self.log.lock();
        lines
            .iter()
            .skip(lines.len().saturating_sub(count))
            .cloned()
            .collect()
    }
}
