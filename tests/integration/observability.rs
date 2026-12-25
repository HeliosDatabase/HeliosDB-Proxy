//! `[observability]` in the real daemon, where the log level, the exit and the
//! stop signals come together.

use super::common_tmp;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

/// More than a test needs, also on a slow host.
const PATIENCE: Duration = Duration::from_secs(120);

/// A running daemon, killed when it is dropped.
struct Daemon {
    process: Child,
    postgres_port: u16,
    http_port: u16,
    _config: tempfile::TempDir,
}

impl Daemon {
    /// Logs errors only, and exports to `collector` only when it stops: its
    /// export interval and its timeout are an hour.
    fn start(collector: &TcpListener) -> Self {
        let free = [(); 2].map(|()| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let [postgres_port, http_port] = free.map(|l| l.local_addr().unwrap().port());
        let collector = collector.local_addr().unwrap();
        let dir = common_tmp::tempdir();
        let config = dir.path().join("proxy.toml");
        let text = format!(
            r#"
listen_address = "127.0.0.1:{postgres_port}"
admin_address = "127.0.0.1:0"

[[nodes]]
host = "127.0.0.1"
port = 1
role = "primary"

[http_gateway]
enabled = true
listen_address = "127.0.0.1:{http_port}"

[observability]
enabled = true
otlp_endpoint = "http://{collector}/v1/traces"
export_interval_ms = 3600000
export_timeout_ms = 3600000
"#
        );
        std::fs::write(&config, text).unwrap();
        let process = Command::new(env!("CARGO_BIN_EXE_heliosdb-proxy"))
            .arg("--config")
            .arg(&config)
            .args(["--log-level", "error"])
            .env_remove("RUST_LOG")
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        Self {
            process,
            postgres_port,
            http_port,
            _config: dir,
        }
    }

    /// The answer to a `/sql` request that needs no backend: it has no query.
    async fn answer(&self) -> String {
        // The daemon accepts PostgreSQL clients last, when it already listens
        // for stop signals: an answered SSLRequest shows that it got there.
        let mut socket = connect(self.postgres_port).await;
        let ssl_request = [0, 0, 0, 8, 4, 210, 22, 47];
        socket.write_all(&ssl_request).await.unwrap();
        socket.read_u8().await.unwrap();

        let mut socket = connect(self.http_port).await;
        let request = b"POST /sql HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}";
        socket.write_all(request).await.unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).await.unwrap();
        answer
    }

    fn terminate(&self) {
        let pid = self.process.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status();
        assert!(sent.unwrap().success());
    }

    /// Its exit status, if it ends within a moment.
    async fn ended(&mut self) -> Option<ExitStatus> {
        sleep(Duration::from_millis(50)).await;
        self.process.try_wait().unwrap()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Connect to a port of the daemon as soon as it listens there.
async fn connect(port: u16) -> TcpStream {
    loop {
        match TcpStream::connect(("127.0.0.1", port)).await {
            Ok(socket) => return socket,
            Err(_) => sleep(Duration::from_millis(50)).await,
        }
    }
}

/// The log level has no say in which spans are exported, the queue is emptied
/// at the end, and the response names the span that arrives.
#[tokio::test]
async fn a_quiet_daemon_exports_its_last_spans_when_it_stops() {
    let collector = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut daemon = Daemon::start(&collector);
    let test = async {
        let answer = daemon.answer().await;
        let named = answer.split("traceparent: 00-").nth(1).expect(&answer);
        let (trace_id, span_id) = (&named[..32], &named[33..49]);

        daemon.terminate();
        let (mut socket, _) = collector.accept().await.unwrap();
        let mut batch = Vec::new();
        // How an OTLP batch ends.
        while !batch.ends_with(b"]}]}]}") {
            assert_ne!(socket.read_buf(&mut batch).await.unwrap(), 0);
        }
        let taken = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
        socket.write_all(taken).await.unwrap();
        let batch = String::from_utf8(batch).unwrap();
        assert!(batch.contains(trace_id), "{trace_id}: {batch}");
        assert!(batch.contains(span_id), "{span_id}: {batch}");

        let status = loop {
            if let Some(status) = daemon.ended().await {
                break status;
            }
        };
        assert!(status.success(), "{status}");
    };
    timeout(PATIENCE, test).await.expect("in time");
}

/// A collector that takes the last export but never answers it cannot keep the
/// daemon from ending: a stop signal still works.
#[tokio::test]
async fn a_stop_signal_ends_the_last_export() {
    let collector = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut daemon = Daemon::start(&collector);
    let test = async {
        daemon.answer().await;
        daemon.terminate();
        let _silent = collector.accept().await.unwrap();
        // Repeated, as the first can come before the daemon listens again.
        let status = loop {
            daemon.terminate();
            if let Some(status) = daemon.ended().await {
                break status;
            }
        };
        assert!(status.success(), "{status}");
    };
    timeout(PATIENCE, test).await.expect("in time");
}
