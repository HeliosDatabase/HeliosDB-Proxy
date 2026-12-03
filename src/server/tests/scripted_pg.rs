//! An in-process PostgreSQL backend and client driver for switchover (`PX-W05`
//! Part A), INSERT coalescing (`PX-W05` Part B), causal LSN RYW (`D1` / `PX-S02`),
//! and transaction-mode session GUC/RLS multiplexing (`D2`) wire tests.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicU32};
use std::sync::Mutex as StdMutex;
use tokio::task::JoinHandle;

pub(super) const TEST_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) fn wire(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn tagged(tag: &str) -> Vec<u8> {
    let mut body = tag.as_bytes().to_vec();
    body.push(0);
    wire(b'C', &body)
}

fn single_text_row_frames(col_name: &str, val: &str) -> Vec<u8> {
    let mut rd = Vec::new();
    rd.extend_from_slice(&1i16.to_be_bytes());
    rd.extend_from_slice(col_name.as_bytes());
    rd.push(0);
    rd.extend_from_slice(&0i32.to_be_bytes());
    rd.extend_from_slice(&0i16.to_be_bytes());
    rd.extend_from_slice(&25i32.to_be_bytes());
    rd.extend_from_slice(&(-1i16).to_be_bytes());
    rd.extend_from_slice(&(-1i32).to_be_bytes());
    rd.extend_from_slice(&0i16.to_be_bytes());

    let mut dr = Vec::new();
    dr.extend_from_slice(&1i16.to_be_bytes());
    dr.extend_from_slice(&(val.len() as i32).to_be_bytes());
    dr.extend_from_slice(val.as_bytes());

    let mut out = wire(b'T', &rd);
    out.extend_from_slice(&wire(b'D', &dr));
    out
}

/// What the backend does besides answering queries.
#[derive(Default)]
pub(super) struct PgCtl {
    /// Every query received: `(connection_id, sql_text)`.
    log: StdMutex<Vec<(u32, String)>>,
    /// Total TCP connections accepted after SSL decline.
    pub(super) accepted: AtomicU32,
    /// Currently open backend TCP connections.
    pub(super) active_conns: AtomicU32,
    /// Optional server-enforced `max_connections` (0 = unlimited).
    pub(super) max_conns: AtomicU32,
    /// An INSERT of more than one row reports one row fewer.
    pub(super) short_count: AtomicBool,
    /// A COMMIT closes its connection without an answer.
    pub(super) drop_on_commit: AtomicBool,
}

/// A trust backend on a loopback port. Tracks per-connection transaction
/// state and per-connection GUC settings (`SET k = 'v'`, `RESET k`,
/// `RESET ALL`, `DISCARD ALL`, and `SELECT current_setting('k')`).
pub(super) struct ScriptedPg {
    pub(super) addr: SocketAddr,
    pub(super) ctl: Arc<PgCtl>,
}

impl ScriptedPg {
    pub(super) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ctl = Arc::new(PgCtl::default());
        let accept_ctl = Arc::clone(&ctl);
        tokio::spawn(async move {
            let mut conn = 0u32;
            while let Ok((sock, _)) = listener.accept().await {
                conn += 1;
                tokio::spawn(Self::serve(sock, conn, Arc::clone(&accept_ctl)));
            }
        });
        Self { addr, ctl }
    }

    async fn serve(mut sock: TcpStream, conn: u32, ctl: Arc<PgCtl>) {
        loop {
            let Ok(len) = sock.read_u32().await else {
                return;
            };
            let mut body = vec![0u8; len as usize - 4];
            if sock.read_exact(&mut body).await.is_err() {
                return;
            }
            if body.len() >= 4 && u32::from_be_bytes(body[..4].try_into().unwrap()) == 80877103 {
                if sock.write_all(b"N").await.is_err() {
                    return;
                }
                continue;
            }
            break;
        }
        let max_c = ctl.max_conns.load(Ordering::Acquire);
        let prev_active = ctl.active_conns.fetch_add(1, Ordering::AcqRel);
        struct ActiveGuard(Arc<PgCtl>);
        impl Drop for ActiveGuard {
            fn drop(&mut self) {
                self.0.active_conns.fetch_sub(1, Ordering::AcqRel);
            }
        }
        let _active_guard = ActiveGuard(Arc::clone(&ctl));
        if max_c > 0 && prev_active >= max_c {
            let fatal = wire(
                b'E',
                b"SFATAL\0C53300\0Msorry, too many clients already\0\0",
            );
            let _ = sock.write_all(&fatal).await;
            return;
        }
        ctl.accepted.fetch_add(1, Ordering::AcqRel);

        let mut key = conn.to_be_bytes().to_vec();
        key.extend_from_slice(&(conn + 1000).to_be_bytes());
        let hello = [
            wire(b'R', &[0, 0, 0, 0]),
            wire(b'K', &key),
            wire(b'Z', b"I"),
        ]
        .concat();
        if sock.write_all(&hello).await.is_err() {
            return;
        }
        let mut status = b'I';
        let mut gucs: HashMap<String, String> = HashMap::new();
        let mut tx_guc_backup: Option<HashMap<String, String>> = None;
        loop {
            let mut header = [0u8; 5];
            if sock.read_exact(&mut header).await.is_err() {
                return;
            }
            let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if sock.read_exact(&mut body).await.is_err() {
                return;
            }
            match header[0] {
                b'X' => return,
                b'Q' => {}
                _ => continue,
            }
            let text = String::from_utf8_lossy(&body[..body.len() - 1]).into_owned();
            ctl.log.lock().unwrap().push((conn, text.clone()));
            let mut reply = Vec::new();
            for statement in split_statements(&text) {
                let trimmed = crate::protocol::skip_leading_comments(statement).trim();
                let upper = trimmed.to_ascii_uppercase();
                if upper.starts_with("BEGIN") || upper.starts_with("START TRANSACTION") {
                    if status == b'I' {
                        tx_guc_backup = Some(gucs.clone());
                    }
                    status = b'T';
                    reply.extend(tagged("BEGIN"));
                } else if upper.starts_with("COMMIT") || upper == "END" {
                    if ctl.drop_on_commit.load(Ordering::Relaxed) {
                        return;
                    }
                    if status == b'E' {
                        if let Some(prev) = tx_guc_backup.take() {
                            gucs = prev;
                        }
                        reply.extend(tagged("ROLLBACK"));
                    } else {
                        tx_guc_backup = None;
                        reply.extend(tagged("COMMIT"));
                    }
                    status = b'I';
                } else if upper.starts_with("ROLLBACK") || upper.starts_with("ABORT") {
                    if let Some(prev) = tx_guc_backup.take() {
                        gucs = prev;
                    }
                    status = b'I';
                    reply.extend(tagged("ROLLBACK"));
                } else if upper == "DISCARD ALL" {
                    gucs.clear();
                    tx_guc_backup = None;
                    reply.extend(tagged("DISCARD ALL"));
                } else if upper == "RESET ALL" {
                    let role = gucs.remove("role");
                    let auth = gucs.remove("session_authorization");
                    gucs.clear();
                    if let Some(r) = role {
                        gucs.insert("role".into(), r);
                    }
                    if let Some(a) = auth {
                        gucs.insert("session_authorization".into(), a);
                    }
                    reply.extend(tagged("RESET"));
                } else if upper.starts_with("RESET ") {
                    let name = trimmed[5..].trim().trim_matches('"').to_ascii_lowercase();
                    gucs.remove(&name);
                    reply.extend(tagged("RESET"));
                } else if upper.starts_with("SET ") {
                    if let Some((k, v)) = parse_scripted_set(trimmed) {
                        gucs.insert(k, v);
                    }
                    reply.extend(tagged("SET"));
                } else if upper.starts_with("INSERT") {
                    if trimmed.contains("'bad'") {
                        reply.extend(wire(
                            b'E',
                            b"SERROR\0C23505\0Mduplicate key value violates unique constraint\0\0",
                        ));
                        if status == b'T' {
                            status = b'E';
                        } else if let Some(prev) = tx_guc_backup.take() {
                            gucs = prev;
                        }
                        break;
                    }
                    let mut rows = crate::batch::parse_insert(trimmed).map_or(1, |s| s.rows);
                    if rows > 1 && ctl.short_count.load(Ordering::Relaxed) {
                        rows -= 1;
                    }
                    reply.extend(tagged(&format!("INSERT 0 {rows}")));
                } else if let Some(guc_key) = parse_current_setting_query(trimmed) {
                    let val = gucs.get(&guc_key).map(String::as_str).unwrap_or("");
                    reply.extend(single_text_row_frames("current_setting", val));
                    reply.extend(tagged("SELECT 1"));
                } else {
                    reply.extend(tagged("SELECT 1"));
                }
            }
            reply.extend(wire(b'Z', &[status]));
            if sock.write_all(&reply).await.is_err() {
                return;
            }
        }
    }

    /// Every query received, in arrival order.
    pub(super) fn queries(&self) -> Vec<String> {
        self.ctl
            .log
            .lock()
            .unwrap()
            .iter()
            .map(|(_, q)| q.clone())
            .collect()
    }

    /// Clear recorded query log entries.
    pub(super) fn clear_log(&self) {
        self.ctl.log.lock().unwrap().clear();
    }

    /// Queries containing `needle`.
    pub(super) fn count(&self, needle: &str) -> usize {
        self.queries().iter().filter(|q| q.contains(needle)).count()
    }
}

fn parse_scripted_set(sql: &str) -> Option<(String, String)> {
    let rest = sql.get(3..)?.trim();
    let rest = if rest.len() >= 8 && rest[..8].eq_ignore_ascii_case("session ") {
        rest[8..].trim()
    } else if rest.len() >= 6 && rest[..6].eq_ignore_ascii_case("local ") {
        rest[6..].trim()
    } else {
        rest
    };
    if rest.len() >= 9 && rest[..9].eq_ignore_ascii_case("time zone") {
        let v = rest[9..].trim().trim_matches('\'').to_string();
        return Some(("timezone".into(), v));
    }
    if rest.len() >= 5 && rest[..5].eq_ignore_ascii_case("role ") {
        let v = rest[5..].trim().trim_matches('\'').to_string();
        return Some(("role".into(), v));
    }
    if let Some((lhs, rhs)) = rest.split_once('=') {
        let k = lhs.trim().trim_matches('"').to_ascii_lowercase();
        let v = rhs.trim().trim_matches('\'').to_string();
        return Some((k, v));
    }
    let lower = rest.to_ascii_lowercase();
    if let Some(idx) = lower.find(" to ") {
        let k = rest[..idx].trim().trim_matches('"').to_ascii_lowercase();
        let v = rest[idx + 4..].trim().trim_matches('\'').to_string();
        return Some((k, v));
    }
    None
}

fn parse_current_setting_query(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    let idx = lower.find("current_setting(")?;
    let inside = sql[idx + "current_setting(".len()..].trim_start();
    let rest = inside.strip_prefix('\'')?;
    let end = rest.find('\'')?;
    Some(rest[..end].to_ascii_lowercase())
}

/// The statements of a query string, split at `;` outside quotes.
fn split_statements(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut quoted = false;
    for (i, c) in text.char_indices() {
        match c {
            '\'' => quoted = !quoted,
            ';' if !quoted => {
                out.push(text[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(text[start..].trim());
    out.retain(|s| !s.is_empty());
    out
}

pub(super) fn startup_bytes_with_params(params: &[(&str, &str)]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&196608u32.to_be_bytes());
    for &(k, v) in params {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut pkt = ((body.len() + 4) as u32).to_be_bytes().to_vec();
    pkt.extend_from_slice(&body);
    pkt
}

/// A client session through `handle_client`, past its startup.
pub(super) struct PgClient {
    s: TcpStream,
    _task: JoinHandle<Result<()>>,
}

impl PgClient {
    pub(super) async fn connect(server: &ProxyServer, config: &ProxyConfig) -> Self {
        Self::connect_with_params(server, config, &[("user", "app"), ("database", "app")]).await
    }

    pub(super) async fn connect_with_params(
        server: &ProxyServer,
        config: &ProxyConfig,
        params: &[(&str, &str)],
    ) -> Self {
        let (proxy, mut s) = pair().await;
        let peer = proxy.peer_addr().unwrap();
        let _task = tokio::spawn(ProxyServer::handle_client(
            proxy,
            peer,
            server.state.clone(),
            Arc::new(config.clone()),
            server.shutdown_tx.clone(),
        ));
        s.write_all(&startup_bytes_with_params(params))
            .await
            .unwrap();
        let mut client = Self { s, _task };
        let frames = client.reply().await;
        assert_eq!(
            frames.last().map(|f| f[0]),
            Some(b'Z'),
            "startup completes: {frames:?}"
        );
        client
    }

    pub(super) async fn send(&mut self, sql: &str) {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.s.write_all(&wire(b'Q', &body)).await.unwrap();
    }

    pub(super) async fn send_raw(&mut self, bytes: &[u8]) {
        self.s.write_all(bytes).await.unwrap();
    }

    async fn frame(&mut self) -> Vec<u8> {
        tokio::time::timeout(TEST_TIMEOUT, async {
            let mut header = [0u8; 5];
            self.s.read_exact(&mut header).await.unwrap();
            let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            let mut out = header.to_vec();
            out.resize(len + 1, 0);
            self.s.read_exact(&mut out[5..]).await.unwrap();
            out
        })
        .await
        .expect("expected frame did not arrive")
    }

    /// Frames up to and including the next ReadyForQuery.
    pub(super) async fn reply(&mut self) -> Vec<Vec<u8>> {
        let mut frames = Vec::new();
        loop {
            let f = self.frame().await;
            let last = f[0] == b'Z';
            frames.push(f);
            if last {
                return frames;
            }
        }
    }

    pub(super) async fn query(&mut self, sql: &str) -> Vec<Vec<u8>> {
        self.send(sql).await;
        self.reply().await
    }

    /// Nothing arrives for `wait`.
    pub(super) async fn quiet(&mut self, wait: Duration) {
        let mut b = [0u8; 1];
        let r = tokio::time::timeout(wait, self.s.read(&mut b)).await;
        assert!(r.is_err(), "unexpected bytes from the proxy: {r:?}");
    }
}

/// Extract the first column's UTF-8 text from the first `DataRow` (`'D'`) frame.
#[cfg(feature = "pool-modes")]
pub(super) fn first_row_text(frames: &[Vec<u8>]) -> Option<String> {
    let dr = frames.iter().find(|f| f[0] == b'D')?;
    if dr.len() < 11 {
        return None;
    }
    let col_len = i32::from_be_bytes(dr[7..11].try_into().ok()?);
    if col_len < 0 {
        return None;
    }
    let end = 11 + col_len as usize;
    Some(String::from_utf8_lossy(dr.get(11..end)?).into_owned())
}

/// The CommandComplete tag of a reply.
pub(super) fn tag_of(frames: &[Vec<u8>]) -> Option<String> {
    frames
        .iter()
        .find(|f| f[0] == b'C')
        .map(|f| String::from_utf8_lossy(&f[5..f.len() - 1]).into_owned())
}

/// The SQLSTATE of a reply's ErrorResponse.
pub(super) fn sqlstate_of(frames: &[Vec<u8>]) -> Option<String> {
    frames.iter().find(|f| f[0] == b'E').and_then(|f| {
        f[5..]
            .split(|b| *b == 0)
            .find_map(|field| field.strip_prefix(b"C"))
            .map(|c| String::from_utf8_lossy(c).into_owned())
    })
}

/// The status byte of a reply's ReadyForQuery.
pub(super) fn ready_status(frames: &[Vec<u8>]) -> u8 {
    let last = frames.last().expect("a reply");
    assert_eq!(last[0], b'Z', "{frames:?}");
    last[5]
}

/// Wait until `cond` holds.
pub(super) async fn until(what: &str, cond: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A config whose only node is `backend`, a primary.
pub(super) fn single_node_config(backend: SocketAddr) -> ProxyConfig {
    let mut config = test_config();
    config.nodes.clear();
    config.add_node(&backend.to_string(), "primary").unwrap();
    config.limits.startup_timeout_secs = 3;
    config
}
