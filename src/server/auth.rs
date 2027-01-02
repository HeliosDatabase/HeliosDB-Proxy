use super::*;

/// Part of the error of a login the proxy cannot answer: the backend asks for
/// a password and the session has none (pass-through authentication).
pub(super) const NO_CREDENTIAL_MARKER: &str = "the proxy holds no credential";

/// Part of the error of a login the backend answered with a refusal.
pub(super) const LOGIN_REFUSED_MARKER: &str = "the backend refused this login";

/// Part of the error of a login that the proxy cannot complete, although the
/// backend answers: it asks for a method the proxy does not know, or the two
/// do not agree on the password.
pub(super) const LOGIN_EXCHANGE_MARKER: &str = "cannot authenticate to the backend";

/// Whether the SQLSTATE `code` of a refused login is about the server: it is
/// starting up or stopping (57P01 to 57P03), has run out of something (53), or
/// is failing (58000, 58030, XX). Any other is about this one login: a wrong
/// password, no `pg_hba.conf` entry, no such database, a startup option the
/// server does not accept, a library or a login trigger of this role that
/// fails.
fn server_refuses_logins(code: &str) -> bool {
    matches!(code, "" | "57P01" | "57P02" | "57P03" | "58000" | "58030")
        || code.starts_with("53")
        || code.starts_with("XX")
}

/// Part of the error of a login refused with 53300. The server has no room for
/// another connection and goes on serving those it has.
pub(super) const FULL_SERVER_MARKER: &str = "is at max_connections";

/// Whether `err` is of a login that a working backend answered, with a refusal
/// or with a request the proxy cannot satisfy.
pub(super) fn login_was_answered(err: &str) -> bool {
    [
        LOGIN_REFUSED_MARKER,
        NO_CREDENTIAL_MARKER,
        LOGIN_EXCHANGE_MARKER,
    ]
    .iter()
    .any(|marker| err.contains(marker))
}

/// How the proxy authenticates a freshly dialed backend connection.
pub(crate) enum BackendLogin {
    /// Relay the client's own authentication exchange (`passthrough`).
    Relay,
    /// Authenticate on the client's behalf (`scram` or `[auth]` identity modes).
    Proxy {
        user: String,
        credential: Option<String>,
        session_credential: Option<String>,
    },
}

pub(super) enum StartupAttemptError {
    DowngradeToV30(String),
    Fatal(ProxyError),
}

pub(super) trait BackendIo:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send
{
}

impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> BackendIo for T {}

/// Result of the PostgreSQL startup handshake ([`ProxyServer::handle_startup`]).
pub(super) enum StartupOutcome {
    /// Connected and authenticated to a backend node.
    Connected(Box<crate::backend::Stream>, String),
    /// Row 18 Step 2: proxy-terminated login completed without dialing a
    /// backend socket; the first statement checks out or dials on demand.
    #[cfg(feature = "pool-modes")]
    Deferred(String),
    /// Startup ended cleanly without entering the query loop (SSL decline,
    /// `CancelRequest`, refusal, or EOF).
    Done,
}

impl ProxyServer {
    /// Split a PostgreSQL startup `options` string into words: separated by
    /// unescaped whitespace, with `\` escaping the next character.
    fn split_options_words(options: &str) -> Vec<String> {
        let mut words = Vec::new();
        let mut word = String::new();
        let mut chars = options.chars();
        while let Some(c) = chars.next() {
            match c {
                '\\' => {
                    if let Some(next) = chars.next() {
                        word.push(next);
                    }
                }
                c if c.is_whitespace() => {
                    if !word.is_empty() {
                        words.push(std::mem::take(&mut word));
                    }
                }
                c => word.push(c),
            }
        }
        if !word.is_empty() {
            words.push(word);
        }
        words
    }

    /// Parse one `-c name=value`, `-cname=value`, or `--name=value` item from
    /// `words[idx..]` and return `(parsed_pair, words_consumed)`.
    fn parse_options_setting(words: &[String], idx: usize) -> (Option<(&str, &str)>, usize) {
        let w = &words[idx];
        if w == "-c" {
            if let Some(next) = words.get(idx + 1) {
                return (next.split_once('='), 2);
            }
            return (None, 1);
        }
        if let Some(rest) = w.strip_prefix("--") {
            return (rest.split_once('='), 1);
        }
        if let Some(rest) = w.strip_prefix("-c") {
            return (rest.split_once('='), 1);
        }
        (None, 1)
    }

    /// Re-encode one parsed `options` word, backslash-escaping whitespace and
    /// backslashes so PostgreSQL's `pg_split_opts` recovers it verbatim.
    fn encode_options_word(word: &str, out: &mut String) {
        for c in word.chars() {
            if c == '\\' || c.is_whitespace() {
                out.push('\\');
            }
            out.push(c);
        }
    }

    /// Target top-level startup parameter name for an `options` setting that
    /// the proxy lifts out of `options`, or `None` to leave it untouched.
    fn lifted_option_target<'a>(name: &str, identify_by: Option<&'a str>) -> Option<&'a str> {
        if name.eq_ignore_ascii_case("helios.tenant") || name.eq_ignore_ascii_case("tenant") {
            return Some("helios.tenant");
        }
        if name.eq_ignore_ascii_case("helios.min_lsn") || name.eq_ignore_ascii_case("min_lsn") {
            return Some("helios.min_lsn");
        }
        if name.eq_ignore_ascii_case("helios.resume_token")
            || name.eq_ignore_ascii_case("resume_token")
        {
            return Some("helios.resume_token");
        }
        if let Some(id_param) = identify_by {
            if !id_param.is_empty()
                && !id_param.eq_ignore_ascii_case("user")
                && !id_param.eq_ignore_ascii_case("database")
                && !id_param.eq_ignore_ascii_case("options")
                && !id_param.eq_ignore_ascii_case("replication")
                && name.eq_ignore_ascii_case(id_param)
            {
                return Some(id_param);
            }
        }
        None
    }

    /// The `name=value` settings of a startup `options` string, as
    /// PostgreSQL reads it: words separated by unescaped whitespace (a
    /// backslash escapes the next character), each `-c name=value`,
    /// `-cname=value` or `--name=value`.
    #[cfg(any(test, feature = "rate-limiting", feature = "wasm-plugins"))]
    pub(super) fn options_settings(options: &str) -> Vec<(String, String)> {
        let words = Self::split_options_words(options);
        let mut settings = Vec::new();
        let mut idx = 0;
        while idx < words.len() {
            let (parsed, step) = Self::parse_options_setting(&words, idx);
            if let Some((name, value)) = parsed {
                settings.push((name.to_string(), value.to_string()));
            }
            idx += step;
        }
        settings
    }

    /// Lift proxy-handled settings (`helios.tenant`, `helios.min_lsn`,
    /// `helios.resume_token`, their plain aliases `tenant`, `min_lsn`,
    /// `resume_token` normalized to `helios.<name>`, plus
    /// `[multi_tenancy] identify_by` when it names a startup GUC) out of
    /// `params["options"]` into top-level `params`.
    ///
    /// Follows PostgreSQL's last-wins precedence: settings in `options`
    /// overwrite an earlier top-level value or an earlier `options` entry.
    /// Remaining `options` words are re-encoded with backslash escapes, and
    /// `options` is removed when empty. Plain aliases never remain in `options`.
    pub(super) fn lift_startup_options(params: &mut HashMap<String, String>, config: &ProxyConfig) {
        let Some(options) = params.get("options") else {
            return;
        };
        let identify_by = config
            .multi_tenancy
            .enabled
            .then_some(config.multi_tenancy.identify_by.as_str());
        let words = Self::split_options_words(options);
        let mut kept: Vec<&str> = Vec::with_capacity(words.len());
        let mut lifted: Vec<(&str, String)> = Vec::new();
        let mut idx = 0;
        while idx < words.len() {
            let (parsed, step) = Self::parse_options_setting(&words, idx);
            if let Some((name, value)) = parsed {
                if let Some(target) = Self::lifted_option_target(name, identify_by) {
                    lifted.push((target, value.to_string()));
                    idx += step;
                    continue;
                }
            }
            for w in &words[idx..idx + step] {
                kept.push(w.as_str());
            }
            idx += step;
        }
        if lifted.is_empty() {
            return;
        }
        for (target, value) in lifted {
            params.insert(target.to_string(), value);
        }
        if kept.is_empty() {
            params.remove("options");
        } else {
            let mut reencoded = String::new();
            for (pos, word) in kept.iter().enumerate() {
                if pos > 0 {
                    reencoded.push(' ');
                }
                Self::encode_options_word(word, &mut reencoded);
            }
            params.insert("options".to_string(), reencoded);
        }
    }

    /// Lift startup `options` settings on a `StartupPacket::Startup` in place.
    pub(super) fn lift_startup_packet(packet: &mut StartupPacket, config: &ProxyConfig) {
        if let StartupPacket::Startup { params, .. } = packet {
            Self::lift_startup_options(params, config);
        }
    }

    /// Parse and validate `helios.min_lsn` and `helios.resume_token` startup
    /// parameters, returning the combined non-zero causal LSN floor (if any)
    /// or a human-readable error message when either value is malformed or
    /// fails signature verification.
    pub(super) fn parse_startup_causal_lsn(
        params: &HashMap<String, String>,
        causal_secret: Option<&str>,
    ) -> std::result::Result<Option<u64>, String> {
        let mut min_lsn: Option<u64> = None;
        if let Some(raw_lsn) = params.get("helios.min_lsn") {
            let parsed = crate::lsn::parse_lsn(raw_lsn)
                .ok_or_else(|| format!("invalid helios.min_lsn startup parameter: {raw_lsn:?}"))?;
            if parsed > 0 {
                min_lsn = Some(min_lsn.map_or(parsed, |cur| cur.max(parsed)));
            }
        }
        if let Some(raw_tok) = params.get("helios.resume_token") {
            let tok = crate::lsn::ResumeToken::decode_and_verify(raw_tok, causal_secret)
                .map_err(|err| format!("invalid helios.resume_token startup parameter: {err}"))?;
            if tok.min_lsn > 0 {
                min_lsn = Some(min_lsn.map_or(tok.min_lsn, |cur| cur.max(tok.min_lsn)));
            }
        }
        Ok(min_lsn)
    }

    /// Read one startup-phase message (`Startup`, `SSLRequest` or
    /// `CancelRequest`) from a client stream, appending whatever it reads into
    /// `buffer` so any bytes that follow the message are preserved for the
    /// caller. `Ok(None)` = the client closed before a complete message
    /// arrived. Callers bound this in time (pre-auth `startup_timeout`).
    pub(super) async fn read_startup_packet<S: AsyncRead + Unpin>(
        stream: &mut S,
        buffer: &mut BytesMut,
    ) -> Result<Option<StartupPacket>> {
        let codec = ProtocolCodec::new();
        let mut read_buf = vec![0u8; 1024];
        loop {
            if let Some(msg) = codec.decode_startup_packet(buffer)? {
                return Ok(Some(msg));
            }
            let n = stream
                .read(&mut read_buf)
                .await
                .map_err(|e| ProxyError::Network(format!("Startup read error: {}", e)))?;
            if n == 0 {
                return Ok(None);
            }
            buffer.extend_from_slice(&read_buf[..n]);
        }
    }

    /// Read a legacy startup message (for existing helpers).
    #[allow(dead_code)]
    pub(super) async fn read_startup_message<S: AsyncRead + Unpin>(
        stream: &mut S,
        buffer: &mut BytesMut,
    ) -> Result<Option<StartupMessage>> {
        let codec = ProtocolCodec::new();
        let mut read_buf = vec![0u8; 1024];
        loop {
            if let Some(msg) = codec.decode_startup(buffer)? {
                return Ok(Some(msg));
            }
            let n = stream
                .read(&mut read_buf)
                .await
                .map_err(|e| ProxyError::Network(format!("Startup read error: {}", e)))?;
            if n == 0 {
                return Ok(None);
            }
            buffer.extend_from_slice(&read_buf[..n]);
        }
    }

    /// Peek the first startup-phase message and negotiate client TLS.
    ///
    /// Declines `GSSENCRequest` (`80877104`) with `'N'` and reads the subsequent
    /// `SSLRequest`, `Startup`, or `CancelRequest`. On `SSLRequest` the proxy
    /// answers `S` and runs a rustls server handshake when a TLS acceptor is
    /// configured, otherwise `N` (plaintext).
    pub(super) async fn negotiate_client_tls(
        mut tcp: TcpStream,
        state: &Arc<ServerState>,
    ) -> Result<(ClientStream, Option<StartupPacket>)> {
        let mut buffer = BytesMut::with_capacity(1024);
        let mut gssenc_seen = false;
        let first = loop {
            let msg = match Self::read_startup_packet(&mut tcp, &mut buffer).await? {
                Some(msg) => msg,
                None => {
                    return Err(ProxyError::Connection(
                        "client closed before startup".to_string(),
                    ))
                }
            };
            match msg {
                StartupPacket::GSSENCRequest => {
                    if gssenc_seen {
                        return Err(ProxyError::Protocol(
                            "unexpected repeated GSSENCRequest".to_string(),
                        ));
                    }
                    gssenc_seen = true;
                    tcp.write_all(b"N")
                        .await
                        .map_err(|e| ProxyError::Network(format!("GSSENC reject write: {}", e)))?;
                }
                other => break other,
            }
        };

        match first {
            StartupPacket::SSLRequest => match state.tls_acceptor.load_full() {
                Some(acceptor) => {
                    tcp.write_all(b"S")
                        .await
                        .map_err(|e| ProxyError::Network(format!("SSL accept write: {}", e)))?;
                    let tls = acceptor
                        .accept(tcp)
                        .await
                        .map_err(|e| ProxyError::Network(format!("TLS handshake failed: {}", e)))?;
                    if tls.get_ref().1.peer_certificates().is_some() {
                        tracing::debug!("client presented a certificate (mTLS)");
                    }
                    Ok((ClientStream::Tls(Box::new(tls)), None))
                }
                None => {
                    tcp.write_all(b"N")
                        .await
                        .map_err(|e| ProxyError::Network(format!("SSL reject write: {}", e)))?;
                    Ok((ClientStream::Plain(tcp), None))
                }
            },
            other => Ok((ClientStream::Plain(tcp), Some(other))),
        }
    }

    /// Handle PostgreSQL startup phase (authentication). TLS/SSLRequest is
    /// already handled upstream in `negotiate_client_tls`; `pre` carries the
    /// first startup/cancel message when it was read during negotiation.
    pub(super) async fn handle_startup(
        client_stream: &mut ClientStream,
        buffer: &mut BytesMut,
        pre: Option<StartupPacket>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        error_response_started: &mut bool,
    ) -> Result<StartupOutcome> {
        // Use the message already read during TLS negotiation, or read one
        // now (the TLS case, where the real startup follows the handshake).
        let mut startup_msg = match pre {
            Some(msg) => Some(msg),
            None => match Self::read_startup_packet(client_stream, buffer).await? {
                Some(msg) => Some(msg),
                // Client closed before sending a complete startup message.
                None => return Ok(StartupOutcome::Done),
            },
        };

        if matches!(startup_msg, Some(StartupPacket::GSSENCRequest)) {
            client_stream
                .write_all(b"N")
                .await
                .map_err(|e| ProxyError::Network(format!("GSSENC reject write: {}", e)))?;
            startup_msg = match Self::read_startup_packet(client_stream, buffer).await? {
                Some(StartupPacket::GSSENCRequest) => {
                    return Err(ProxyError::Protocol(
                        "unexpected repeated GSSENCRequest".to_string(),
                    ));
                }
                Some(msg) => Some(msg),
                None => return Ok(StartupOutcome::Done),
            };
        }

        match startup_msg {
            Some(StartupPacket::SSLRequest) => {
                // SSL is negotiated upstream; a second SSLRequest here is a
                // protocol error — reject defensively.
                client_stream
                    .write_all(b"N")
                    .await
                    .map_err(|e| ProxyError::Network(format!("SSL reject error: {}", e)))?;
                Err(ProxyError::Protocol(
                    "unexpected SSLRequest after startup".to_string(),
                ))
            }
            Some(StartupPacket::GSSENCRequest) => Err(ProxyError::Protocol(
                "unexpected GSSENCRequest after startup".to_string(),
            )),
            Some(StartupPacket::CancelRequest(key)) => {
                // Forward the cancel to the backend that owns this key, then
                // close (the client opened this connection only to cancel).
                Self::forward_cancel_request(state, &key).await;
                Ok(StartupOutcome::Done)
            }
            Some(StartupPacket::Startup {
                protocol_version,
                mut params,
            }) => {
                let major = protocol_version >> 16;
                if major != 3 {
                    let err = Self::create_error_response(
                        "0A000",
                        &format!(
                            "unsupported frontend protocol {}.{}",
                            major,
                            protocol_version & 0xffff
                        ),
                    );
                    *error_response_started = true;
                    let _ = client_stream.write_all(&err).await;
                    return Ok(StartupOutcome::Done);
                }
                Self::lift_startup_options(&mut params, config);
                Self::connect_and_authenticate(
                    client_stream,
                    protocol_version,
                    &params,
                    session,
                    state,
                    config,
                    error_response_started,
                )
                .await
            }
            None => Err(ProxyError::Protocol(
                "Incomplete startup message".to_string(),
            )),
        }
    }

    /// Evaluate pg_hba-style admission rules in order. The first rule whose
    /// user, database, and address all match decides; if none match, admit.
    pub(crate) fn hba_admits(
        rules: &[HbaRule],
        ip: std::net::IpAddr,
        user: &str,
        database: &str,
    ) -> bool {
        for r in rules {
            let user_ok = r.user == "all" || r.user == user;
            // A rule without `@` covers its base too (`prod` admits
            // `prod@feature`); a rule with `@` matches the exact value only.
            let db_ok = crate::database_name::hba_database_matches(&r.database, database);
            if user_ok && db_ok && Self::hba_addr_matches(&r.address, ip) {
                return r.action == HbaAction::Allow;
            }
        }
        true
    }

    /// Validate that `spec` is a well-formed `[[hba]] address` (`"all"`, bare IP,
    /// or IPv4/IPv6 CIDR).
    pub(crate) fn valid_hba_addr(spec: &str) -> bool {
        use std::net::IpAddr;
        if spec == "all" {
            return true;
        }
        if let Some((net, bits)) = spec.split_once('/') {
            let Ok(bits) = bits.parse::<u32>() else {
                return false;
            };
            match net.parse::<IpAddr>() {
                Ok(IpAddr::V4(_)) => bits <= 32,
                Ok(IpAddr::V6(_)) => bits <= 128,
                Err(_) => false,
            }
        } else {
            spec.parse::<IpAddr>().is_ok()
        }
    }

    /// Match a client address against an hba `address` spec: "all", a bare
    /// IP, or a CIDR (`10.0.0.0/8`, `::1/128`).
    pub(crate) fn hba_addr_matches(spec: &str, ip: std::net::IpAddr) -> bool {
        use std::net::IpAddr;
        if spec == "all" {
            return true;
        }
        if let Some((net, bits)) = spec.split_once('/') {
            let bits: u32 = match bits.parse() {
                Ok(b) => b,
                Err(_) => return false,
            };
            match (net.parse::<IpAddr>(), ip) {
                (Ok(IpAddr::V4(n)), IpAddr::V4(i)) if bits <= 32 => {
                    let mask = if bits == 0 {
                        0
                    } else {
                        u32::MAX << (32 - bits)
                    };
                    (u32::from(n) & mask) == (u32::from(i) & mask)
                }
                (Ok(IpAddr::V6(n)), IpAddr::V6(i)) if bits <= 128 => {
                    let mask = if bits == 0 {
                        0
                    } else {
                        u128::MAX << (128 - bits)
                    };
                    (u128::from(n) & mask) == (u128::from(i) & mask)
                }
                _ => false,
            }
        } else {
            spec.parse::<IpAddr>().map(|s| s == ip).unwrap_or(false)
        }
    }

    /// Run a proxy-terminated SCRAM-SHA-256 server exchange against the
    /// client, validating its password with the configured `auth_file`. On
    /// success the client is authenticated by the proxy (no AuthenticationOk
    /// is sent here — the backend's is forwarded later). On any failure
    /// returns Err; the caller emits an ErrorResponse and closes.
    pub(super) async fn proxy_scram_auth(
        client: &mut ClientStream,
        user: &str,
        state: &Arc<ServerState>,
    ) -> std::result::Result<(), String> {
        use crate::auth_scram::ScramServer;
        let auth_file = state.auth_file.as_ref().ok_or("scram not configured")?;

        // 1. AuthenticationSASL: advertise SCRAM-SHA-256.
        let mut sasl = BytesMut::new();
        sasl.put_i32(10); // SASL
        sasl.extend_from_slice(b"SCRAM-SHA-256\0");
        sasl.put_u8(0); // end of mechanism list
        Self::write_auth_frame(client, &sasl).await?;

        // 2. Read SASLInitialResponse ('p'): mechanism cstring + i32 len + data.
        let init = Self::read_password_message(client).await?;
        let mech_end = init
            .iter()
            .position(|&b| b == 0)
            .ok_or("malformed SASLInitialResponse (no mechanism)")?;
        if init.len() < mech_end + 5 {
            return Err("short SASLInitialResponse".into());
        }
        let client_first =
            std::str::from_utf8(&init[mech_end + 5..]).map_err(|_| "client-first not UTF-8")?;

        // 3. Look up the verifier (unknown user -> generic failure).
        let verifier = auth_file.get(user).ok_or("no such user")?.clone();

        // 4. server-first.
        let server_nonce = Self::random_nonce();
        let (server, server_first) = ScramServer::start(verifier, client_first, &server_nonce)?;

        // 5. AuthenticationSASLContinue.
        let mut cont = BytesMut::new();
        cont.put_i32(11);
        cont.extend_from_slice(server_first.as_bytes());
        Self::write_auth_frame(client, &cont).await?;

        // 6. Read SASLResponse ('p'): payload = client-final.
        let client_final_raw = Self::read_password_message(client).await?;
        let client_final =
            std::str::from_utf8(&client_final_raw).map_err(|_| "client-final not UTF-8")?;

        // 7. Verify -> server-final.
        let server_final = server.finish(client_final)?;

        // 8. AuthenticationSASLFinal (no AuthenticationOk — backend's follows).
        let mut fin = BytesMut::new();
        fin.put_i32(12);
        fin.extend_from_slice(server_final.as_bytes());
        Self::write_auth_frame(client, &fin).await?;
        Ok(())
    }

    /// Write an AuthenticationRequest ('R') frame with the given payload.
    pub(super) async fn write_auth_frame(
        client: &mut ClientStream,
        payload: &[u8],
    ) -> std::result::Result<(), String> {
        let mut frame = BytesMut::with_capacity(payload.len() + 5);
        frame.put_u8(b'R');
        frame.put_u32((payload.len() + 4) as u32);
        frame.extend_from_slice(payload);
        client
            .write_all(&frame)
            .await
            .map_err(|e| format!("client write: {}", e))
    }

    /// Read one Password/SASL ('p') message from the client, returning its
    /// payload. Errors on EOF or any non-'p' frame.
    pub(super) async fn read_password_message(
        client: &mut ClientStream,
    ) -> std::result::Result<BytesMut, String> {
        let codec = ProtocolCodec::new();
        let mut buffer = BytesMut::with_capacity(1024);
        let mut read_buf = vec![0u8; 1024];
        loop {
            if let Some(msg) = codec
                .decode_message(&mut buffer)
                .map_err(|e| format!("decode: {}", e))?
            {
                if msg.msg_type == MessageType::Password {
                    return Ok(msg.payload);
                }
                return Err(format!("expected SASL response, got {:?}", msg.msg_type));
            }
            let n = client
                .read(&mut read_buf)
                .await
                .map_err(|e| format!("client read: {}", e))?;
            if n == 0 {
                return Err("client closed during SASL".into());
            }
            buffer.extend_from_slice(&read_buf[..n]);
        }
    }

    /// A fresh random SCRAM server nonce (printable, no comma).
    pub(super) fn random_nonce() -> String {
        use rand::Rng;
        const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        let mut rng = rand::thread_rng();
        (0..24)
            .map(|_| CHARS[rng.gen_range(0..CHARS.len())] as char)
            .collect()
    }

    /// Connect to backend and handle authentication
    pub(super) async fn connect_and_authenticate(
        client_stream: &mut ClientStream,
        client_protocol_version: u32,
        params: &HashMap<String, String>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        error_response_started: &mut bool,
    ) -> Result<StartupOutcome> {
        // pg_hba-style admission: reject disallowed (user, database, client
        // pg_hba-style admission: in `passthrough` and `scram` modes, `user`
        // is already the PostgreSQL role, so reject disallowed `(user, database,
        // client_ip)` combinations before opening any backend connection. In
        // `[auth]` identity modes, `[[hba]]` is evaluated after role mapping
        // and tenant startup rewrite against `(client_ip, &granted.role, effective_db)`.
        let user = params.get("user").map(String::as_str).unwrap_or("");
        let database = params.get("database").map(String::as_str).unwrap_or(user);
        let identity_mode = {
            #[cfg(feature = "auth-proxy")]
            {
                state.auth_gateway.is_some()
            }
            #[cfg(not(feature = "auth-proxy"))]
            {
                false
            }
        };
        if !identity_mode
            && !Self::hba_admits(&config.hba, session.client_addr.ip(), user, database)
        {
            tracing::info!(%user, %database, client = %session.client_addr, "connection rejected by hba rule");
            let err = Self::create_error_response(
                "28000",
                "connection rejected by proxy admission rules",
            );
            *error_response_started = true;
            let _ = client_stream.write_all(&err).await;
            return Ok(StartupOutcome::Done);
        }

        #[cfg(any(feature = "auth-proxy", feature = "oads"))]
        let mut base_params = params.clone();
        #[cfg(not(any(feature = "auth-proxy", feature = "oads")))]
        let base_params = params.clone();
        #[cfg(feature = "oads")]
        if state.oads_active() {
            let mut oads_params = HashMap::new();
            base_params.retain(|k, v| {
                if k.starts_with("oads.") {
                    oads_params.insert(k.clone(), v.clone());
                    false
                } else {
                    true
                }
            });
            let oads_sess = session.oads_session();
            *oads_sess.user.write() = user.to_string();
            *oads_sess.database.write() = database.to_string();
            if let Some(sv) = oads_params.get("oads.schema_version") {
                *oads_sess.schema_version.write() = Some(sv.clone());
            }
            if let Some(tp) = oads_params.get("oads.traceparent") {
                *oads_sess.traceparent.write() = Some(tp.clone());
            }
            if let Some(role) = oads_params.get("oads.actor_role") {
                *oads_sess.actor_role.write() = Some(role.clone());
            }
            if let Some(model) = oads_params.get("oads.model_id") {
                *oads_sess.model_id.write() = Some(model.clone());
            }
            if let Some(raw_mask) = oads_params.get("oads.trust_mask") {
                if let Some(hex) = raw_mask
                    .strip_prefix("0x")
                    .or_else(|| raw_mask.strip_prefix("0X"))
                {
                    if let Ok(m) = u16::from_str_radix(hex, 16) {
                        oads_sess.join_taint_mask(m);
                    }
                } else if let Ok(m) = raw_mask.parse::<u16>() {
                    oads_sess.join_taint_mask(m);
                }
            }
            if let Some(reg) = state.load_oads() {
                if reg.has_startup_hooks() {
                    let startup_ctx = crate::oads::OadsStartupContext {
                        session_id: oads_params
                            .get("oads.session_id")
                            .cloned()
                            .unwrap_or_else(|| session.session_id_str.clone()),
                        user: user.to_string(),
                        database: database.to_string(),
                        client_ip: session.client_ip_str.clone(),
                        oads_params,
                    };
                    match reg.run_startup(&startup_ctx).await {
                        crate::oads::OadsStartupAction::Allow(attrs) => {
                            oads_sess.apply_startup_attributes(attrs);
                        }
                        crate::oads::OadsStartupAction::Deny(refusal) => {
                            let err = refusal.encode_pg_error("FATAL", None);
                            *error_response_started = true;
                            let _ = client_stream.write_all(&err).await;
                            return Ok(StartupOutcome::Done);
                        }
                    }
                }
            }
        }
        let mut role_credential: Option<String> = None;
        let mut proxy_auth = false;
        #[cfg(feature = "auth-proxy")]
        let mut auth_outcome_recorded = false;
        #[cfg(not(feature = "auth-proxy"))]
        let auth_outcome_recorded = false;

        // `[auth]` identity modes (`jwt`, `oauth`, `api_key`, `ldap`, `cert`):
        // verify the client's credential BEFORE touching any tenant slot, budget,
        // or backend connection.
        #[cfg(feature = "auth-proxy")]
        let granted = match state.auth_gateway.as_ref() {
            Some(gateway) => {
                let Some(granted) = Self::identity_auth(
                    client_stream,
                    params,
                    session,
                    state,
                    config,
                    gateway,
                    error_response_started,
                )
                .await
                else {
                    return Ok(StartupOutcome::Done);
                };
                base_params.insert("user".to_string(), granted.role.clone());
                if !params.contains_key("database") && !user.is_empty() {
                    base_params.insert("database".to_string(), user.to_string());
                }
                role_credential = Some(granted.password.clone());
                proxy_auth = true;
                auth_outcome_recorded = true;
                Some(granted)
            }
            None => None,
        };

        // Proxy-terminated SCRAM-SHA-256: authenticate the client against
        // `auth_file` before acquiring tenant slots or opening a backend.
        if let Some(af) = state.auth_file.as_ref() {
            let scram_res = tokio::time::timeout(
                state.limits.startup_timeout,
                Self::proxy_scram_auth(client_stream, user, state),
            )
            .await;
            match scram_res {
                Err(_) => {
                    tracing::debug!(%user, client = %session.client_addr, "proxy SCRAM auth timed out");
                    return Err(ProxyError::Connection(
                        "startup negotiation timeout".to_string(),
                    ));
                }
                Ok(Err(e)) => {
                    tracing::info!(%user, error = %e, "proxy SCRAM auth failed");
                    Self::record_auth_outcome(state, user, session, false);
                    let err = Self::create_error_response(
                        "28P01",
                        &format!("authentication failed: {}", e),
                    );
                    *error_response_started = true;
                    let _ = client_stream.write_all(&err).await;
                    return Ok(StartupOutcome::Done);
                }
                Ok(Ok(())) => {}
            }
            tracing::debug!(%user, "client authenticated by proxy SCRAM");
            role_credential = af.password(user).map(str::to_string);
            proxy_auth = true;
        }

        // Plugin Authenticate hook — sees the verified principal in identity modes.
        #[cfg(feature = "auth-proxy")]
        let hook_user = granted.as_ref().map(|g| g.identity.user_id.as_str());
        #[cfg(not(feature = "auth-proxy"))]
        let hook_user: Option<&str> = None;
        if let Err(e) = Self::apply_authenticate_hook(params, hook_user, session, state).await {
            if hook_user.is_some() {
                if let ProxyError::Auth(reason) = &e {
                    tracing::info!(
                        %user,
                        client = %session.client_addr,
                        %reason,
                        "login refused by Authenticate plugin"
                    );
                    state
                        .metrics
                        .policy
                        .auth
                        .refused
                        .fetch_add(1, Ordering::Relaxed);
                    let err = Self::create_fatal_response("28000", "login refused");
                    *error_response_started = true;
                    let _ = client_stream.write_all(&err).await;
                    return Ok(StartupOutcome::Done);
                }
            }
            if matches!(e, ProxyError::Auth(_)) {
                Self::record_auth_outcome(state, user, session, false);
            }
            return Err(e);
        }

        #[cfg(feature = "auth-proxy")]
        if let Some(g) = granted.as_ref() {
            Self::adopt_identity(
                session,
                config,
                Arc::clone(&g.identity),
                g.claim_tenant.as_deref(),
            );
            #[cfg(feature = "wasm-plugins")]
            {
                let mut slot = session.plugin_identity.write().await;
                if slot.is_none() {
                    *slot = Some(Self::plugin_identity_of(&g.identity, &g.role));
                }
            }
        }

        // Post-auth W07 tenant admission: for proxy-terminated modes (`scram`
        // and `[auth]` identity modes), acquire the verified tenant's client
        // slot, attach its request budget, and pin its `TenantPlan` +
        // `pool_max_connections` slot ONLY NOW, after authentication succeeded!
        if proxy_auth {
            #[cfg(feature = "auth-proxy")]
            let claim_tenant = granted.as_ref().and_then(|g| g.claim_tenant.as_deref());
            #[cfg(not(feature = "auth-proxy"))]
            let claim_tenant: Option<&str> = None;

            if !Self::admit_post_auth_tenant(
                client_stream,
                session,
                state,
                params,
                claim_tenant,
                error_response_started,
            )
            .await
            {
                return Ok(StartupOutcome::Done);
            }
        }

        // Validate causal startup parameters (`helios.min_lsn` and
        // `helios.resume_token`, including values lifted from `options`)
        // BEFORE dialing any backend or sending `ReadyForQuery`.
        let startup_min_lsn =
            match Self::parse_startup_causal_lsn(params, state.causal_secret().as_deref()) {
                Ok(lsn) => lsn,
                Err(msg) => {
                    let err = Self::create_fatal_response("22023", &msg);
                    *error_response_started = true;
                    let _ = client_stream.write_all(&err).await;
                    return Err(ProxyError::Protocol(msg));
                }
            };

        #[cfg(feature = "wasm-plugins")]
        let client_params = params;
        // Migration cutover: when active, redirect this connection to the
        // promoted target, substituting the target's credentials/database for
        // the client's so the cutover is transparent to the application.
        let cutover = state.cutover.load();
        let mut dial_credential = role_credential.clone();
        let (node_addr, effective_params) = if let Some(t) = cutover.as_ref() {
            let mut p = base_params.clone();
            p.insert("user".to_string(), t.user.clone());
            if let Some(ref db) = t.database {
                p.insert("database".to_string(), db.clone());
            } else {
                p.remove("database");
            }
            if proxy_auth {
                dial_credential = t.password.clone();
            }
            tracing::debug!(target = %t.addr, "routing connection to cutover target");
            (t.addr.clone(), p)
        } else {
            // W07: apply the pinned tenant's isolation (`schema`, `database`,
            // or `branch`) onto `base_params`, then verify `[[hba]]` against
            // `(client_ip, effective_user, effective_database)`.
            let mut tenant_params = base_params.clone();
            if let Some(plan) = session.tenant.get() {
                plan.rewrite_startup(&mut tenant_params);
            }
            let effective_user = tenant_params
                .get("user")
                .map(String::as_str)
                .unwrap_or(user);
            let effective_db = tenant_params
                .get("database")
                .map(String::as_str)
                .unwrap_or(effective_user);
            if (identity_mode || effective_db != database)
                && !Self::hba_admits(
                    &config.hba,
                    session.client_addr.ip(),
                    effective_user,
                    effective_db,
                )
            {
                tracing::info!(
                    user = %effective_user,
                    database = %effective_db,
                    client = %session.client_addr,
                    "connection rejected by hba rule for effective role/database"
                );
                if identity_mode {
                    state
                        .metrics
                        .policy
                        .auth
                        .refused
                        .fetch_add(1, Ordering::Relaxed);
                    let err = Self::create_fatal_response(
                        "28000",
                        "connection rejected by proxy admission rules",
                    );
                    *error_response_started = true;
                    let _ = client_stream.write_all(&err).await;
                } else {
                    let err = Self::create_error_response(
                        "28000",
                        "connection rejected by proxy admission rules",
                    );
                    *error_response_started = true;
                    let _ = client_stream.write_all(&err).await;
                }
                return Ok(StartupOutcome::Done);
            }
            (
                Self::select_node_for_startup(session, state, config).await?,
                tenant_params,
            )
        };

        let mut login = if proxy_auth {
            BackendLogin::Proxy {
                user: effective_params.get("user").cloned().unwrap_or_default(),
                credential: dial_credential,
                session_credential: role_credential,
            }
        } else {
            BackendLogin::Relay
        };

        // Row 18 Step 2: when proxy-terminated authentication already verified
        // the client and `[pool_mode] deferred_backend_checkout = true`, reply
        // to the client without dialing any backend socket. The first statement
        // checks out a pooled backend connection (or dials on demand).
        #[cfg(feature = "pool-modes")]
        if proxy_auth
            && config.pool_mode.pooled()
            && config.pool_mode.deferred_backend_checkout
            && state.backend_pool.is_some()
        {
            if !auth_outcome_recorded {
                Self::record_auth_outcome(state, user, session, true);
            }
            if let BackendLogin::Proxy {
                mut session_credential,
                ..
            } = login
            {
                *session.backend_credential.write().await = session_credential.take();
            }
            Self::finalize_session_startup_vars(
                session,
                state,
                config,
                &effective_params,
                startup_min_lsn,
                #[cfg(feature = "wasm-plugins")]
                client_params,
            )
            .await?;
            let pid = (((session.id.as_u128() >> 64) as u32) & 0x7fff_ffff).max(1);
            let secret = ((session.id.as_u128() as u32) & 0x7fff_ffff).max(1);
            let cancel_key = crate::protocol::CancelKeyData {
                pid,
                secret: crate::protocol::CancelSecret::Legacy(secret),
            };
            Self::register_cancel_key(state, cancel_key.clone(), session);
            if session.cancel_key.set(cancel_key.clone()).is_ok() {
                state.tenant_slots.session_key_relayed_v32(&cancel_key);
            }
            let pq_opts: Vec<&str> = effective_params
                .keys()
                .filter(|k| k.starts_with("_pq_."))
                .map(String::as_str)
                .collect();
            let mut to_client = Vec::with_capacity(256);
            if client_protocol_version > crate::protocol::PG_PROTOCOL_V3_0 || !pq_opts.is_empty() {
                to_client.extend_from_slice(
                    &crate::protocol::build_negotiate_protocol_version_frame(
                        crate::protocol::PG_PROTOCOL_V3_0,
                        &pq_opts,
                    ),
                );
            }
            to_client.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
            let app_name = effective_params
                .get("application_name")
                .map(String::as_str)
                .unwrap_or("");
            if let Some(cached) = Self::cached_node_startup_params(state, &node_addr) {
                let mut sent_app = false;
                for (k, v) in cached.iter() {
                    let val = if k == "application_name" {
                        sent_app = true;
                        app_name
                    } else {
                        v.as_str()
                    };
                    let len = (4 + k.len() + 1 + val.len() + 1) as u32;
                    to_client.push(b'S');
                    to_client.extend_from_slice(&len.to_be_bytes());
                    to_client.extend_from_slice(k.as_bytes());
                    to_client.push(0);
                    to_client.extend_from_slice(val.as_bytes());
                    to_client.push(0);
                }
                if !sent_app {
                    let k = "application_name";
                    let len = (4 + k.len() + 1 + app_name.len() + 1) as u32;
                    to_client.push(b'S');
                    to_client.extend_from_slice(&len.to_be_bytes());
                    to_client.extend_from_slice(k.as_bytes());
                    to_client.push(0);
                    to_client.extend_from_slice(app_name.as_bytes());
                    to_client.push(0);
                }
            } else {
                for (k, v) in [
                    ("client_encoding", "UTF8"),
                    ("server_encoding", "UTF8"),
                    ("standard_conforming_strings", "on"),
                    ("DateStyle", "ISO, MDY"),
                    ("TimeZone", "UTC"),
                    ("integer_datetimes", "on"),
                    ("application_name", app_name),
                ] {
                    let len = (4 + k.len() + 1 + v.len() + 1) as u32;
                    to_client.push(b'S');
                    to_client.extend_from_slice(&len.to_be_bytes());
                    to_client.extend_from_slice(k.as_bytes());
                    to_client.push(0);
                    to_client.extend_from_slice(v.as_bytes());
                    to_client.push(0);
                }
            }
            to_client.push(b'K');
            to_client.extend_from_slice(&12u32.to_be_bytes());
            to_client.extend_from_slice(&pid.to_be_bytes());
            to_client.extend_from_slice(&secret.to_be_bytes());
            to_client.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
            client_stream.write_all(&to_client).await.map_err(|e| {
                ProxyError::Network(format!("Client deferred auth write error: {e}"))
            })?;
            return Ok(StartupOutcome::Deferred(node_addr));
        }

        // Connect to backend. A failure here (the node is down at the moment a
        // new client connects) demotes the node in-band too — not just failures
        // on the forward path — so a dead backend is detected on the very next
        // connection instead of waiting for the periodic health checker.
        let params = &effective_params;
        // H-05: a slot on the node's cap, held by this connection for its life.
        let slot = match Self::acquire_node_slot(state, &node_addr).await {
            Ok(slot) => slot,
            Err(ProxyError::PoolExhausted(msg)) => {
                let err = Self::create_error_response(SQLSTATE_TOO_MANY_CONNECTIONS, &msg);
                *error_response_started = true;
                let _ = client_stream.write_all(&err).await;
                return Err(ProxyError::PoolExhausted(msg));
            }
            Err(e) => return Err(e),
        };
        let pq_opts: Vec<&str> = params
            .keys()
            .filter(|k| k.starts_with("_pq_."))
            .map(String::as_str)
            .collect();
        let mut target_proto = if config.pool.backend_protocol_version_code()
            == crate::protocol::PG_PROTOCOL_V3_2
            && client_protocol_version >= crate::protocol::PG_PROTOCOL_V3_2
        {
            crate::protocol::PG_PROTOCOL_V3_2
        } else {
            crate::protocol::PG_PROTOCOL_V3_0
        };
        let mut backend = Self::dial_backend_startup_with_version(
            &node_addr,
            target_proto,
            target_proto == crate::protocol::PG_PROTOCOL_V3_0,
            params,
            config,
            state,
        )
        .await?;

        let capacity_deadline = tokio::time::Instant::now() + config.pool.acquire_timeout();
        let seed = session.id.as_u128() as u64;
        let mut attempt: u32 = 0;
        loop {
            let allow_v30_fallback = target_proto == crate::protocol::PG_PROTOCOL_V3_2;
            let synthetic_negotiate = (target_proto == crate::protocol::PG_PROTOCOL_V3_0
                && (client_protocol_version > crate::protocol::PG_PROTOCOL_V3_0
                    || !pq_opts.is_empty()))
            .then(|| {
                crate::protocol::build_negotiate_protocol_version_frame(
                    crate::protocol::PG_PROTOCOL_V3_0,
                    &pq_opts,
                )
            });
            match Self::authenticate_backend_opts(
                client_stream,
                &mut backend,
                session,
                state,
                &mut login,
                &node_addr,
                error_response_started,
                synthetic_negotiate.as_deref(),
                allow_v30_fallback,
            )
            .await
            {
                Err(StartupAttemptError::DowngradeToV30(reason)) => {
                    tracing::warn!(
                        node = %node_addr,
                        %reason,
                        "backend rejected protocol 3.2 startup (0A000); retrying once with protocol 3.0"
                    );
                    target_proto = crate::protocol::PG_PROTOCOL_V3_0;
                    backend = Self::dial_backend_startup_with_version(
                        &node_addr,
                        target_proto,
                        true,
                        params,
                        config,
                        state,
                    )
                    .await?;
                }
                Err(StartupAttemptError::Fatal(ProxyError::PoolExhausted(msg))) => {
                    if !Self::backend_capacity_backoff(
                        state,
                        &node_addr,
                        attempt,
                        seed,
                        capacity_deadline,
                    )
                    .await
                    {
                        state
                            .metrics
                            .backend_capacity_refusals
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            node = %node_addr,
                            attempts = attempt + 1,
                            "backend at max_connections for the whole acquire timeout; refusing the client with 53300"
                        );
                        let err = Self::create_error_response(SQLSTATE_TOO_MANY_CONNECTIONS, &msg);
                        *error_response_started = true;
                        let _ = client_stream.write_all(&err).await;
                        return Err(ProxyError::PoolExhausted(msg));
                    }
                    attempt += 1;
                    backend = Self::dial_backend_startup_with_version(
                        &node_addr,
                        target_proto,
                        target_proto == crate::protocol::PG_PROTOCOL_V3_0,
                        params,
                        config,
                        state,
                    )
                    .await?;
                }
                Err(StartupAttemptError::Fatal(other)) => {
                    // Pass-through: the backend refused the client's own
                    // credentials (SQLSTATE class 28). Under proxy-terminated
                    // auth the backend checks the proxy's, not the client's.
                    if matches!(login, BackendLogin::Relay) {
                        if let ProxyError::Auth(reason) = &other {
                            if reason.starts_with("28") {
                                Self::record_auth_outcome(state, user, session, false);
                            }
                        }
                    }
                    return Err(other);
                }
                Ok(()) => break,
            }
        }
        if !auth_outcome_recorded {
            Self::record_auth_outcome(state, user, session, true);
        }

        *session.startup_slot.lock() = slot;

        Self::finalize_session_startup_vars(
            session,
            state,
            config,
            params,
            startup_min_lsn,
            #[cfg(feature = "wasm-plugins")]
            client_params,
        )
        .await?;

        Ok(StartupOutcome::Connected(Box::new(backend), node_addr))
    }

    async fn finalize_session_startup_vars(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        params: &HashMap<String, String>,
        startup_min_lsn: Option<u64>,
        #[cfg(feature = "wasm-plugins")] client_params: &HashMap<String, String>,
    ) -> Result<()> {
        // Store session variables
        {
            let mut vars = session.variables.write().await;
            for (k, v) in params {
                vars.insert(k.clone(), v.clone());
            }
            if state.session_migrate.is_some() {
                if let Some(raw_tok) = params.get("helios.resume_token") {
                    if let Ok(tok) = crate::lsn::ResumeToken::decode_and_verify(
                        raw_tok,
                        state.causal_secret().as_deref(),
                    ) {
                        if let Some(sid) = tok.session_id {
                            vars.insert("__helios.resume_session_id".to_string(), sid.to_string());
                        }
                    }
                }
            }
            #[cfg(feature = "pool-modes")]
            {
                let user = vars.get("user").map(String::as_str).unwrap_or("");
                let database = vars.get("database").map(String::as_str).unwrap_or(user);
                let mut suffix = format!("\0{user}\0{database}");
                if let Some(settings) = Self::startup_settings(&vars) {
                    use std::fmt::Write as _;
                    let _ = write!(suffix, "\0{settings:016x}");
                }
                let _ = session.startup_pool_suffix.set(suffix);
                // Resolve effective per-session reset policy fail-closed from
                // verified tenant > first matching route override > global.
                let tenant_id = session.tenant.get().map(|p| p.id());
                let (rooc, scr) = config.pool_mode.effective_reset_policy(
                    &config.multi_tenancy,
                    database,
                    user,
                    tenant_id,
                );
                session.set_reset_policy(rooc, scr);
            }
            #[cfg(not(feature = "pool-modes"))]
            let _ = config;
        }
        if let Some(min_lsn) = startup_min_lsn {
            session
                .required_min_lsn
                .fetch_max(min_lsn, Ordering::AcqRel);
            session.explicit_min_lsn.store(true, Ordering::Release);
        }
        session.invalidate_journal_identity();
        #[cfg(not(feature = "wasm-plugins"))]
        let _ = state;
        // What plugin hook calls of this session carry (the client's own
        // startup parameters, not a cutover's substitutes).
        #[cfg(feature = "wasm-plugins")]
        if state.plugin_manager.is_some() {
            let identity = session.plugin_identity.read().await.clone();
            let plugin_tenant = session
                .tenant
                .get()
                .map(|p| p.id())
                .or_else(|| state.tenant_slots.configured_tenant_of(client_params));
            let _ = session.plugin_context.set(Self::plugin_session_context(
                client_params,
                identity.as_ref(),
                plugin_tenant,
                &session.client_ip_str,
                &session.session_id_str,
            ));
        }
        Ok(())
    }

    /// Feed the credential-stuffing detector (`[anomaly] auth_*`) one client
    /// authentication outcome: a failure counts toward the burst of its
    /// `(user, client address)`, a success forgets that source. Failures are
    /// the proxy's own SCRAM check, a plugin's Authenticate denial, and the
    /// backend's class-28 refusal of the client's credentials.
    pub(super) fn record_auth_outcome(
        state: &ServerState,
        user: &str,
        session: &ClientSession,
        succeeded: bool,
    ) {
        #[cfg(feature = "anomaly-detection")]
        {
            if !state.anomaly_detector.is_enabled() {
                return;
            }
            let at = if succeeded {
                String::new()
            } else {
                chrono::Utc::now().to_rfc3339()
            };
            if let Some(ev) = state.anomaly_detector.record_auth(
                user,
                &session.client_ip_str,
                succeeded,
                std::time::Instant::now(),
                &at,
            ) {
                tracing::warn!(anomaly = ?ev, "anomaly detected");
            }
        }
        #[cfg(not(feature = "anomaly-detection"))]
        let _ = (state, user, session, succeeded);
    }

    /// Dial `node_addr` and send the startup packet for `params`. A connect
    /// failure demotes the node in-band (a dead backend is detected on the
    /// next connection, not only by the periodic health checker).
    /// Dial a fresh backend stream and send a `StartupMessage` for `protocol_version`.
    pub(super) async fn dial_backend_startup_with_version(
        node_addr: &str,
        protocol_version: u32,
        strip_pq_options: bool,
        params: &HashMap<String, String>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
    ) -> Result<crate::backend::Stream> {
        let mut backend = match Self::connect_backend_stream(node_addr, config, state).await {
            Ok(s) => s,
            Err(e) => {
                Self::note_backend_failure_class(
                    state,
                    node_addr,
                    Self::classify_proxy_error(&e),
                    &e.to_string(),
                );
                return Err(e);
            }
        };
        let startup_bytes =
            Self::build_startup_message_with_version(protocol_version, params, strip_pq_options);
        backend
            .write_all(&startup_bytes)
            .await
            .map_err(|e| ProxyError::Network(format!("Backend startup write error: {}", e)))?;
        Ok(backend)
    }

    #[allow(dead_code)]
    pub(super) async fn dial_backend_startup(
        node_addr: &str,
        params: &HashMap<String, String>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
    ) -> Result<crate::backend::Stream> {
        Self::dial_backend_startup_with_version(
            node_addr,
            crate::protocol::PG_PROTOCOL_V3_0,
            false,
            params,
            config,
            state,
        )
        .await
    }

    /// Authenticate the freshly dialed startup connection: as the proxy when
    /// an auth_file is configured, otherwise by relaying the client's own
    /// exchange.
    #[allow(dead_code)]
    pub(super) async fn authenticate_backend<B: BackendIo>(
        client_stream: &mut ClientStream,
        backend: &mut B,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        login: &mut BackendLogin,
        node_addr: &str,
        error_response_started: &mut bool,
    ) -> Result<()> {
        Self::authenticate_backend_opts(
            client_stream,
            backend,
            session,
            state,
            login,
            node_addr,
            error_response_started,
            None,
            false,
        )
        .await
        .map_err(|e| match e {
            StartupAttemptError::DowngradeToV30(msg) => ProxyError::Auth(msg),
            StartupAttemptError::Fatal(err) => err,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn authenticate_backend_opts<B: BackendIo>(
        client_stream: &mut ClientStream,
        backend: &mut B,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        login: &mut BackendLogin,
        node_addr: &str,
        error_response_started: &mut bool,
        synthetic_negotiate: Option<&[u8]>,
        allow_v30_fallback: bool,
    ) -> std::result::Result<(), StartupAttemptError> {
        match login {
            BackendLogin::Proxy {
                user,
                credential,
                session_credential,
            } => {
                let post_auth = match Self::complete_backend_auth_opts(
                    backend,
                    state.limits.max_pending_bytes,
                    user,
                    credential.as_deref(),
                    allow_v30_fallback,
                )
                .await
                {
                    Ok(frames) => frames,
                    Err(e @ StartupAttemptError::DowngradeToV30(_)) => return Err(e),
                    Err(StartupAttemptError::Fatal(e @ ProxyError::PoolExhausted(_))) => {
                        return Err(StartupAttemptError::Fatal(e));
                    }
                    Err(StartupAttemptError::Fatal(e)) => {
                        Self::note_backend_failure_class(
                            state,
                            node_addr,
                            Self::classify_proxy_error(&e),
                            &e.to_string(),
                        );
                        let err = Self::create_error_response(
                            "08006",
                            &format!("backend authentication failed: {}", e),
                        );
                        *error_response_started = true;
                        let _ = client_stream.write_all(&err).await;
                        return Err(StartupAttemptError::Fatal(e));
                    }
                };
                *session.backend_credential.write().await = session_credential.take();
                Self::note_backend_startup(state, node_addr, &post_auth);
                Self::note_session_backend_startup(session, &post_auth);
                if let Some(cancel_key) = Self::backend_cancel_key_data(&post_auth) {
                    Self::register_cancel_key(state, cancel_key.clone(), session);
                    if session.cancel_key.set(cancel_key.clone()).is_ok() {
                        state.tenant_slots.session_key_relayed_v32(&cancel_key);
                    }
                }
                let forward_hdb = state
                    .metrics
                    .policy
                    .forward_hdb_params
                    .load(Ordering::Relaxed);
                let mut pre_auth_negotiate: Vec<u8> = Vec::new();
                let mut rest_post_auth: Vec<u8> = Vec::with_capacity(post_auth.len());
                let mut at = 0usize;
                while let Some(head) = post_auth.get(at..at + 5) {
                    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
                    let Some(frame) = post_auth.get(at..at + 1 + len) else {
                        break;
                    };
                    if head[0] == b'v' {
                        pre_auth_negotiate.extend_from_slice(frame);
                    } else if forward_hdb || !Self::is_hdb_parameter_status(frame) {
                        rest_post_auth.extend_from_slice(frame);
                    }
                    at += 1 + len;
                }
                if pre_auth_negotiate.is_empty() {
                    if let Some(synth) = synthetic_negotiate {
                        pre_auth_negotiate.extend_from_slice(synth);
                    }
                }
                let mut to_client =
                    Vec::with_capacity(pre_auth_negotiate.len() + 9 + rest_post_auth.len());
                to_client.extend_from_slice(&pre_auth_negotiate);
                to_client.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]); // AuthenticationOk
                to_client.extend_from_slice(&rest_post_auth);
                client_stream.write_all(&to_client).await.map_err(|e| {
                    StartupAttemptError::Fatal(ProxyError::Network(format!(
                        "Client auth write error: {}",
                        e
                    )))
                })?;
                Ok(())
            }
            BackendLogin::Relay => {
                Self::proxy_authentication_opts(
                    client_stream,
                    backend,
                    session,
                    state,
                    node_addr,
                    error_response_started,
                    synthetic_negotiate,
                    allow_v30_fallback,
                )
                .await
            }
        }
    }

    /// One capacity-wait step after a 53300 refusal: close one idle pooled
    /// connection to `node` and sleep a jittered backoff. Returns `false`
    /// (without sleeping) when the backoff would cross `deadline`.
    pub(super) async fn backend_capacity_backoff(
        state: &ServerState,
        node: &str,
        attempt: u32,
        seed: u64,
        deadline: tokio::time::Instant,
    ) -> bool {
        let freed_idle = Self::release_idle_capacity(state, node);
        let pause = Self::reconnect_backoff(attempt, seed);
        if tokio::time::Instant::now() + pause >= deadline {
            return false;
        }
        state
            .metrics
            .backend_capacity_waits
            .fetch_add(1, Ordering::Relaxed);
        tracing::debug!(%node, attempt, freed_idle, "backend at max_connections; retrying");
        tokio::time::sleep(pause).await;
        true
    }

    /// Close one idle pooled connection to `node`, returning whether one
    /// was parked. Without the pool there is nothing to release.
    pub(super) fn release_idle_capacity(state: &ServerState, node: &str) -> bool {
        #[cfg(feature = "pool-modes")]
        if let Some(pool) = state.backend_pool.as_ref() {
            return pool.evict_one_idle_for_node(node);
        }
        #[cfg(not(feature = "pool-modes"))]
        let _ = (state, node);
        false
    }

    /// `(SQLSTATE, message)` of a complete backend `ErrorResponse` frame
    /// (tag and length included).
    pub(super) fn error_response_fields(frame: &[u8]) -> (String, String) {
        let parsed = frame
            .get(5..)
            .map(BytesMut::from)
            .and_then(|payload| ErrorResponse::parse(payload).ok());
        match parsed {
            Some(e) => (
                e.code().unwrap_or("").to_string(),
                e.message().unwrap_or("backend error").to_string(),
            ),
            None => (String::new(), "malformed backend error".to_string()),
        }
    }

    /// Build PostgreSQL startup message with explicit protocol version.
    pub(super) fn build_startup_message_with_version(
        protocol_version: u32,
        params: &HashMap<String, String>,
        strip_pq_options: bool,
    ) -> Vec<u8> {
        let mut payload = BytesMut::new();

        payload.put_u32(protocol_version);

        // Parameters
        let has_lower_options = params.contains_key("options");
        for (key, value) in params {
            if strip_pq_options && key.starts_with("_pq_.") {
                continue;
            }
            if key != "options" && key.eq_ignore_ascii_case("options") && has_lower_options {
                continue;
            }
            let wire_key = if key.eq_ignore_ascii_case("options") {
                "options"
            } else {
                key.as_str()
            };
            payload.extend_from_slice(wire_key.as_bytes());
            payload.put_u8(0);
            payload.extend_from_slice(value.as_bytes());
            payload.put_u8(0);
        }
        payload.put_u8(0); // Terminator

        // Build complete message with length prefix
        let mut msg = BytesMut::new();
        msg.put_u32((payload.len() + 4) as u32);
        msg.extend_from_slice(&payload);

        msg.to_vec()
    }

    /// Build PostgreSQL startup message (protocol 3.0).
    pub(super) fn build_startup_message(params: &HashMap<String, String>) -> Vec<u8> {
        Self::build_startup_message_with_version(crate::protocol::PG_PROTOCOL_V3_0, params, false)
    }

    // The operational limits/timeouts that were compiled-in `const`s here are
    // now tunable via the `[limits]` config section (`crate::config::LimitsToml`),
    // resolved once at startup into `ServerState::limits` (`ResolvedLimits`).
    // Defaults are byte-for-byte the prior constants; see that struct.

    /// Proxy authentication messages between client and backend.
    #[allow(dead_code)]
    pub(super) async fn proxy_authentication<B: BackendIo>(
        client_stream: &mut ClientStream,
        backend_stream: &mut B,
        session: &ClientSession,
        state: &Arc<ServerState>,
        node_addr: &str,
        error_response_started: &mut bool,
    ) -> Result<()> {
        Self::proxy_authentication_opts(
            client_stream,
            backend_stream,
            session,
            state,
            node_addr,
            error_response_started,
            None,
            false,
        )
        .await
        .map_err(|e| match e {
            StartupAttemptError::DowngradeToV30(msg) => ProxyError::Auth(msg),
            StartupAttemptError::Fatal(err) => err,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn proxy_authentication_opts<B: BackendIo>(
        client_stream: &mut ClientStream,
        backend_stream: &mut B,
        session: &ClientSession,
        state: &Arc<ServerState>,
        node_addr: &str,
        error_response_started: &mut bool,
        synthetic_negotiate: Option<&[u8]>,
        allow_v30_fallback: bool,
    ) -> std::result::Result<(), StartupAttemptError> {
        let mut backend_buffer = BytesMut::with_capacity(4096);
        let mut cbuf = vec![0u8; 4096];
        let mut bbuf = vec![0u8; 4096];
        let deadline = tokio::time::Instant::now() + state.limits.startup_timeout;
        let mut relayed_any = false;
        let mut pending_negotiate = synthetic_negotiate.map(|b| b.to_vec());
        let forward_hdb = state
            .metrics
            .policy
            .forward_hdb_params
            .load(Ordering::Relaxed);

        loop {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(StartupAttemptError::Fatal(ProxyError::Auth(
                        "authentication timed out".to_string(),
                    )));
                }
                r = backend_stream.read(&mut bbuf) => {
                    let n = r.map_err(|e| {
                        StartupAttemptError::Fatal(ProxyError::Network(format!("Backend auth read error: {}", e)))
                    })?;
                    if n == 0 {
                        return Err(StartupAttemptError::Fatal(ProxyError::Connection(
                            "Backend closed during auth".to_string(),
                        )));
                    }
                    backend_buffer.extend_from_slice(&bbuf[..n]);

                    let mut relay: Vec<u8> = Vec::with_capacity(n);
                    let mut outcome: Option<std::result::Result<(), StartupAttemptError>> = None;
                    loop {
                        if backend_buffer.len() < 5 {
                            break;
                        }
                        let len = u32::from_be_bytes([
                            backend_buffer[1],
                            backend_buffer[2],
                            backend_buffer[3],
                            backend_buffer[4],
                        ]) as usize;
                        if len < 4 {
                            break;
                        }
                        validate_backend_frame_len(len, state.limits.max_pending_bytes)
                            .map_err(StartupAttemptError::Fatal)?;
                        if backend_buffer.len() < len + 1 {
                            break;
                        }
                        let tag = backend_buffer[0];
                        let frame = backend_buffer.split_to(len + 1);
                        if tag == b'E' {
                            let (code, message) = Self::error_response_fields(&frame);
                            if !relayed_any
                                && relay.is_empty()
                                && code == SQLSTATE_TOO_MANY_CONNECTIONS
                            {
                                return Err(StartupAttemptError::Fatal(ProxyError::PoolExhausted(format!(
                                    "backend {node_addr} {FULL_SERVER_MARKER} ({code}): {message}"
                                ))));
                            }
                            if allow_v30_fallback
                                && !relayed_any
                                && relay.is_empty()
                                && code == "0A000"
                            {
                                return Err(StartupAttemptError::DowngradeToV30(format!(
                                    "{}: {}",
                                    code, message
                                )));
                            }
                            if let Some(synth) = pending_negotiate.take() {
                                relay.extend_from_slice(&synth);
                            }
                            relay.extend_from_slice(&frame);
                            outcome = Some(Err(StartupAttemptError::Fatal(if code.starts_with("28") {
                                ProxyError::Auth(format!("{}: {}", code, message))
                            } else {
                                ProxyError::Connection(format!(
                                    "backend refused the session ({}): {}",
                                    code, message
                                ))
                            })));
                            break;
                        }
                        if let Some(synth) = pending_negotiate.take() {
                            if tag != b'v' {
                                relay.extend_from_slice(&synth);
                            }
                        }
                        match tag {
                            b'K' if frame.len() >= 13 => {
                                relay.extend_from_slice(&frame);
                                if let Some(cancel_key) =
                                    crate::protocol::CancelKeyData::parse_backend_key_data(&frame[5..])
                                {
                                    Self::register_cancel_key(state, cancel_key.clone(), session);
                                    if session.cancel_key.set(cancel_key.clone()).is_ok() {
                                        state.tenant_slots.session_key_relayed_v32(&cancel_key);
                                    }
                                }
                            }
                            b'S' => {
                                Self::note_parameter_status(state, node_addr, &frame);
                                Self::note_session_parameter_status(session, &frame);
                                if forward_hdb || !Self::is_hdb_parameter_status(&frame) {
                                    relay.extend_from_slice(&frame);
                                }
                            }
                            b'Z' => {
                                relay.extend_from_slice(&frame);
                                outcome = Some(Ok(()));
                                break;
                            }
                            _ => relay.extend_from_slice(&frame),
                        }
                    }
                    if !relay.is_empty() {
                        if matches!(outcome, Some(Err(_))) {
                            *error_response_started = true;
                        }
                        client_stream
                            .write_all(&relay)
                            .await
                            .map_err(|e| StartupAttemptError::Fatal(ProxyError::client_error(format!("Client auth write error: {}", e))))?;
                        relayed_any = true;
                    }
                    if let Some(result) = outcome {
                        return result;
                    }
                }
                r = client_stream.read(&mut cbuf) => {
                    let n = r.map_err(|e| {
                        StartupAttemptError::Fatal(ProxyError::client_error(format!("Client auth read error: {}", e)))
                    })?;
                    if n == 0 {
                        return Err(StartupAttemptError::Fatal(ProxyError::Connection(
                            "Client closed during auth".to_string(),
                        )));
                    }
                    backend_stream
                        .write_all(&cbuf[..n])
                        .await
                        .map_err(|e| {
                            StartupAttemptError::Fatal(ProxyError::Network(format!("Backend password write error: {}", e)))
                        })?;
                }
            }
        }
    }

    /// Complete backend authentication by reading until ReadyForQuery
    /// This is used when switching backends - we don't forward auth to client.
    /// `max_frame_len` bounds a single declared backend frame length (reuses
    /// `state.limits.max_pending_bytes`; see [`validate_backend_frame_len`]).
    /// Drive a freshly dialed backend connection (startup already sent) to
    /// `ReadyForQuery`, answering its authentication challenges with
    /// `credential` when it has any: SCRAM-SHA-256 (the RFC-5802 client in
    /// `backend::auth`), MD5 and cleartext password. Without a credential
    /// only a non-challenging (trust) backend can be completed — a challenge
    /// then fails fast with `ProxyError::Auth` instead of timing out. A server
    /// that does not answer in time, or answers that it cannot take logins now
    /// (57P03 while it starts), fails with `ProxyError::Connection`.
    ///
    /// Returns the post-authentication frames the backend sent (ParameterStatus,
    /// BackendKeyData, ReadyForQuery — every frame except the `R` auth
    /// requests) so a caller that is the client's auth boundary can forward
    /// them after its own synthesized `AuthenticationOk`.
    pub(super) async fn complete_backend_auth<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        max_frame_len: usize,
        user: &str,
        credential: Option<&str>,
    ) -> Result<Vec<u8>> {
        Self::complete_backend_auth_opts(backend, max_frame_len, user, credential, false)
            .await
            .map_err(|e| match e {
                StartupAttemptError::DowngradeToV30(msg) => ProxyError::Auth(msg),
                StartupAttemptError::Fatal(err) => err,
            })
    }

    pub(super) async fn complete_backend_auth_opts<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        max_frame_len: usize,
        user: &str,
        credential: Option<&str>,
        allow_v30_fallback: bool,
    ) -> std::result::Result<Vec<u8>, StartupAttemptError> {
        let mut buffer = BytesMut::with_capacity(4096);
        let mut forward: Vec<u8> = Vec::with_capacity(512);
        let mut scram: Option<crate::backend::auth::Scram> = None;
        let timeout = Duration::from_secs(10);
        let start = std::time::Instant::now();

        loop {
            if start.elapsed() > timeout {
                return Err(StartupAttemptError::Fatal(ProxyError::Connection(
                    "Backend authentication timeout".to_string(),
                )));
            }

            buffer.reserve(4096);
            let n = tokio::time::timeout(Duration::from_secs(5), backend.read_buf(&mut buffer))
                .await
                .map_err(|_| {
                    StartupAttemptError::Fatal(ProxyError::Connection(
                        "Read timeout during backend auth".to_string(),
                    ))
                })?
                .map_err(|e| {
                    StartupAttemptError::Fatal(ProxyError::Network(format!(
                        "Backend auth read error: {}",
                        e
                    )))
                })?;

            if n == 0 {
                return Err(StartupAttemptError::Fatal(ProxyError::Connection(
                    "Backend closed during auth".to_string(),
                )));
            }

            loop {
                if buffer.len() < 5 {
                    break;
                }
                let len = u32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]) as usize;
                if len < 4 {
                    break;
                }
                validate_backend_frame_len(len, max_frame_len)
                    .map_err(StartupAttemptError::Fatal)?;
                if buffer.len() < len + 1 {
                    break;
                }
                let tag = buffer[0];
                let frame = buffer.split_to(len + 1);
                match tag {
                    b'Z' => {
                        forward.extend_from_slice(&frame);
                        return Ok(forward);
                    }
                    b'E' => {
                        let payload = BytesMut::from(&frame[5..]);
                        let parsed = ErrorResponse::parse(payload).ok();
                        let code = parsed.as_ref().and_then(|e| e.code()).unwrap_or("");
                        let err = parsed
                            .as_ref()
                            .map(|e| e.message().unwrap_or("Unknown error").to_string())
                            .unwrap_or_else(|| "authentication failed".to_string());
                        if code == SQLSTATE_TOO_MANY_CONNECTIONS {
                            return Err(StartupAttemptError::Fatal(ProxyError::PoolExhausted(
                                format!("backend {FULL_SERVER_MARKER} ({code}): {err}"),
                            )));
                        }
                        if allow_v30_fallback && code == "0A000" {
                            return Err(StartupAttemptError::DowngradeToV30(format!(
                                "{}: {}",
                                code, err
                            )));
                        }
                        return Err(StartupAttemptError::Fatal(if server_refuses_logins(code) {
                            ProxyError::Connection(format!("{err} ({code})"))
                        } else {
                            ProxyError::Auth(format!("{LOGIN_REFUSED_MARKER} ({code}): {err}"))
                        }));
                    }
                    b'R' if frame.len() >= 9 => {
                        let kind = u32::from_be_bytes([frame[5], frame[6], frame[7], frame[8]]);
                        let body = &frame[9..];
                        let reply: Option<Vec<u8>> = match kind {
                            0 => None,
                            3 | 5 | 10 | 11 | 12 => {
                                let Some(password) = credential else {
                                    return Err(StartupAttemptError::Fatal(ProxyError::Auth(
                                        format!(
                                            "backend requires authentication (type {}) for user '{}' but {NO_CREDENTIAL_MARKER}: pass-through auth cannot open a fresh backend connection — configure [auth] mode = \"scram\" with a plaintext auth_file entry, or a trust backend",
                                            kind, user
                                        ),
                                    )));
                                };
                                match kind {
                                    3 => {
                                        let mut p = password.as_bytes().to_vec();
                                        p.push(0);
                                        Some(p)
                                    }
                                    5 => {
                                        if body.len() < 4 {
                                            return Err(StartupAttemptError::Fatal(
                                                ProxyError::Auth(
                                                    "malformed MD5 challenge".to_string(),
                                                ),
                                            ));
                                        }
                                        let salt = [body[0], body[1], body[2], body[3]];
                                        Some(crate::backend::auth::md5_password_response(
                                            user, password, &salt,
                                        ))
                                    }
                                    10 => {
                                        let offered =
                                            body.split(|&b| b == 0).any(|m| m == b"SCRAM-SHA-256");
                                        if !offered {
                                            return Err(StartupAttemptError::Fatal(
                                                ProxyError::Auth(format!(
                                                    "{LOGIN_EXCHANGE_MARKER}: it offers no \
                                                     SCRAM-SHA-256 SASL mechanism"
                                                )),
                                            ));
                                        }
                                        let (client, first) =
                                            crate::backend::auth::Scram::client_first(
                                                Self::random_nonce(),
                                            );
                                        scram = Some(client);
                                        Some(first.0)
                                    }
                                    11 => {
                                        let Some(client) = scram.as_mut() else {
                                            return Err(StartupAttemptError::Fatal(
                                                ProxyError::Auth(
                                                    "SASLContinue before SASL start".to_string(),
                                                ),
                                            ));
                                        };
                                        Some(
                                            client
                                                .client_final(body, password)
                                                .map_err(|e| {
                                                    StartupAttemptError::Fatal(ProxyError::Auth(
                                                        format!(
                                                            "{LOGIN_EXCHANGE_MARKER}: SCRAM: {e}"
                                                        ),
                                                    ))
                                                })?
                                                .0,
                                        )
                                    }
                                    _ => {
                                        let Some(client) = scram.as_ref() else {
                                            return Err(StartupAttemptError::Fatal(
                                                ProxyError::Auth(
                                                    "SASLFinal before SASL start".to_string(),
                                                ),
                                            ));
                                        };
                                        client.verify_server(body).map_err(|e| {
                                            StartupAttemptError::Fatal(ProxyError::Auth(format!(
                                                "{LOGIN_EXCHANGE_MARKER}: SCRAM: {e}"
                                            )))
                                        })?;
                                        None
                                    }
                                }
                            }
                            other => {
                                return Err(StartupAttemptError::Fatal(ProxyError::Auth(format!(
                                    "{LOGIN_EXCHANGE_MARKER}: it asks for the unsupported \
                                     authentication method {other}"
                                ))));
                            }
                        };
                        if let Some(payload) = reply {
                            let mut msg = Vec::with_capacity(payload.len() + 5);
                            msg.push(b'p');
                            msg.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
                            msg.extend_from_slice(&payload);
                            backend.write_all(&msg).await.map_err(|e| {
                                StartupAttemptError::Fatal(ProxyError::Network(format!(
                                    "Backend auth write error: {}",
                                    e
                                )))
                            })?;
                        }
                    }
                    _ => forward.extend_from_slice(&frame),
                }
            }
        }
    }
}
