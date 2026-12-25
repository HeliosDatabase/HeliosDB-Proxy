//! `[auth]` zero-trust identity modes (`jwt`, `oauth`, `api_key`, `ldap`, `cert`)
//! across PG-wire (`handle_client`), post-auth W07 tenancy (`from_claim`,
//! `verify`, `rewrite_startup`, pre-auth tenant-slot DoS immunity), W02
//! `pool_topup`, journal/analytics user attribution, single-IP username-spray
//! `AuthBurst` detection (`PX-W04`), `use_proxy_auth` on HTTP/GraphQL/MCP
//! gateways, and admin `/metrics`, `/metrics/prometheus`, and `/api/stats`.

use super::*;
use crate::auth::jwt::test_keys;
use crate::config::{
    AuthApiKeysToml, AuthCertToml, AuthJwtToml, AuthMode, AuthOAuthToml, CertIdentity, RoleMapRule,
    TenantBinding,
};
use std::sync::Mutex as StdMutex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

fn wire_frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn auth_request(code: u32, body: &[u8]) -> Vec<u8> {
    let mut payload = code.to_be_bytes().to_vec();
    payload.extend_from_slice(body);
    wire_frame(b'R', &payload)
}

async fn finish<T>(task: tokio::task::JoinHandle<T>) -> T {
    tokio::time::timeout(TEST_TIMEOUT, task)
        .await
        .expect("handler timed out")
        .expect("handler panicked")
}

async fn read_frame<S: AsyncRead + Unpin>(stream: &mut S) -> Vec<u8> {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.expect("frame header");
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        assert!(len >= 4, "invalid frame length {len}");
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.expect("frame body");
        let mut full = hdr.to_vec();
        full.extend_from_slice(&body);
        full
    })
    .await
    .expect("read_frame timed out")
}

async fn through_eof<S: AsyncRead + Unpin>(stream: &mut S) -> Vec<u8> {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut out = Vec::new();
        let mut chunk = [0u8; 512];
        loop {
            match stream.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => out.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => break,
                Err(e) => panic!("through_eof read error: {e}"),
            }
        }
        out
    })
    .await
    .expect("through_eof timed out")
}

fn assert_single_error(bytes: &[u8], code: &str) {
    assert!(bytes.len() >= 5, "expected ErrorResponse, got {bytes:?}");
    assert_eq!(bytes[0], b'E', "expected 'E' tag, got {bytes:?}");
    let len = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
    assert_eq!(
        bytes.len(),
        len + 1,
        "expected a single ErrorResponse frame before EOF, got {bytes:?}"
    );
    let needle = format!("C{code}\0");
    assert!(
        bytes[5..]
            .windows(needle.len())
            .any(|w| w == needle.as_bytes()),
        "expected SQLSTATE {code} in {:?}",
        String::from_utf8_lossy(&bytes[5..])
    );
}

/// Secret used to sign HS256 test tokens (RFC 7518 >= 32 bytes).
const SECRET: &str = "0123456789abcdef0123456789abcdef";
/// Primary mapped backend role and password in `auth_file`.
const ROLE: &str = "app_rw";
const ROLE_PASSWORD: &str = "rw-secret";
const OTHER_ROLE: &str = "other_role";
const OTHER_PASSWORD: &str = "other-secret";

/// One backend login observed by [`RoleBackend`].
#[derive(Debug, Clone, PartialEq)]
struct Login {
    user: String,
    database: Option<String>,
    password: String,
}

/// Fake PostgreSQL backend that demands CleartextPassword, accepts configured
/// `(user, password)` pairs, and answers every simple/extended query with a
/// valid 1-row `(id = "1")` result set so PG-wire, HTTP `/sql`, GraphQL, and
/// MCP `query` all succeed end-to-end.
struct RoleBackend {
    addr: SocketAddr,
    logins: Arc<StdMutex<Vec<Login>>>,
    queries: Arc<StdMutex<Vec<String>>>,
}

impl RoleBackend {
    async fn start() -> Self {
        Self::start_with_roles(vec![
            (ROLE.to_string(), ROLE_PASSWORD.to_string()),
            (OTHER_ROLE.to_string(), OTHER_PASSWORD.to_string()),
        ])
        .await
    }

    async fn start_for(user: &'static str, password: &'static str) -> Self {
        Self::start_with_roles(vec![(user.to_string(), password.to_string())]).await
    }

    async fn start_with_roles(roles: Vec<(String, String)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let logins = Arc::new(StdMutex::new(Vec::new()));
        let queries = Arc::new(StdMutex::new(Vec::new()));
        let roles = Arc::new(roles);
        let (seen, ran) = (logins.clone(), queries.clone());
        tokio::spawn(async move {
            let mut pid = 100u32;
            while let Ok((stream, _)) = listener.accept().await {
                pid += 1;
                tokio::spawn(Self::serve(
                    stream,
                    pid,
                    roles.clone(),
                    seen.clone(),
                    ran.clone(),
                ));
            }
        });
        Self {
            addr,
            logins,
            queries,
        }
    }

    async fn serve(
        mut stream: TcpStream,
        pid: u32,
        roles: Arc<Vec<(String, String)>>,
        logins: Arc<StdMutex<Vec<Login>>>,
        queries: Arc<StdMutex<Vec<String>>>,
    ) {
        let Ok(length) = stream.read_u32().await else {
            return;
        };
        let mut body = vec![0; length as usize - 4];
        if stream.read_exact(&mut body).await.is_err() {
            return;
        }
        let mut fields = body[4..]
            .split(|b| *b == 0)
            .map(|f| String::from_utf8_lossy(f).into_owned());
        let mut params = HashMap::new();
        while let (Some(k), Some(v)) = (fields.next(), fields.next()) {
            if k.is_empty() {
                break;
            }
            params.insert(k, v);
        }
        if stream.write_all(&auth_request(3, b"")).await.is_err() {
            return;
        }
        let frame = read_frame(&mut stream).await;
        if frame.first() != Some(&b'p') || frame.len() < 6 {
            return;
        }
        let password = String::from_utf8_lossy(&frame[5..frame.len() - 1]).into_owned();
        let login = Login {
            user: params.get("user").cloned().unwrap_or_default(),
            database: params.get("database").cloned(),
            password,
        };
        let accepted = roles
            .iter()
            .any(|(u, p)| *u == login.user && *p == login.password);
        logins.lock().unwrap().push(login);
        if !accepted {
            let _ = stream
                .write_all(&wire_frame(
                    b'E',
                    b"SFATAL\0VFATAL\0C28P01\0Mpassword authentication failed\0\0",
                ))
                .await;
            return;
        }
        let mut ok = auth_request(0, b"");
        ok.extend(wire_frame(b'S', b"server_version\x0018.4\0"));
        let mut key = pid.to_be_bytes().to_vec();
        key.extend_from_slice(&7u32.to_be_bytes());
        ok.extend(wire_frame(b'K', &key));
        ok.extend(wire_frame(b'Z', b"I"));
        if stream.write_all(&ok).await.is_err() {
            return;
        }
        let mut in_tx = false;
        // The text of the last `Parse`, run by the next `Sync`.
        let mut parsed: Option<String> = None;
        loop {
            let mut header = [0u8; 5];
            if stream.read_exact(&mut header).await.is_err() {
                return;
            }
            let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            let mut payload = vec![0; len - 4];
            if stream.read_exact(&mut payload).await.is_err() {
                return;
            }
            match header[0] {
                b'P' => {
                    let text = payload.split(|&b| b == 0).nth(1).unwrap_or_default();
                    parsed = Some(String::from_utf8_lossy(text).into_owned());
                }
                b'S' if parsed.is_none() => {}
                b'Q' | b'S' => {
                    let sql = parsed.take().unwrap_or_else(|| {
                        String::from_utf8_lossy(&payload[..payload.len() - 1]).into_owned()
                    });
                    let upper = sql.trim().to_ascii_uppercase();
                    queries.lock().unwrap().push(sql);
                    let mut reply = Vec::new();
                    if upper.starts_with("BEGIN") {
                        in_tx = true;
                        reply.extend(wire_frame(b'C', b"BEGIN\0"));
                    } else if upper.starts_with("COMMIT") {
                        in_tx = false;
                        reply.extend(wire_frame(b'C', b"COMMIT\0"));
                    } else if upper.starts_with("ROLLBACK") {
                        in_tx = false;
                        reply.extend(wire_frame(b'C', b"ROLLBACK\0"));
                    } else if upper.starts_with("SET ") {
                        reply.extend(wire_frame(b'C', b"SET\0"));
                    } else if upper.starts_with("INSERT ") {
                        reply.extend(wire_frame(b'C', b"INSERT 0 1\0"));
                    } else {
                        // RowDescription(1 col: "id" text OID 25) + DataRow("1") + CommandComplete
                        let mut rd = 1u16.to_be_bytes().to_vec();
                        rd.extend_from_slice(b"id\0");
                        rd.extend_from_slice(&0i32.to_be_bytes()); // table oid
                        rd.extend_from_slice(&0i16.to_be_bytes()); // col attr
                        rd.extend_from_slice(&25u32.to_be_bytes()); // text oid
                        rd.extend_from_slice(&(-1i16).to_be_bytes()); // typlen
                        rd.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
                        rd.extend_from_slice(&0i16.to_be_bytes()); // format text
                        reply.extend(wire_frame(b'T', &rd));
                        let mut dr = 1u16.to_be_bytes().to_vec();
                        dr.extend_from_slice(&1i32.to_be_bytes());
                        dr.extend_from_slice(b"1");
                        reply.extend(wire_frame(b'D', &dr));
                        reply.extend(wire_frame(b'C', b"SELECT 1\0"));
                    }
                    reply.extend(wire_frame(b'Z', if in_tx { b"T" } else { b"I" }));
                    if stream.write_all(&reply).await.is_err() {
                        return;
                    }
                }
                b'X' => return,
                _ => {}
            }
        }
    }

    fn logins(&self) -> Vec<Login> {
        self.logins.lock().unwrap().clone()
    }

    fn queries(&self) -> Vec<String> {
        self.queries.lock().unwrap().clone()
    }
}

fn rule(role: &str) -> RoleMapRule {
    RoleMapRule {
        role: role.to_string(),
        group: None,
        claim: None,
        value: None,
        scope: None,
        email_domain: None,
        tenant: None,
        user: None,
    }
}

fn write_temp(dir: &tempfile::TempDir, name: &str, text: &str) -> String {
    let path = dir.path().join(name);
    std::fs::write(&path, text).unwrap();
    path.to_string_lossy().into_owned()
}

fn fixture(name: &str) -> String {
    format!("{}/tests/fixtures/tls/{}", env!("CARGO_MANIFEST_DIR"), name)
}

fn auth_config(backend: SocketAddr, dir: &tempfile::TempDir, mode: AuthMode) -> ProxyConfig {
    let mut config = test_config();
    config.nodes.clear();
    config.add_node(&backend.to_string(), "primary").unwrap();
    config.pool.acquire_timeout_secs = 1;
    config.limits.startup_timeout_secs = 5;
    config.auth.mode = mode;
    config.auth.require_tls = false;
    config.auth.provider_timeout_ms = 1000;
    config.auth.auth_file = Some(write_temp(
        dir,
        "roles",
        &format!("{ROLE}:{ROLE_PASSWORD}\n{OTHER_ROLE}:{OTHER_PASSWORD}\n"),
    ));
    config.auth.role_map = vec![rule(ROLE)];
    config
}

fn jwt_config(backend: SocketAddr, dir: &tempfile::TempDir) -> ProxyConfig {
    let mut config = auth_config(backend, dir, AuthMode::Jwt);
    config.auth.jwt = Some(AuthJwtToml {
        algorithms: vec!["HS256".to_string()],
        hs256_secret_file: Some(write_temp(dir, "jwt-secret", &format!("{SECRET}\n"))),
        ..Default::default()
    });
    config
}

fn token(claims: &str) -> String {
    test_keys::hs_token("HS256", SECRET.as_bytes(), None, claims)
}

fn startup_with(params: &[(&str, &str)]) -> Vec<u8> {
    let mut body = Vec::new();
    for (k, v) in params {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut out = ((8 + body.len()) as u32).to_be_bytes().to_vec();
    out.extend_from_slice(&196608u32.to_be_bytes());
    out.extend_from_slice(&body);
    out
}

fn password(secret: &str) -> Vec<u8> {
    let mut body = secret.as_bytes().to_vec();
    body.push(0);
    wire_frame(b'p', &body)
}

async fn connect_from(
    state: &Arc<ServerState>,
    server: &ProxyServer,
    config: &ProxyConfig,
    peer_override: Option<SocketAddr>,
) -> (TcpStream, tokio::task::JoinHandle<Result<()>>) {
    let (proxy, client) = pair().await;
    let peer = peer_override.unwrap_or_else(|| proxy.peer_addr().unwrap());
    let task = tokio::spawn(ProxyServer::handle_client(
        proxy,
        peer,
        state.clone(),
        Arc::new(config.clone()),
        server.shutdown_tx.clone(),
    ));
    (client, task)
}

async fn connect(
    state: &Arc<ServerState>,
    server: &ProxyServer,
    config: &ProxyConfig,
) -> (TcpStream, tokio::task::JoinHandle<Result<()>>) {
    connect_from(state, server, config, None).await
}

async fn read_startup_success<S: AsyncRead + Unpin>(stream: &mut S) {
    assert_eq!(read_frame(stream).await, auth_request(0, b""));
    assert_eq!(read_frame(stream).await[0], b'S');
    assert_eq!(read_frame(stream).await[0], b'K');
    assert_eq!(read_frame(stream).await, wire_frame(b'Z', b"I"));
}

async fn read_simple_query_reply<S: AsyncRead + Unpin>(stream: &mut S) {
    loop {
        let frame = read_frame(stream).await;
        if frame[0] == b'Z' {
            break;
        }
    }
}

async fn terminate<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    handler: tokio::task::JoinHandle<Result<()>>,
) {
    stream.write_all(&wire_frame(b'X', b"")).await.unwrap();
    let _ = through_eof(&mut stream).await;
    finish(handler).await.unwrap();
}

async fn terminate_tls(
    mut stream: tokio_rustls::client::TlsStream<TcpStream>,
    handler: tokio::task::JoinHandle<Result<()>>,
) {
    stream.write_all(&wire_frame(b'X', b"")).await.unwrap();
    let mut rest = Vec::new();
    match tokio::time::timeout(TEST_TIMEOUT, stream.read_to_end(&mut rest))
        .await
        .expect("the proxy closes the session after Terminate")
    {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {}
        Err(e) => panic!("reading to the end of the TLS session: {e}"),
    }
    assert!(rest.is_empty(), "nothing follows Terminate: {rest:?}");
    finish(handler).await.unwrap();
}

fn assert_fatal(bytes: &[u8], code: &str) {
    assert_single_error(bytes, code);
    assert!(
        bytes.windows(7).any(|w| w == b"SFATAL\0"),
        "the refusal must be FATAL: {bytes:?}"
    );
}

async fn tls_client(
    mut tcp: TcpStream,
    client: Option<(&str, &str)>,
) -> tokio_rustls::client::TlsStream<TcpStream> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(&std::fs::read(fixture("ca.pem")).unwrap()).unwrap())
        .unwrap();
    let builder = rustls::ClientConfig::builder_with_provider(crate::backend::tls::ring_provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let config = match client {
        Some((cert, key)) => {
            let chain =
                vec![
                    CertificateDer::from_pem_slice(&std::fs::read(fixture(cert)).unwrap()).unwrap(),
                ];
            let key = PrivateKeyDer::from_pem_slice(&std::fs::read(fixture(key)).unwrap()).unwrap();
            builder.with_client_auth_cert(chain, key).unwrap()
        }
        None => builder.with_no_client_auth(),
    };
    tcp.write_all(&[0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f])
        .await
        .unwrap();
    assert_eq!(tcp.read_u8().await.unwrap(), b'S');
    tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap()
}

fn with_tls(mut config: ProxyConfig, client_ca: Option<&str>) -> ProxyConfig {
    config.tls = Some(crate::config::TlsConfig {
        enabled: true,
        cert_path: fixture("server-ec.pem"),
        key_path: fixture("server-ec.pkcs8.pem"),
        ca_path: client_ca.map(fixture),
        require_client_cert: client_ca.is_some(),
        ..Default::default()
    });
    config
}

async fn login_with(
    server: &ProxyServer,
    config: &ProxyConfig,
    params: &[(&str, &str)],
    secret: &str,
) -> (Vec<u8>, TcpStream, tokio::task::JoinHandle<Result<()>>) {
    let (mut client, handler) = connect(&server.state, server, config).await;
    client.write_all(&startup_with(params)).await.unwrap();
    assert_eq!(read_frame(&mut client).await, auth_request(3, b""));
    client.write_all(&password(secret)).await.unwrap();
    let first = read_frame(&mut client).await;
    (first, client, handler)
}

async fn assert_refused_login(
    server: &ProxyServer,
    config: &ProxyConfig,
    params: &[(&str, &str)],
    secret: &str,
    code: &str,
) {
    let (first, mut client, handler) = login_with(server, config, params, secret).await;
    let mut received = first;
    received.extend(through_eof(&mut client).await);
    finish(handler).await.unwrap();
    assert_fatal(&received, code);
}

#[tokio::test]
async fn a_valid_jwt_logs_in_as_mapped_role_and_attributes_journal_and_analytics_to_principal() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let mut config = jwt_config(backend.addr, &dir);
    config.tr_enabled = true;
    #[cfg(feature = "query-analytics")]
    {
        config.analytics.enabled = true;
        config.analytics.slow_query_ms = 0;
    }
    let server = ProxyServer::new(config.clone()).unwrap();
    let (mut client, handler) = connect(&server.state, &server, &config).await;
    client
        .write_all(&startup_with(&[("user", "alice"), ("database", "appdb")]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut client).await, auth_request(3, b""));
    client
        .write_all(&password(&token(&test_keys::claims(""))))
        .await
        .unwrap();
    read_startup_success(&mut client).await;
    assert_eq!(
        backend.logins(),
        [Login {
            user: ROLE.to_string(),
            database: Some("appdb".to_string()),
            password: ROLE_PASSWORD.to_string(),
        }]
    );

    // Run a write transaction + a read so both transaction_journal and analytics
    // record the verified principal ("alice") rather than the mapped role ("app_rw").
    for sql in [
        "BEGIN\0",
        "INSERT INTO items VALUES (1)\0",
        "COMMIT\0",
        "SELECT 1\0",
    ] {
        client
            .write_all(&wire_frame(b'Q', sql.as_bytes()))
            .await
            .unwrap();
        read_simple_query_reply(&mut client).await;
    }

    let session = server
        .state
        .sessions
        .iter()
        .next()
        .map(|s| s.value().clone())
        .expect("the session is registered");
    assert_eq!(
        session
            .variables
            .read()
            .await
            .get("user")
            .map(String::as_str),
        Some(ROLE)
    );
    assert_eq!(session.verified_user_id(), Some("alice"));
    #[cfg(feature = "rate-limiting")]
    assert_eq!(
        session.rate_limit_key.get().map(|k| k.key().clone()),
        Some(crate::rate_limit::LimiterKey::User("alice".to_string()))
    );
    #[cfg(feature = "wasm-plugins")]
    {
        let identity = session.plugin_identity.read().await.clone().unwrap();
        assert_eq!(identity.username, "alice");
        assert_eq!(
            identity.claims.get("backend_role").map(String::as_str),
            Some(ROLE)
        );
    }

    let committed = server.state.transaction_journal.committed_after(0).await;
    assert_eq!(committed.len(), 1);
    assert_eq!(
        committed[0].source.user, "alice",
        "journal must attribute transaction to verified principal, not shared backend role"
    );
    #[cfg(feature = "query-analytics")]
    {
        let analytics = server.state.analytics.as_ref().unwrap();
        analytics.flush().await;
        let slow = analytics.slow_queries(10);
        assert!(
            slow.iter().any(|s| s.user == "alice"),
            "analytics must record verified user 'alice', got {slow:?}"
        );
        assert!(
            !slow.iter().any(|s| s.user == ROLE),
            "analytics must not attribute to shared backend role, got {slow:?}"
        );
    }

    terminate(client, handler).await;
    assert_eq!(
        server
            .state
            .metrics
            .policy
            .auth
            .succeeded
            .load(Ordering::Relaxed),
        1
    );

    // Without an explicit database, startup preserves the client's implied database ("alice").
    let (mut client, handler) = connect(&server.state, &server, &config).await;
    client
        .write_all(&startup_with(&[("user", "alice")]))
        .await
        .unwrap();
    read_frame(&mut client).await;
    client
        .write_all(&password(&token(&test_keys::claims(""))))
        .await
        .unwrap();
    read_startup_success(&mut client).await;
    assert_eq!(backend.logins()[1].database.as_deref(), Some("alice"));
    terminate(client, handler).await;
}

/// A role whose password was changed on the server but not in `auth_file`
/// cannot log in. The node stays in service for everybody else.
#[tokio::test]
async fn a_stale_role_password_does_not_take_the_node_out_for_others() {
    let backend = RoleBackend::start_for(OTHER_ROLE, OTHER_PASSWORD).await;
    let dir = crate::test_tmp::tempdir();
    let config = jwt_config(backend.addr, &dir);
    let server = ProxyServer::new(config.clone()).unwrap();
    let secret = token(&test_keys::claims(""));
    let login = [("user", "alice"), ("database", "appdb")];
    let (mut answer, mut client, handler) = login_with(&server, &config, &login, &secret).await;
    answer.extend(through_eof(&mut client).await);
    let _ = finish(handler).await;
    assert_single_error(&answer, "08006");
    assert_eq!(backend.logins()[0].user, ROLE);
    let health = server.state.health.load_full();
    assert!(
        health.values().all(|node| node.healthy),
        "a refused login is not a node failure: {health:?}"
    );
}

#[tokio::test]
async fn rs256_eddsa_jwks_rotation_and_first_request_startup_race_recovery() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();

    // Serve JWKS dynamically over loopback HTTP so we exercise:
    // 1. First-request JWKS fetch when `ProxyServer::new` starts with an empty JWKS cache
    //    (proving no 57P03 startup race before background refresher runs!),
    // 2. Both RS256 and EdDSA verification,
    // 3. On-miss JWKS refresh when a rotated `kid` ("ed-2") arrives.
    let (rsa_kp, rsa_jwk) = test_keys::rsa_fixture_pair("rsa-1");
    let (ed_kp1, ed_jwk1) = test_keys::ed25519_pair("ed-1");
    let (ed_kp2, ed_jwk2) = test_keys::ed25519_pair("ed-2");
    let current_jwks = Arc::new(StdMutex::new(format!(
        r#"{{"keys":[{},{}]}}"#,
        serde_json::to_string(&rsa_jwk).unwrap(),
        serde_json::to_string(&ed_jwk1).unwrap(),
    )));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let jwks_addr = listener.local_addr().unwrap();
    let jwks_state = current_jwks.clone();
    let fetches = Arc::new(AtomicU64::new(0));
    let fetches_bg = fetches.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            fetches_bg.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let body = jwks_state.lock().unwrap().clone();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let mut config = auth_config(backend.addr, &dir, AuthMode::Jwt);
    config.auth.jwt = Some(AuthJwtToml {
        algorithms: vec!["RS256".to_string(), "EdDSA".to_string()],
        jwks_url: Some(format!("http://{jwks_addr}/jwks.json")),
        jwks_refresh_secs: 3600,
        ..Default::default()
    });
    let server = ProxyServer::new(config.clone()).unwrap();
    assert_eq!(
        fetches.load(Ordering::SeqCst),
        0,
        "JWKS has not been fetched yet at startup"
    );

    // First request arrives BEFORE spawn_jwks_refresher: must fetch JWKS on miss and succeed!
    let rs_tok = test_keys::rsa_token("RS256", &rsa_kp, Some("rsa-1"), &test_keys::claims(""));
    let (first, client, handler) =
        login_with(&server, &config, &[("user", "alice")], &rs_tok).await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
    assert_eq!(fetches.load(Ordering::SeqCst), 1);

    // EdDSA token with kid "ed-1" hits the already-fetched JWKS without a second HTTP fetch.
    let ed_tok = test_keys::ed_token(&ed_kp1, Some("ed-1"), r#"{"sub":"bob","exp":9999999999}"#);
    let (first, client, handler) = login_with(&server, &config, &[("user", "bob")], &ed_tok).await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
    assert_eq!(fetches.load(Ordering::SeqCst), 1);

    // Rotate JWKS to kid "ed-2":
    *current_jwks.lock().unwrap() = format!(
        r#"{{"keys":[{}]}}"#,
        serde_json::to_string(&ed_jwk2).unwrap()
    );
    let mut rot_cfg = config.clone();
    let rot_server = ProxyServer::new(rot_cfg.clone()).unwrap();
    rot_cfg.auth.jwt.as_mut().unwrap().jwks_refresh_secs = 60;
    let ed_rot = test_keys::ed_token(&ed_kp2, Some("ed-2"), r#"{"sub":"carol","exp":9999999999}"#);
    let (first, client, handler) =
        login_with(&rot_server, &rot_cfg, &[("user", "carol")], &ed_rot).await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
    assert_eq!(backend.logins().len(), 3);
}

#[tokio::test]
async fn rejected_tokens_get_28p01_without_a_backend_and_feed_the_burst_detector() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let config = jwt_config(backend.addr, &dir);
    let server = ProxyServer::new(config.clone()).unwrap();
    let now = chrono::Utc::now().timestamp();
    let bad = [
        test_keys::hs_token(
            "HS256",
            b"a different secret of 32 bytes!!",
            None,
            &test_keys::claims(""),
        ),
        token(&format!(r#"{{"sub":"alice","exp":{}}}"#, now - 3600)),
        "not-a-jwt".to_string(),
        String::new(),
        token(&test_keys::claims("")).replace('.', "!"),
    ];
    for secret in &bad {
        let (mut client, handler) = connect(&server.state, &server, &config).await;
        client
            .write_all(&startup_with(&[("user", "alice")]))
            .await
            .unwrap();
        assert_eq!(read_frame(&mut client).await, auth_request(3, b""));
        client.write_all(&password(secret)).await.unwrap();
        let received = through_eof(&mut client).await;
        finish(handler).await.unwrap();
        assert_fatal(&received, "28P01");
        assert!(
            !String::from_utf8_lossy(&received).contains("signature"),
            "the client gets a generic message"
        );
    }
    assert!(backend.logins().is_empty(), "no backend was dialed");
    assert_eq!(
        server
            .state
            .metrics
            .policy
            .auth
            .rejected
            .load(Ordering::Relaxed),
        5
    );
    #[cfg(feature = "anomaly-detection")]
    {
        let bursts: Vec<(String, u32)> = server
            .state
            .anomaly_detector
            .recent_events(16)
            .into_iter()
            .filter_map(|e| match e {
                crate::anomaly::AnomalyEvent::AuthBurst { user, failures, .. } => {
                    Some((user, failures))
                }
                _ => None,
            })
            .collect();
        assert_eq!(bursts, [("alice".to_string(), 5)]);
    }
}

#[cfg(feature = "anomaly-detection")]
#[tokio::test]
async fn single_ip_username_spray_triggers_auth_burst_across_pg_wire_and_http_gateway() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let config = jwt_config(backend.addr, &dir);
    let server = ProxyServer::new(config.clone()).unwrap();

    // 1. PG-wire username spraying: 5 distinct usernames from one IP must trigger AuthBurst!
    let attacker_peer: SocketAddr = "10.99.0.7:44000".parse().unwrap();
    for user in ["u1", "u2", "u3", "u4", "u5"] {
        let (mut client, handler) =
            connect_from(&server.state, &server, &config, Some(attacker_peer)).await;
        client
            .write_all(&startup_with(&[("user", user)]))
            .await
            .unwrap();
        assert_eq!(read_frame(&mut client).await, auth_request(3, b""));
        client.write_all(&password("bad-jwt")).await.unwrap();
        let received = through_eof(&mut client).await;
        finish(handler).await.unwrap();
        assert_fatal(&received, "28P01");
    }
    let pg_bursts: Vec<(String, u32)> = server
        .state
        .anomaly_detector
        .recent_events(16)
        .into_iter()
        .filter_map(|e| match e {
            crate::anomaly::AnomalyEvent::AuthBurst {
                client_ip,
                failures,
                ..
            } => Some((client_ip, failures)),
            _ => None,
        })
        .collect();
    assert_eq!(pg_bursts, [("10.99.0.7".to_string(), 5)]);

    // 2. HTTP gateway 401 failures from another IP also feed AnomalyDetector -> AuthBurst!
    let mut http_cfg = crate::config::HttpGatewayConfig {
        enabled: true,
        use_proxy_auth: true,
        backend_host: backend.addr.ip().to_string(),
        backend_port: backend.addr.port(),
        ..Default::default()
    };
    http_cfg.max_concurrent_requests = 16;
    let http_cfg = Arc::new(http_cfg);
    let policy = Arc::new(server.gateway_policy());
    let pool = server.state.gateway_pools.http.clone();
    let admission = Arc::new(tokio::sync::Semaphore::new(16));
    let http_attacker: SocketAddr = "10.99.0.8:55000".parse().unwrap();
    for i in 0..5 {
        let (gw_stream, mut client) = pair().await;
        let cfg_c = http_cfg.clone();
        let pool_c = pool.clone();
        let adm_c = admission.clone();
        let pol_c = policy.clone();
        let task = tokio::spawn(async move {
            crate::http_gateway::HttpGateway::handle(
                gw_stream,
                http_attacker,
                cfg_c,
                pool_c,
                adm_c,
                pol_c,
                crate::http_gateway::HttpSqlCache::default(),
            )
            .await
        });
        let req = format!(
            "POST /sql HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer bad-{i}\r\nContent-Length: 20\r\n\r\n{{\"query\":\"SELECT 1\"}}"
        );
        client.write_all(req.as_bytes()).await.unwrap();
        let mut resp = Vec::new();
        client.read_to_end(&mut resp).await.unwrap();
        task.await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&resp).starts_with("HTTP/1.1 401"));
    }
    let has_http_burst = server
        .state
        .anomaly_detector
        .recent_events(16)
        .into_iter()
        .any(|e| {
            matches!(
                e,
                crate::anomaly::AnomalyEvent::AuthBurst {
                    ref client_ip,
                    failures: 5,
                    ..
                } if client_ip == "10.99.0.8"
            )
        });
    assert!(has_http_burst, "HTTP gateway 401 burst must emit AuthBurst");
}

#[tokio::test]
async fn require_tls_and_allow_loopback_plaintext_enforce_peer_ip_policy() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let mut config = with_tls(jwt_config(backend.addr, &dir), None);
    config.auth.require_tls = true;
    config.auth.allow_loopback_plaintext = false;
    let server = ProxyServer::new(config.clone()).unwrap();

    // Default (`allow_loopback_plaintext = false`): loopback plaintext is refused 28000.
    let (mut plain, handler) = connect(&server.state, &server, &config).await;
    plain
        .write_all(&startup_with(&[("user", "alice")]))
        .await
        .unwrap();
    let received = through_eof(&mut plain).await;
    finish(handler).await.unwrap();
    assert_fatal(&received, "28000");
    assert_eq!(
        server
            .state
            .metrics
            .policy
            .auth
            .tls_required
            .load(Ordering::Relaxed),
        1
    );

    // TLS client succeeds.
    let (tcp, handler) = connect(&server.state, &server, &config).await;
    let mut tls = tls_client(tcp, None).await;
    tls.write_all(&startup_with(&[("user", "alice")]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut tls).await, auth_request(3, b""));
    tls.write_all(&password(&token(&test_keys::claims(""))))
        .await
        .unwrap();
    read_startup_success(&mut tls).await;
    terminate_tls(tls, handler).await;

    // Now enable `allow_loopback_plaintext = true`: loopback TCP succeeds,
    // while non-loopback `10.0.0.55` plaintext is STILL refused with 28000!
    let mut lb_cfg = config.clone();
    lb_cfg.auth.allow_loopback_plaintext = true;
    let lb_server = ProxyServer::new(lb_cfg.clone()).unwrap();

    let (first, client, handler) = login_with(
        &lb_server,
        &lb_cfg,
        &[("user", "alice")],
        &token(&test_keys::claims("")),
    )
    .await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;

    let remote_peer: SocketAddr = "10.0.0.55:49152".parse().unwrap();
    let (mut remote_plain, handler) =
        connect_from(&lb_server.state, &lb_server, &lb_cfg, Some(remote_peer)).await;
    remote_plain
        .write_all(&startup_with(&[("user", "alice")]))
        .await
        .unwrap();
    let received = through_eof(&mut remote_plain).await;
    finish(handler).await.unwrap();
    assert_fatal(&received, "28000");
    assert_eq!(
        lb_server
            .state
            .metrics
            .policy
            .auth
            .tls_required
            .load(Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn an_identity_without_a_role_and_hba_and_protocol_violations_are_refused() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let mut config = jwt_config(backend.addr, &dir);
    let mut dba = rule(ROLE);
    dba.group = Some("dba".to_string());
    config.auth.role_map = vec![dba];
    let server = ProxyServer::new(config.clone()).unwrap();
    assert_refused_login(
        &server,
        &config,
        &[("user", "alice")],
        &token(&test_keys::claims(r#""groups":["dev"]"#)),
        "28000",
    )
    .await;
    let (first, client, handler) = login_with(
        &server,
        &config,
        &[("user", "alice")],
        &token(&test_keys::claims(r#""groups":["dba"]"#)),
    )
    .await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;

    // `role_selection = "requested"` requires startup user to be granted.
    let mut requested = config.clone();
    requested.auth.role_selection = crate::config::RoleSelection::Requested;
    requested.auth.role_map = vec![rule(ROLE)];
    let req_server = ProxyServer::new(requested.clone()).unwrap();
    assert_refused_login(
        &req_server,
        &requested,
        &[("user", OTHER_ROLE)],
        &token(&test_keys::claims("")),
        "28000",
    )
    .await;

    // `[[hba]]` post-auth check against mapped role.
    let mut hba_cfg = jwt_config(backend.addr, &dir);
    hba_cfg.hba.push(crate::config::HbaRule {
        action: crate::config::HbaAction::Reject,
        user: ROLE.to_string(),
        database: "all".to_string(),
        address: "all".to_string(),
    });
    let hba_server = ProxyServer::new(hba_cfg.clone()).unwrap();
    assert_refused_login(
        &hba_server,
        &hba_cfg,
        &[("user", "alice")],
        &token(&test_keys::claims("")),
        "28000",
    )
    .await;

    // Oversized / malformed password messages get 08P01.
    let mut proto_cfg = jwt_config(backend.addr, &dir);
    proto_cfg.auth.max_credential_bytes = 64;
    let proto_server = ProxyServer::new(proto_cfg.clone()).unwrap();
    let header = |tag: u8, body_len: u32| {
        let mut frame = vec![tag];
        frame.extend_from_slice(&(body_len + 4).to_be_bytes());
        frame
    };
    for message in [
        header(b'p', 100),
        header(b'Q', 9),
        wire_frame(b'p', b"no terminator"),
    ] {
        let (mut client, handler) = connect(&proto_server.state, &proto_server, &proto_cfg).await;
        client
            .write_all(&startup_with(&[("user", "alice")]))
            .await
            .unwrap();
        assert_eq!(read_frame(&mut client).await, auth_request(3, b""));
        client.write_all(&message).await.unwrap();
        let received = through_eof(&mut client).await;
        finish(handler).await.unwrap();
        assert_fatal(&received, "08P01");
    }
    assert_eq!(
        proto_server
            .state
            .metrics
            .policy
            .auth
            .protocol_errors
            .load(Ordering::Relaxed),
        3
    );
}

#[tokio::test]
async fn oauth_introspection_admits_active_caches_digest_refuses_inactive_and_reports_outages() {
    use crate::auth::oauth::test_server::{dead_endpoint, introspection_endpoint};
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let make_oauth = |url: String| {
        let mut config = auth_config(backend.addr, &dir, AuthMode::Oauth);
        config.auth.oauth = Some(AuthOAuthToml {
            introspection_url: url,
            client_id: "heliosproxy".to_string(),
            client_secret_file: Some(write_temp(&dir, "oauth-secret", "client-secret\n")),
            required_scopes: vec!["db".to_string()],
            ..Default::default()
        });
        config
    };

    let (active, hits, seen) =
        introspection_endpoint(r#"{"active":true,"sub":"svc-reporting","scope":"db read"}"#).await;
    let config = make_oauth(active);
    let server = ProxyServer::new(config.clone()).unwrap();
    let (first, client, handler) =
        login_with(&server, &config, &[("user", "reporting")], "opaque-token-1").await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(seen.lock()[0].contains("token=opaque-token-1"));

    // Second login with same opaque token is served from SHA-256 digest cache!
    let (first, client, handler) =
        login_with(&server, &config, &[("user", "reporting")], "opaque-token-1").await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        server
            .state
            .metrics
            .policy
            .auth
            .cache_hits
            .load(Ordering::Relaxed),
        1
    );

    let (inactive, _, _) = introspection_endpoint(r#"{"active":false}"#).await;
    let config = make_oauth(inactive);
    let server = ProxyServer::new(config.clone()).unwrap();
    assert_refused_login(&server, &config, &[("user", "x")], "revoked", "28P01").await;

    let config = make_oauth(dead_endpoint().await);
    let server = ProxyServer::new(config.clone()).unwrap();
    assert_refused_login(&server, &config, &[("user", "x")], "any", "57P03").await;
    assert_eq!(
        server
            .state
            .metrics
            .policy
            .auth
            .provider_unavailable
            .load(Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn api_keys_log_in_and_sighup_reloads_keys_roles_and_role_map() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let keys = write_temp(
        &dir,
        "api_keys",
        &format!(
            "ci:{}:ci_bot\n",
            crate::auth::api_key_file_hash("hpk_live_key_1")
        ),
    );
    let mut config = auth_config(backend.addr, &dir, AuthMode::ApiKey);
    let mut bots = rule(ROLE);
    bots.user = Some("ci_*".to_string());
    config.auth.role_map = vec![bots];
    config.auth.api_keys = Some(AuthApiKeysToml { file: keys.clone() });
    let server = ProxyServer::new(config.clone()).unwrap();

    let (first, client, handler) =
        login_with(&server, &config, &[("user", "anything")], "hpk_live_key_1").await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
    assert_eq!(backend.logins()[0].user, ROLE);

    // Rotate key AND switch role_map from ROLE -> OTHER_ROLE on live SIGHUP reload!
    std::fs::write(
        &keys,
        format!(
            "ci2:{}:ci_bot\n",
            crate::auth::api_key_file_hash("hpk_live_key_2")
        ),
    )
    .unwrap();
    let mut reloaded = config.clone();
    let mut bots2 = rule(OTHER_ROLE);
    bots2.user = Some("ci_*".to_string());
    reloaded.auth.role_map = vec![bots2];
    ProxyServer::reload_auth(&server.state, &config, &mut reloaded);

    assert_refused_login(
        &server,
        &reloaded,
        &[("user", "anything")],
        "hpk_live_key_1",
        "28P01",
    )
    .await;
    let (first, client, handler) = login_with(
        &server,
        &reloaded,
        &[("user", "anything")],
        "hpk_live_key_2",
    )
    .await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
    assert_eq!(backend.logins()[1].user, OTHER_ROLE);

    // Corrupt key file fails reload safely while keeping live keys intact.
    std::fs::write(&keys, "garbage").unwrap();
    let mut bad_reload = reloaded.clone();
    ProxyServer::reload_auth(&server.state, &reloaded, &mut bad_reload);
    let (first, client, handler) = login_with(
        &server,
        &reloaded,
        &[("user", "anything")],
        "hpk_live_key_2",
    )
    .await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
    let auth = &server.state.metrics.policy.auth;
    assert_eq!(auth.api_key_reloads.load(Ordering::Relaxed), 1);
    assert_eq!(auth.api_key_reload_failures.load(Ordering::Relaxed), 1);
}

#[cfg(feature = "ldap-auth")]
#[tokio::test]
async fn ldap_refuses_empty_password_and_reports_unreachable_directory_57p03() {
    use crate::auth::oauth::test_server::dead_endpoint;
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let dead_http = dead_endpoint().await;
    let ldap_url = dead_http.replacen("http://", "ldap://", 1);
    let mut config = auth_config(backend.addr, &dir, AuthMode::Ldap);
    config.auth.ldap = Some(crate::config::AuthLdapToml {
        server_url: ldap_url,
        user_search_base: "dc=acme,dc=example".to_string(),
        user_filter: "(uid={0})".to_string(),
        ..Default::default()
    });
    let server = ProxyServer::new(config.clone()).unwrap();

    // Empty password must be rejected immediately with 28P01 (never anonymous bind).
    assert_refused_login(&server, &config, &[("user", "alice")], "", "28P01").await;
    // Non-empty password against dead directory returns 57P03 (`provider_unavailable`).
    assert_refused_login(&server, &config, &[("user", "alice")], "secret123", "57P03").await;
    let auth = &server.state.metrics.policy.auth;
    assert_eq!(auth.rejected.load(Ordering::Relaxed), 1);
    assert_eq!(auth.provider_unavailable.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn cert_mode_verifies_cn_san_email_san_dns_and_refuses_ambiguous_leaf() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();

    for (source, expected_user) in [
        (CertIdentity::Cn, "alice"),
        (CertIdentity::SanEmail, "alice@example.com"),
        (CertIdentity::SanDns, "alice.clients.example"),
    ] {
        let mut config = with_tls(
            auth_config(backend.addr, &dir, AuthMode::Cert),
            Some("client-ca.pem"),
        );
        config.auth.cert = Some(AuthCertToml { identity: source });
        let mut r = rule(ROLE);
        r.user = Some(expected_user.to_string());
        config.auth.role_map = vec![r];
        let server = ProxyServer::new(config.clone()).unwrap();

        let (tcp, handler) = connect(&server.state, &server, &config).await;
        let mut tls = tls_client(tcp, Some(("client-alice.pem", "client-alice.pkcs8.pem"))).await;
        tls.write_all(&startup_with(&[("user", "ignored"), ("database", "appdb")]))
            .await
            .unwrap();
        read_startup_success(&mut tls).await;
        terminate_tls(tls, handler).await;

        // `client-multi.pem` has two email SANs and zero DNS SANs -> `client_certificate_identity`
        // refuses ambiguous/missing SAN identity directly!
        if source != CertIdentity::Cn {
            use rustls::pki_types::pem::PemObject;
            use rustls::pki_types::CertificateDer;
            let multi_der = CertificateDer::from_pem_slice(
                &std::fs::read(fixture("client-multi.pem")).unwrap(),
            )
            .unwrap();
            assert!(server
                .state
                .auth_gateway
                .as_ref()
                .unwrap()
                .client_certificate_identity(Some(multi_der.as_ref()))
                .is_err());
        }
    }
    assert_eq!(backend.logins().len(), 3);

    // Live TLS handshake with a certificate missing `san_email` (`server-ec.pem` signed by `ca.pem`)
    // is refused on the wire with FATAL 28000!
    let mut missing_san_cfg = with_tls(
        auth_config(backend.addr, &dir, AuthMode::Cert),
        Some("ca.pem"),
    );
    missing_san_cfg.auth.cert = Some(AuthCertToml {
        identity: CertIdentity::SanEmail,
    });
    let missing_san_server = ProxyServer::new(missing_san_cfg.clone()).unwrap();
    let (tcp, handler) = connect(
        &missing_san_server.state,
        &missing_san_server,
        &missing_san_cfg,
    )
    .await;
    let mut tls = tls_client(tcp, Some(("server-ec.pem", "server-ec.pkcs8.pem"))).await;
    tls.write_all(&startup_with(&[("user", "ignored"), ("database", "appdb")]))
        .await
        .unwrap();
    let received = through_eof(&mut tls).await;
    finish(handler).await.unwrap();
    assert_fatal(&received, "28000");
}

#[cfg(feature = "multi-tenancy")]
#[tokio::test]
async fn post_auth_tenancy_prevents_pre_auth_slot_dos_and_rewrites_from_claim() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();

    // 1. Pre-auth tenant-slot DoS immunity + `tenant_binding = "from_claim"` +
    //    `TenantPlan::rewrite_startup` (`isolation = "database"` -> `acme_db`)!
    let mut config = jwt_config(backend.addr, &dir);
    config.limits.client_admission_wait_secs = 0;
    config.multi_tenancy.enabled = true;
    config.multi_tenancy.identify_by = "application_name".to_string();
    config.multi_tenancy.tenants = vec!["acme".to_string(), "globex".to_string()];
    config.multi_tenancy.max_clients_per_tenant = 1;
    config.multi_tenancy.tenant_settings = vec![crate::config::TenantSpec {
        id: "acme".to_string(),
        isolation: crate::config::TenantIsolation::Database,
        database: Some("acme_isolated_db".to_string()),
        max_clients: Some(1),
        pool_max_connections: Some(1),
        ..Default::default()
    }];
    config.auth.tenant_claim = Some("org".to_string());
    config.auth.tenant_binding = TenantBinding::FromClaim;
    let server = ProxyServer::new(config.clone()).unwrap();

    // Attacker holds an unauthenticated connection claiming `application_name = "acme"`
    // stalled at the password prompt — must hold ZERO `acme` tenant slots!
    let (mut unauth_attacker, attacker_task) = connect(&server.state, &server, &config).await;
    unauth_attacker
        .write_all(&startup_with(&[
            ("user", "attacker"),
            ("application_name", "acme"),
        ]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut unauth_attacker).await, auth_request(3, b""));

    // Legitimate `alice` with `org = "acme"` connects concurrently and MUST get
    // `acme`'s sole slot AND have startup rewritten to `database = "acme_isolated_db"`!
    let acme_tok = token(&test_keys::claims(r#""org":"acme""#));
    let (mut alice, alice_task) = connect(&server.state, &server, &config).await;
    alice
        .write_all(&startup_with(&[("user", "alice"), ("database", "shared")]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut alice).await, auth_request(3, b""));
    alice.write_all(&password(&acme_tok)).await.unwrap();
    read_startup_success(&mut alice).await;
    assert_eq!(
        backend.logins()[0],
        Login {
            user: ROLE.to_string(),
            database: Some("acme_isolated_db".to_string()),
            password: ROLE_PASSWORD.to_string(),
        }
    );

    // While `alice` holds `acme`'s 1 authenticated slot, a second authenticated `acme`
    // session is refused with 53300 (`max_clients = 1` enforced post-auth!).
    assert_refused_login(&server, &config, &[("user", "bob")], &acme_tok, "53300").await;

    drop(unauth_attacker);
    let _ = finish(attacker_task).await;
    terminate(alice, alice_task).await;

    // 2. `tenant_binding = "verify"`: mismatch refused 28000, match admitted.
    let mut verify_cfg = jwt_config(backend.addr, &dir);
    verify_cfg.multi_tenancy.enabled = true;
    verify_cfg.multi_tenancy.identify_by = "application_name".to_string();
    verify_cfg.multi_tenancy.tenants = vec!["acme".to_string(), "globex".to_string()];
    verify_cfg.auth.tenant_claim = Some("org".to_string());
    verify_cfg.auth.tenant_binding = TenantBinding::Verify;
    let verify_server = ProxyServer::new(verify_cfg.clone()).unwrap();
    assert_refused_login(
        &verify_server,
        &verify_cfg,
        &[("user", "alice"), ("application_name", "globex")],
        &acme_tok,
        "28000",
    )
    .await;
    let (first, client, handler) = login_with(
        &verify_server,
        &verify_cfg,
        &[("user", "alice"), ("application_name", "acme")],
        &acme_tok,
    )
    .await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
}

#[cfg(feature = "pool-modes")]
#[tokio::test]
async fn pool_topup_warms_idle_connections_using_auth_gateway_credentials() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let mut config = jwt_config(backend.addr, &dir);
    config.pool_mode.mode = crate::config::PoolingMode::Transaction;
    config.pool_mode.min_idle = 3;
    let server = ProxyServer::new(config.clone()).unwrap();
    assert!(
        server.state.auth_file.is_none(),
        "in jwt mode credentials live on auth_gateway, not scram auth_file"
    );

    // One client session runs a query and disconnects so the identity's DialSpec is parked.
    let (mut client, handler) = connect(&server.state, &server, &config).await;
    client
        .write_all(&startup_with(&[("user", "alice"), ("database", "appdb")]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut client).await, auth_request(3, b""));
    client
        .write_all(&password(&token(&test_keys::claims(""))))
        .await
        .unwrap();
    read_startup_success(&mut client).await;
    client
        .write_all(&wire_frame(b'Q', b"SELECT 1\0"))
        .await
        .unwrap();
    read_simple_query_reply(&mut client).await;
    terminate(client, handler).await;

    let pool = server.state.backend_pool.as_ref().unwrap();
    assert_eq!(pool.idle_count(), 1);

    // W02 reaper tick must top up from 1 -> 3 idle connections using `auth_gateway` role password!
    ProxyServer::pool_maintenance(&server.state).await;
    assert_eq!(pool.idle_count(), 3);
    assert_eq!(backend.logins().len(), 3);
    assert!(backend
        .logins()
        .iter()
        .all(|l| l.user == ROLE && l.password == ROLE_PASSWORD));
}

#[tokio::test]
async fn route_switch_and_cutover_and_wasm_authenticate_plugin_work_with_auth_proxy() {
    let primary = RoleBackend::start().await;
    let standby = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let mut config = jwt_config(primary.addr, &dir);
    config
        .add_node(&standby.addr.to_string(), "standby")
        .unwrap();
    config.load_balancer.standby_reads = crate::config::StandbyReads::Async;
    config.load_balancer.read_your_writes_ms = 0;
    let server = ProxyServer::new(config.clone()).unwrap();
    let (mut client, handler) = connect(&server.state, &server, &config).await;
    client
        .write_all(&startup_with(&[("user", "alice"), ("database", "appdb")]))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut client).await, auth_request(3, b""));
    client
        .write_all(&password(&token(&test_keys::claims(""))))
        .await
        .unwrap();
    read_startup_success(&mut client).await;
    client
        .write_all(&wire_frame(b'Q', b"SELECT * FROM t WHERE id = 1\0"))
        .await
        .unwrap();
    read_simple_query_reply(&mut client).await;
    assert_eq!(standby.queries(), ["SELECT * FROM t WHERE id = 1"]);
    terminate(client, handler).await;

    // Cutover uses target's own credentials.
    let target = RoleBackend::start_for("migrator", "migrator-secret").await;
    server
        .state
        .cutover
        .store(Arc::new(Some(Arc::new(crate::mirror::CutoverTarget {
            addr: target.addr.to_string(),
            user: "migrator".to_string(),
            password: Some("migrator-secret".to_string()),
            database: Some("migrated".to_string()),
        }))));
    let (first, client, handler) = login_with(
        &server,
        &config,
        &[("user", "alice")],
        &token(&test_keys::claims("")),
    )
    .await;
    assert_eq!(first, auth_request(0, b""));
    drop(client);
    let _ = finish(handler).await;
    assert_eq!(target.logins()[0].user, "migrator");

    #[cfg(all(feature = "wasm-plugins", feature = "multi-tenancy"))]
    {
        use super::tenant_budgets::{hook_plugin_dir_for, plugins_from};
        let plugins = hook_plugin_dir_for(
            "authenticate",
            r#""username":"alice""#,
            r#"{"action": "denied", "message": "alice is suspended"}"#,
        );
        let mut p_cfg = jwt_config(primary.addr, &dir);
        plugins_from(&mut p_cfg, &plugins);
        let p_server = ProxyServer::new(p_cfg.clone()).unwrap();
        assert_refused_login(
            &p_server,
            &p_cfg,
            &[("user", "whoever")],
            &token(&test_keys::claims("")),
            "28000",
        )
        .await;
    }
}

#[cfg(all(feature = "multi-tenancy", feature = "graphql-gateway"))]
#[tokio::test]
async fn gateways_with_use_proxy_auth_enforce_jwt_roles_tenancy_and_expose_admin_metrics() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let mut config = jwt_config(backend.addr, &dir);
    config.strict_config = true;
    config.auth.tenant_claim = Some("org".to_string());
    config.auth.tenant_binding = TenantBinding::FromClaim;
    let mut rw_rule = rule(ROLE);
    rw_rule.group = Some("rw".to_string());
    let mut ro_rule = rule(OTHER_ROLE);
    ro_rule.group = Some("ro".to_string());
    config.auth.role_map = vec![rw_rule, ro_rule];

    config.multi_tenancy.enabled = true;
    config.multi_tenancy.tenants = vec!["acme".to_string(), "globex".to_string()];
    config.multi_tenancy.tenant_tables = vec!["orders".to_string()];

    config.http_gateway.enabled = true;
    config.http_gateway.listen_address = "0.0.0.0:18081".to_string(); // off-loopback allowed by Decision A3 via use_proxy_auth!
    config.http_gateway.use_proxy_auth = true;
    config.http_gateway.backend_host = backend.addr.ip().to_string();
    config.http_gateway.backend_port = backend.addr.port();

    config.graphql_gateway.enabled = true;
    config.graphql_gateway.listen_address = "0.0.0.0:18082".to_string();
    config.graphql_gateway.use_proxy_auth = true;
    config.graphql_gateway.backend_host = backend.addr.ip().to_string();
    config.graphql_gateway.backend_port = backend.addr.port();
    config.graphql_gateway.tables = vec![crate::config::GqlTableToml {
        name: "orders".to_string(),
        columns: vec!["id".to_string(), "tenant_id".to_string()],
    }];

    config.mcp.enabled = true;
    config.mcp.listen_address = "0.0.0.0:18083".to_string();
    config.mcp.use_proxy_auth = true;
    config.mcp.backend_host = backend.addr.ip().to_string();
    config.mcp.backend_port = backend.addr.port();

    // `strict_config = true` + off-loopback gateways + `[multi_tenancy]` without `tenant_header`
    // MUST pass validation because `use_proxy_auth = true` + `tenant_binding = "from_claim"`!
    config.validate().unwrap();
    ProxyServer::check_gateway_tenancy(&config).unwrap();
    let server = ProxyServer::new(config.clone()).unwrap();

    let tm = server.state.tenant_manager.as_ref().unwrap().clone();
    let shared_policy = Arc::new(server.gateway_policy().with_tenancy(tm, String::new()));

    let acme_rw = token(&test_keys::claims(r#""org":"acme","groups":["rw"]"#));
    let globex_ro = token(&test_keys::claims(r#""org":"globex","groups":["ro"]"#));
    let unmapped_tok = token(&test_keys::claims(r#""org":"acme","groups":["none"]"#));
    let unknown_tenant_tok = token(&test_keys::claims(r#""org":"unknown_co","groups":["rw"]"#));

    // --- 1. HTTP `/sql` Gateway ---
    let http_cfg = Arc::new(config.http_gateway.clone());
    let http_adm = Arc::new(tokio::sync::Semaphore::new(16));
    let send_http = |auth_hdr: Option<String>, sql: &str| {
        let cfg_c = http_cfg.clone();
        let pool_c = server.state.gateway_pools.http.clone();
        let adm_c = http_adm.clone();
        let pol_c = shared_policy.clone();
        let body = serde_json::json!({ "query": sql }).to_string();
        async move {
            let (gw_s, mut cli_s) = pair().await;
            let peer = gw_s.peer_addr().unwrap();
            let t = tokio::spawn(async move {
                crate::http_gateway::HttpGateway::handle(
                    gw_s,
                    peer,
                    cfg_c,
                    pool_c,
                    adm_c,
                    pol_c,
                    crate::http_gateway::HttpSqlCache::default(),
                )
                .await
            });
            let hdr = auth_hdr
                .map(|h| format!("Authorization: {h}\r\n"))
                .unwrap_or_default();
            let req = format!(
                "POST /sql HTTP/1.1\r\nHost: localhost\r\n{hdr}Content-Length: {}\r\n\r\n{body}",
                body.len()
            );
            cli_s.write_all(req.as_bytes()).await.unwrap();
            let mut raw = Vec::new();
            cli_s.read_to_end(&mut raw).await.unwrap();
            t.await.unwrap().unwrap();
            String::from_utf8_lossy(&raw).into_owned()
        }
    };

    assert!(send_http(None, "SELECT id FROM orders")
        .await
        .starts_with("HTTP/1.1 401"));
    assert!(send_http(
        Some(format!("Bearer {unmapped_tok}")),
        "SELECT id FROM orders"
    )
    .await
    .starts_with("HTTP/1.1 403"));
    assert!(send_http(
        Some(format!("Bearer {unknown_tenant_tok}")),
        "SELECT id FROM orders"
    )
    .await
    .starts_with("HTTP/1.1 403"));
    let ok_http = send_http(Some(format!("Bearer {acme_rw}")), "SELECT id FROM orders").await;
    assert!(ok_http.starts_with("HTTP/1.1 200"), "{ok_http}");

    // --- 2. GraphQL Gateway ---
    let gql = crate::graphql_gateway::GraphqlGateway::new(
        config.graphql_gateway.clone(),
        server.state.gateway_pools.graphql.clone(),
    )
    .with_policy(shared_policy.clone());
    let send_gql = |auth_hdr: Option<String>| {
        let gql_ref = &gql;
        let body = r#"{"query":"{ orders { id } }"}"#;
        async move {
            let (gw_s, mut cli_s) = pair().await;
            let peer = gw_s.peer_addr().unwrap().ip();
            let hdr = auth_hdr
                .map(|h| format!("Authorization: {h}\r\n"))
                .unwrap_or_default();
            let req = format!(
                "POST /graphql HTTP/1.1\r\nHost: localhost\r\n{hdr}Content-Length: {}\r\n\r\n{body}",
                body.len()
            );
            let (_, ()) = tokio::join!(
                async {
                    cli_s.write_all(req.as_bytes()).await.unwrap();
                },
                async {
                    gql_ref.handle_for_test(gw_s, Some(peer)).await.unwrap();
                }
            );
            let mut raw = Vec::new();
            cli_s.read_to_end(&mut raw).await.unwrap();
            String::from_utf8_lossy(&raw).into_owned()
        }
    };
    assert!(send_gql(None).await.starts_with("HTTP/1.1 401"));
    assert!(send_gql(Some(format!("Bearer {unmapped_tok}")))
        .await
        .starts_with("HTTP/1.1 403"));
    let ok_gql = send_gql(Some(format!("Bearer {globex_ro}"))).await;
    assert!(ok_gql.starts_with("HTTP/1.1 200"), "{ok_gql}");

    // --- 3. MCP Gateway ---
    let mcp_shared = crate::mcp::McpServer::new(
        config.mcp.clone(),
        None,
        server.state.gateway_pools.mcp.clone(),
    )
    .with_policy(shared_policy.clone())
    .into_shared();
    let send_mcp = |auth_hdr: Option<String>| {
        let shared_c = mcp_shared.clone();
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"query","arguments":{"sql":"SELECT id FROM orders"}}}"#;
        async move {
            let (gw_s, mut cli_s) = pair().await;
            let peer = gw_s.peer_addr().unwrap();
            let t = tokio::spawn(async move {
                crate::mcp::McpServer::handle_connection(gw_s, peer, shared_c).await
            });
            let hdr = auth_hdr
                .map(|h| format!("Authorization: {h}\r\n"))
                .unwrap_or_default();
            let req = format!(
                "POST /mcp HTTP/1.1\r\nHost: localhost\r\n{hdr}Content-Length: {}\r\n\r\n{body}",
                body.len()
            );
            cli_s.write_all(req.as_bytes()).await.unwrap();
            let mut raw = Vec::new();
            cli_s.read_to_end(&mut raw).await.unwrap();
            t.await.unwrap().unwrap();
            String::from_utf8_lossy(&raw).into_owned()
        }
    };
    assert!(send_mcp(None).await.starts_with("HTTP/1.1 401"));
    assert!(send_mcp(Some(format!("Bearer {unmapped_tok}")))
        .await
        .starts_with("HTTP/1.1 403"));
    let ok_mcp = send_mcp(Some(format!("Bearer {acme_rw}"))).await;
    assert!(ok_mcp.starts_with("HTTP/1.1 200"), "{ok_mcp}");

    // Verify backend logins used mapped roles (`app_rw` for HTTP & MCP, `other_role` for GraphQL)
    // and row-level tenant filters (`acme` and `globex`) were injected on all three gateways!
    let logins = backend.logins();
    assert!(logins
        .iter()
        .any(|l| l.user == ROLE && l.password == ROLE_PASSWORD));
    assert!(logins
        .iter()
        .any(|l| l.user == OTHER_ROLE && l.password == OTHER_PASSWORD));
    let ran = backend.queries();
    assert!(
        ran.iter().any(|q| q.contains("'acme'")),
        "expected acme row filter in {ran:?}"
    );
    assert!(
        ran.iter().any(|q| q.contains("'globex'")),
        "expected globex row filter in {ran:?}"
    );

    // --- 4. Admin `/metrics`, `/metrics/prometheus`, and `/api/stats` ---
    // Note: 4 tokens passed `[auth]` verification (3 valid tenants + `unknown_co`, which was
    // then refused by `TenantManager::accepts_tenant`), 3 requests lacked credentials (401),
    // and 3 requests carried `unmapped_tok` (403 role_map refusal).
    let (status, metrics_json) =
        crate::admin::AdminServer::route_request("GET", "/metrics", None, &server.admin_state)
            .await
            .unwrap();
    assert_eq!(status, 200);
    assert_eq!(metrics_json["auth"]["attempts"], 10);
    assert_eq!(metrics_json["auth"]["successes"], 4);
    assert_eq!(metrics_json["auth"]["rejections"], 3);
    assert_eq!(metrics_json["auth"]["refused"], 3);
    assert!(metrics_json["auth"]["cache_hits"].as_u64().unwrap() >= 1);

    let (status, prom_json) = crate::admin::AdminServer::route_request(
        "GET",
        "/metrics/prometheus",
        None,
        &server.admin_state,
    )
    .await
    .unwrap();
    assert_eq!(status, 200);
    let prom_text = prom_json["text"].as_str().unwrap();
    assert!(prom_text.contains("heliosdb_proxy_auth_attempts_total 10"));
    assert!(prom_text.contains("heliosdb_proxy_auth_successes_total 4"));
    assert!(prom_text.contains("heliosdb_proxy_auth_rejections_total 3"));
    assert!(prom_text.contains("heliosdb_proxy_auth_cache_hits_total "));

    let (status, stats_json) =
        crate::admin::AdminServer::route_request("GET", "/api/stats", None, &server.admin_state)
            .await
            .unwrap();
    assert_eq!(status, 200);
    assert_eq!(stats_json["auth"]["enabled"], true);
    assert_eq!(stats_json["auth"]["mode"], "jwt");
    assert_eq!(stats_json["auth"]["tenant_binding"], "from_claim");
    assert_eq!(stats_json["auth"]["successes_total"], 4);
    assert_eq!(stats_json["auth"]["rejections_total"], 3);
}

/// PX-S06: a concurrent burst of valid clients connecting under transaction
/// pooling must not trigger spurious auth failures or false `AuthBurst` events.
#[cfg(feature = "pool-modes")]
#[tokio::test]
async fn transaction_mode_connect_burst_causes_no_false_auth_failure() {
    let backend = RoleBackend::start().await;
    let dir = crate::test_tmp::tempdir();
    let mut config = jwt_config(backend.addr, &dir);
    config.pool_mode.mode = crate::config::PoolingMode::Transaction;
    config.pool_mode.min_idle = 0;
    let server = Arc::new(ProxyServer::new(config.clone()).unwrap());
    let cfg = Arc::new(config);

    let mut tasks = Vec::new();
    for _ in 0..16 {
        let state = server.state.clone();
        let srv = server.clone();
        let cfg = cfg.clone();
        tasks.push(tokio::spawn(async move {
            let (mut client, handler) = connect(&state, &srv, &cfg).await;
            client
                .write_all(&startup_with(&[("user", "alice"), ("database", "appdb")]))
                .await
                .unwrap();
            assert_eq!(read_frame(&mut client).await, auth_request(3, b""));
            client
                .write_all(&password(&token(&test_keys::claims(""))))
                .await
                .unwrap();
            read_startup_success(&mut client).await;
            client
                .write_all(&wire_frame(b'Q', b"SELECT 1\0"))
                .await
                .unwrap();
            read_simple_query_reply(&mut client).await;
            terminate(client, handler).await;
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    let (status, metrics_json) =
        crate::admin::AdminServer::route_request("GET", "/metrics", None, &server.admin_state)
            .await
            .unwrap();
    assert_eq!(status, 200);
    assert_eq!(metrics_json["auth"]["successes"], 16);
    assert_eq!(metrics_json["auth"]["rejections"], 0);
    assert_eq!(metrics_json["auth"]["refused"], 0);
    #[cfg(feature = "anomaly-detection")]
    {
        let bursts = server
            .state
            .anomaly_detector
            .recent_events(16)
            .into_iter()
            .filter(|e| matches!(e, crate::anomaly::AnomalyEvent::AuthBurst { .. }))
            .count();
        assert_eq!(bursts, 0, "valid connect burst must never trip AuthBurst");
    }
}
