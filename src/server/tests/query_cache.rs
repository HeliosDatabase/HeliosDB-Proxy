use super::*;
use std::sync::atomic::AtomicUsize;

/// A `[cache]` section with every semantic key off its default and per-table
/// settings.
const SEMANTIC_CACHE: &str = r#"
enabled = true
max_dependency_tables = 7
ttl_secs = 120
semantic_enabled = true
semantic_match = "canonical"
semantic_similarity_threshold = 0.95
semantic_max_entries = 42
semantic_max_variants = 4
semantic_max_bytes = 1048576
semantic_ttl_secs = 60
semantic_embedding_endpoint = "http://127.0.0.1:9/"
semantic_embedding_model = "mini"
semantic_embedding_dim = 8
semantic_embedding_timeout_ms = 100
semantic_embedding_concurrency = 1
semantic_embedding_retry_secs = 2
exclude_tables = ["Secret"]

[[tables]]
name = "Orders"
ttl_secs = 600

[[tables]]
name = "payroll"
exclude = true
"#;

/// The daemon builds its cache from every `[cache]` key: the semantic tier,
/// per-table TTLs (lower-cased names) and the L1 TTL that admits the longest.
#[test]
fn daemon_cache_config_carries_semantic_keys_and_table_ttls() {
    let mut config = test_config();
    config.cache = toml::from_str(SEMANTIC_CACHE).unwrap();
    config.validate().unwrap();
    let server = ProxyServer::new(config).unwrap();
    let qc = server.state.query_cache.as_ref().expect("cache enabled");
    assert_eq!(qc.max_dependency_tables(), 7);
    let cc = qc.config();
    let l3 = &cc.l3;
    assert!(l3.enabled);
    assert_eq!(l3.semantic_match, crate::config::SemanticMatch::Canonical);
    assert!((l3.similarity_threshold - 0.95).abs() < 1e-6);
    assert_eq!(l3.max_entries, 42);
    assert_eq!(l3.max_variants, 4);
    assert_eq!(l3.max_bytes, 1_048_576);
    assert_eq!(l3.ttl, Duration::from_secs(60));
    assert_eq!(l3.embedding_endpoint, "http://127.0.0.1:9");
    assert_eq!(l3.embedding_model, "mini");
    assert_eq!(l3.embedding_dim, 8);
    assert_eq!(l3.embedding_timeout, Duration::from_millis(100));
    assert_eq!(l3.embedding_concurrency, 1);
    assert_eq!(l3.embedding_retry_after, Duration::from_secs(2));
    assert_eq!(cc.default_ttl, Duration::from_secs(120));
    assert_eq!(cc.l1.ttl, Duration::from_secs(600));
    assert_eq!(cc.table_configs.len(), 1);
    assert_eq!(cc.table_configs["orders"].ttl, Duration::from_secs(600));
    assert!(cc.excluded_tables.is_empty());
    // Exclusions are the relay's, from both lists.
    let exclusions = server.state.table_exclusions.as_ref().expect("built");
    assert_eq!(exclusions.names(), ["payroll", "secret"]);
}

/// `[limits] latency_buckets_ms` also sets the buckets of the cache's
/// single-flight wait histogram.
#[test]
fn single_flight_waits_use_the_configured_latency_buckets() {
    let mut config = test_config();
    config.cache.enabled = true;
    config.limits.latency_buckets_ms = vec![0.1, 5.0];
    let server = ProxyServer::new(config).unwrap();
    let qc = server.state.query_cache.as_ref().expect("cache enabled");
    assert_eq!(qc.single_flight_wait_snapshot().bounds_us, [100, 5_000]);
}

/// The startup probe runs only when the semantic tier may contact its
/// endpoint (threshold below 1.0), and reports the endpoint's state.
#[tokio::test]
async fn semantic_probe_runs_only_when_the_endpoint_is_used() {
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let mut config = test_config();
    config.cache.enabled = true;
    config.cache.extended_protocol = crate::config::ExtendedProtocolCache::On;
    config.cache.semantic_enabled = true;
    config.cache.semantic_embedding_endpoint = endpoint;
    let exact_only = ProxyServer::new(config.clone()).unwrap();
    assert!(exact_only.spawn_semantic_probe().is_none(), "threshold 1.0");

    config.cache.semantic_match = crate::config::SemanticMatch::Canonical;
    config.cache.semantic_similarity_threshold = 0.9;
    let server = ProxyServer::new(config).unwrap();
    server
        .spawn_semantic_probe()
        .expect("probe spawned")
        .await
        .unwrap();
    let health = server
        .state
        .query_cache
        .as_ref()
        .unwrap()
        .semantic_health()
        .unwrap();
    assert_eq!(health.endpoint, crate::cache::EndpointState::Down);
    assert_eq!(health.embed_requests, 1);
}

/// Without a result cache running, exclusions are not even built.
#[test]
fn table_exclusions_need_a_running_cache() {
    let mut config = test_config();
    config.cache.exclude_tables = vec!["secret".to_string()];
    let server = ProxyServer::new(config.clone()).unwrap();
    assert!(server.state.table_exclusions.is_none());
    config.cache.enabled = true;
    config.cache.extended_protocol = crate::config::ExtendedProtocolCache::On;
    config.cache.exclude_tables.clear();
    let server = ProxyServer::new(config).unwrap();
    assert!(server.state.table_exclusions.is_none());
}

fn wire_frame(mtype: u8, body: &[u8]) -> Vec<u8> {
    let mut v = vec![mtype];
    v.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    v.extend_from_slice(body);
    v
}

/// What the fake backend answers every query with.
fn backend_reply() -> Vec<u8> {
    [wire_frame(b'C', b"SELECT 0\0"), wire_frame(b'Z', b"I")].concat()
}

/// What the cache was prefilled with (distinct from the backend's answer).
fn cached_reply() -> Vec<u8> {
    [wire_frame(b'C', b"SELECT 42\0"), wire_frame(b'Z', b"I")].concat()
}

/// The text of the next simple query on `sock`.
async fn read_query(sock: &mut TcpStream) -> String {
    let mut head = [0u8; 5];
    sock.read_exact(&mut head).await.unwrap();
    assert_eq!(head[0], b'Q');
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize - 4;
    let mut body = vec![0u8; len];
    sock.read_exact(&mut body).await.unwrap();
    String::from_utf8_lossy(&body[..len - 1]).into_owned()
}

/// A backend that answers `n` simple queries with [`backend_reply`] and
/// returns their texts.
async fn fake_backend(listener: TcpListener, n: usize) -> Vec<String> {
    let (mut sock, _) = listener.accept().await.unwrap();
    let mut seen = Vec::new();
    for _ in 0..n {
        seen.push(read_query(&mut sock).await);
        sock.write_all(&backend_reply()).await.unwrap();
    }
    seen
}

/// A relay whose only node is a fake backend on `listener`, the cache on,
/// `tune` applied, and the cache prefilled with [`cached_reply`] for
/// `prefill` (shared L2 entries, as another connection stored them).
struct Relay {
    server: ProxyServer,
    config: ProxyConfig,
    addr: String,
    session: Arc<ClientSession>,
    conns: ConnMap,
    client: crate::client_tls::ClientStream,
    peer: TcpStream,
}

impl Relay {
    async fn start(
        tune: impl FnOnce(&mut ProxyConfig),
        prefill: &[&str],
        queries: usize,
    ) -> (Self, tokio::task::JoinHandle<Vec<String>>) {
        Self::start_with(tune, prefill, move |listener| {
            tokio::spawn(fake_backend(listener, queries))
        })
        .await
    }

    /// [`Self::start`] with the backend `serve` spawns on the listener.
    async fn start_with(
        tune: impl FnOnce(&mut ProxyConfig),
        prefill: &[&str],
        serve: impl FnOnce(TcpListener) -> tokio::task::JoinHandle<Vec<String>>,
    ) -> (Self, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let backend = serve(listener);
        let mut config = ProxyConfig {
            listen_address: "127.0.0.1:0".to_string(),
            ..Default::default()
        };
        config.add_node(&addr, "primary").unwrap();
        config.cache.enabled = true;
        config.cache.extended_protocol = crate::config::ExtendedProtocolCache::On;
        config.cache.trust_backend_read_effects = true;
        // Scripted backends in generic query-cache tests expect exact SQL sequences;
        // dedicated PX-F05 tests below enable `Catalog` against `catalog_backend`.
        config.cache.dependency_resolution = Some(crate::config::DependencyResolution::Off);
        tune(&mut config);
        let server = ProxyServer::new(config.clone()).unwrap();
        let shared = crate::cache::CacheContext {
            database: "default".to_string(),
            ..Default::default()
        };
        for sql in prefill {
            let qc = server.state.query_cache.as_ref().expect("cache on");
            qc.put(
                sql,
                &shared,
                bytes::Bytes::from(cached_reply()),
                1,
                Duration::ZERO,
            )
            .await;
        }
        let mut conns = ConnMap::default();
        let mut backend_conn = BackendConn::new(TcpStream::connect(&addr).await.unwrap());
        // This fixture implements only business-query replies. Its scope is
        // an explicit test proof; production must obtain a backend proof.
        backend_conn.cache_scope_test_override = Some([0; 32]);
        conns.insert(addr.clone(), backend_conn);
        let (client_raw, peer) = pair().await;
        let session = make_test_session();
        #[cfg(feature = "pool-modes")]
        session.set_reset_policy(
            config.pool_mode.reset_on_owner_change,
            config.pool_mode.skip_clean_reset,
        );
        let relay = Self {
            server,
            config,
            addr,
            session,
            conns,
            client: crate::client_tls::ClientStream::Plain(client_raw),
            peer,
        };
        (relay, backend)
    }

    /// Forward `sql`; the node that served it (`None`: the cache) and the
    /// bytes the client received.
    async fn query(&mut self, sql: &str) -> (Option<String>, Vec<u8>) {
        let msg = QueryMessage {
            query: sql.to_string(),
        }
        .encode();
        let mut fault = None;
        let (node, sent) = ProxyServer::forward_simple_query(
            ForwardCtx {
                client: &mut self.client,
                conns: &mut self.conns,
                current_node: Some(self.addr.as_str()),
                reads: &ReadRouting::OFF,
                session: &self.session,
                state: &self.server.state,
                config: &self.config,
                fault: &mut fault,
                continues_cycle: None,
            },
            &msg,
        )
        .await
        .unwrap();
        let mut got = vec![0u8; sent as usize];
        self.peer.read_exact(&mut got).await.unwrap();
        (node, got)
    }

    fn cache(&self) -> &crate::cache::QueryCache {
        self.server.state.query_cache.as_deref().unwrap()
    }

    /// `heliosdb_proxy_cache_excluded_total`.
    fn excluded(&self) -> u64 {
        self.server
            .state
            .metrics
            .cache_excluded
            .load(Ordering::Relaxed)
    }

    /// `heliosdb_proxy_cache_catalog_skipped_total`.
    fn catalog_skipped(&self) -> u64 {
        self.server
            .state
            .metrics
            .cache_catalog_skipped
            .load(Ordering::Relaxed)
    }

    /// `heliosdb_proxy_cache_time_travel_skipped_total`.
    fn time_travel_skipped(&self) -> u64 {
        self.server
            .state
            .metrics
            .cache_time_travel_skipped
            .load(Ordering::Relaxed)
    }

    /// Model another caller sharing this cache, with a pristine startup
    /// context. These relay tests invoke forwarding directly; the synthetic
    /// backend has no session settings. The original reader and its L1 remain
    /// intact, so a writer's sticky bypass cannot hide a C-02 regression.
    async fn separate_session_query(&mut self, sql: &str) -> (Option<String>, Vec<u8>) {
        let original = std::mem::replace(&mut self.session, make_test_session());
        // Preserve the exact old L1 payload in the pristine synthetic caller
        // too: exclusion/invalidation tests must still reject a seeded L1.
        if let Some(cache) = self.server.state.query_cache.as_ref() {
            if let Some(entry) = cache.get_l1_cache(original.id.as_u64_pair().0).get(sql) {
                cache
                    .get_l1_cache(self.session.id.as_u64_pair().0)
                    .put(sql.to_string(), entry);
            }
        }
        let reply = self.query(sql).await;
        if let Some(cache) = self.server.state.query_cache.as_ref() {
            cache.remove_l1_cache(self.session.id.as_u64_pair().0);
        }
        self.session = original;
        reply
    }

    async fn write_from_another_session(&mut self, sql: &str) {
        let (node, got) = self.separate_session_query(sql).await;
        assert_eq!(node.as_deref(), Some(self.addr.as_str()), "{sql}");
        assert_eq!(got, backend_reply(), "{sql}");
    }

    /// `heliosdb_proxy_cache_ambiguous_text_skipped_total`.
    fn ambiguous_skipped(&self) -> u64 {
        self.server
            .state
            .metrics
            .cache_ambiguous_skipped
            .load(Ordering::Relaxed)
    }

    /// Store [`cached_reply`] for `sql` in this session's L1 (and L2), as
    /// an earlier read of the session would have.
    async fn prefill_l1(&self, sql: &str) {
        let own = crate::cache::CacheContext {
            database: "default".to_string(),
            connection_id: Some(self.session.id.as_u64_pair().0),
            ..Default::default()
        };
        self.cache()
            .put(
                sql,
                &own,
                bytes::Bytes::from(cached_reply()),
                1,
                Duration::ZERO,
            )
            .await;
    }

    /// Run `sql` and check that the backend answered it.
    async fn answered_by_backend(&mut self, sql: &str) {
        let (node, got) = self.query(sql).await;
        assert_eq!(node.as_deref(), Some(self.addr.as_str()), "{sql}");
        assert_eq!(got, backend_reply(), "{sql}");
    }
}

/// Reads naming a system catalog relation (R5-2): session-dependent on
/// PostgreSQL (`pg_settings` reflects `SET`), changed by DDL no write through
/// the proxy announces. Each used to be stored and served from L1 and L2
/// (another session's `work_mem`, a frozen `pg_stat_activity` count).
const CATALOG_READS: [&str; 5] = [
    "SELECT setting FROM pg_settings WHERE name = 'work_mem'",
    "SELECT state FROM pg_catalog.pg_stat_activity WHERE state = 'active'",
    "SELECT table_name FROM Information_Schema.tables",
    "SELECT relname FROM \"pg_class\"",
    "SELECT oid FROM t WHERE r = 'pg_class'::regclass",
];

/// Reads whose comment holds a time-travel clause with any spacing (R5-3):
/// the keys leave the comment out (so each shared the key of
/// `SELECT value FROM widgets`), while HeliosDB-Nano and HeliosDB-Lite read
/// it.
const TIME_TRAVEL_READS: [&str; 5] = [
    "SELECT value FROM widgets /* as  of now */",
    "SELECT value FROM widgets /* As\tOf now */",
    "SELECT value FROM widgets -- as of now",
    "SELECT value FROM widgets /* versions\n between 1 and 2 */",
    "SELECT value FROM widgets /*helios:cache_ttl=60*/ /* AS OF x */",
];

/// Backend-ambiguous reads (R6-1): PostgreSQL and HeliosDB-Nano/Lite, or the
/// two `standard_conforming_strings` settings, may read each as a different
/// statement (`WHERE id = 2` is a comment for one of them). The last names a
/// table with a quoted literal, which HeliosDB-Nano and HeliosDB-Lite read
/// as `widgets` and the table extraction as `public`: it was stored under
/// `public`, and a write of `widgets` left it served.
const AMBIGUOUS_READS: [&str; 6] = [
    "SELECT value FROM widgets WHERE path = 'C:\\' OR id = 2",
    "SELECT value FROM widgets /* a /* b */ WHERE id = 2 -- */",
    "SELECT value FROM widgets -- note\rWHERE id = 2",
    "SELECT value FROM widgets WHERE s = $$it's$$",
    "SELECT value FROM widgets WHERE s = 'open",
    "SELECT value FROM public.'widgets' WHERE id = 2",
];

/// No L1 or L2 entry serves a backend-ambiguous read and none is stored;
/// each reaches the backend every time and is counted.
#[tokio::test]
async fn ambiguous_reads_skip_l1_and_l2() {
    let (mut relay, backend) =
        Relay::start(|_| {}, &AMBIGUOUS_READS, AMBIGUOUS_READS.len() * 2).await;
    for sql in AMBIGUOUS_READS {
        relay.prefill_l1(sql).await;
    }
    relay.prefill_l1("SELECT value FROM widgets").await;
    // Unknown-scope unreadable statements may retire the existing fill.
    // Keep the pristine-reader positive control before they run.
    let (node, got) = relay
        .separate_session_query("SELECT value FROM widgets")
        .await;
    assert_eq!(
        (node, got),
        (None, cached_reply()),
        "control: a pristine reader still hits the shared cache"
    );
    let puts = relay.cache().stats().puts;
    for sql in AMBIGUOUS_READS {
        relay.answered_by_backend(sql).await;
        relay.answered_by_backend(sql).await;
    }
    assert_eq!(relay.cache().stats().puts, puts, "nothing stored");
    assert_eq!(relay.ambiguous_skipped(), 2 * AMBIGUOUS_READS.len() as u64);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2 * AMBIGUOUS_READS.len());
}

/// No L1 or L2 entry serves a catalog read and none is stored; the read
/// reaches the backend every time and is counted. Another read of the same
/// session is still served from cache.
#[tokio::test]
async fn catalog_reads_skip_l1_and_l2() {
    let (mut relay, backend) = Relay::start(|_| {}, &CATALOG_READS, CATALOG_READS.len() * 2).await;
    for sql in CATALOG_READS {
        relay.prefill_l1(sql).await;
    }
    relay.prefill_l1("SELECT value FROM widgets").await;
    let puts = relay.cache().stats().puts;
    for sql in CATALOG_READS {
        relay.answered_by_backend(sql).await;
        relay.answered_by_backend(sql).await;
    }
    assert_eq!(relay.cache().stats().puts, puts, "nothing stored");
    assert_eq!(relay.catalog_skipped(), 2 * CATALOG_READS.len() as u64);
    let (node, got) = relay.query("SELECT value FROM widgets").await;
    assert_eq!((node, got), (None, cached_reply()), "control: L1 hit");
    assert_eq!(relay.time_travel_skipped(), 0);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2 * CATALOG_READS.len());
}

/// No L1 or L2 entry serves a read whose comment holds a time-travel clause
/// and none is stored, whatever the whitespace between the words.
#[tokio::test]
async fn time_travel_comments_skip_l1_and_l2() {
    let (mut relay, backend) = Relay::start(
        |_| {},
        &["SELECT value FROM widgets"],
        TIME_TRAVEL_READS.len() * 2,
    )
    .await;
    for sql in TIME_TRAVEL_READS {
        relay.prefill_l1(sql).await;
    }
    let puts = relay.cache().stats().puts;
    for sql in TIME_TRAVEL_READS {
        relay.answered_by_backend(sql).await;
        relay.answered_by_backend(sql).await;
    }
    assert_eq!(relay.cache().stats().puts, puts, "nothing stored");
    assert_eq!(
        relay.time_travel_skipped(),
        2 * TIME_TRAVEL_READS.len() as u64
    );
    // Control: the comment-free read (same L2 key) and an ordinary comment.
    for sql in [
        "SELECT value FROM widgets",
        "SELECT value FROM widgets /* has an offset */",
    ] {
        let (node, got) = relay.query(sql).await;
        assert_eq!((node, got), (None, cached_reply()), "{sql}");
    }
    assert_eq!(relay.catalog_skipped(), 0);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2 * TIME_TRAVEL_READS.len());
}

/// The semantic tier is not even consulted for a catalog, time-travel or
/// backend-ambiguous read: its ineligible counter stays put (it used to
/// grow, the read having reached L3), and an entry stored for the
/// comment-free statement is not served to a time-travel spelling of it.
#[tokio::test]
async fn catalog_and_time_travel_reads_skip_the_semantic_tier() {
    let hinted = "SELECT value FROM widgets WHERE id = 1 /*helios:cache=semantic*/";
    let refused = [
        "SELECT setting FROM pg_settings WHERE name = 'x' /*helios:cache=semantic*/",
        "SELECT value FROM widgets WHERE id = 1 /*helios:cache=semantic*/ /* as  of now */",
        "SELECT value FROM widgets WHERE id = 1 /*helios:cache=semantic*/ /* as of now */",
        "SELECT value FROM widgets WHERE id = 1 /*helios:cache=semantic*/ AND p = 'C:\\'",
        "SELECT value FROM public.'widgets' WHERE id = 1 /*helios:cache=semantic*/",
    ];
    let (mut relay, backend) = Relay::start(
        |c| {
            c.cache.semantic_enabled = true;
            c.cache.semantic_match = crate::config::SemanticMatch::Canonical;
        },
        &[hinted],
        refused.len(),
    )
    .await;
    let l3 = relay.cache().semantic_cache().unwrap().clone();
    assert_eq!(l3.len(), 1);
    // Later unreadable statements may retire this shared semantic fill.
    let (node, got) = relay
        .separate_session_query(
            "select value from widgets as w where id = 1 /*helios:cache=semantic*/",
        )
        .await;
    assert_eq!((node, got), (None, cached_reply()), "control: L3 hit");
    let ineligible = l3.health().ineligible;
    for sql in refused {
        relay.answered_by_backend(sql).await;
    }
    assert_eq!(l3.health().ineligible, ineligible, "L3 not consulted");
    assert_eq!(l3.len(), 1, "nothing stored");
    assert_eq!(
        (
            relay.catalog_skipped(),
            relay.time_travel_skipped(),
            relay.ambiguous_skipped()
        ),
        (1, 2, 2)
    );
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), refused.len());
}

/// The edge cache neither serves nor stores a catalog, time-travel or
/// backend-ambiguous read: each reaches the backend both times, while an
/// ordinary read is stored and then served.
#[cfg(feature = "edge-proxy")]
#[tokio::test]
async fn catalog_and_time_travel_reads_skip_the_edge_cache() {
    let refused: Vec<&str> = CATALOG_READS
        .iter()
        .chain(TIME_TRAVEL_READS.iter())
        .chain(AMBIGUOUS_READS.iter())
        .copied()
        .collect();
    let (mut relay, backend) = Relay::start(
        |c| {
            c.cache.enabled = false;
            c.edge.enabled = true;
        },
        &[],
        refused.len() * 2 + 1,
    )
    .await;
    // Each exclusion is measured from a pristine caller: an earlier ambiguous
    // statement must not hide later exclusion checks behind its sticky bypass.
    for sql in &refused {
        for _ in 0..2 {
            let (node, got) = relay.separate_session_query(sql).await;
            assert_eq!(node.as_deref(), Some(relay.addr.as_str()), "{sql}");
            assert_eq!(got, backend_reply(), "{sql}");
        }
    }
    assert_eq!(relay.server.state.edge_cache.stats().current_entries, 0);
    assert_eq!(
        relay.catalog_skipped() + relay.time_travel_skipped() + relay.ambiguous_skipped(),
        2 * refused.len() as u64
    );
    relay.answered_by_backend("SELECT value FROM widgets").await;
    let (node, got) = relay.query("SELECT value FROM widgets").await;
    assert_eq!((node, got), (None, backend_reply()), "control: edge hit");
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), refused.len() * 2 + 1);
}

/// `[routing_hints]` strips every `/*helios:...*/` comment from the
/// forwarded text, so the cache used to never see a leading `cache=skip`
/// and served the read from cache anyway. The client's own text now counts.
#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn forward_simple_query_honours_a_stripped_skip_hint() {
    let (mut relay, backend) = Relay::start(
        |c| c.routing_hints.enabled = true,
        &["SELECT value FROM widgets"],
        2,
    )
    .await;
    // Control: a stripped hint that says nothing about the cache.
    let (node, got) = relay
        .query("/*helios:route=any*/ SELECT value FROM widgets")
        .await;
    assert_eq!((node, got), (None, cached_reply()), "served from cache");

    let puts = relay.cache().stats().puts;
    let (node, got) = relay
        .query("/*helios:cache=skip,route=any*/ SELECT value FROM widgets")
        .await;
    assert_eq!(node.as_deref(), Some(relay.addr.as_str()));
    assert_eq!(
        got,
        backend_reply(),
        "a skipped read is not served from cache"
    );
    assert_eq!(relay.cache().stats().puts, puts, "nor stored");

    // An unhinted miss through the backend is stored, as before.
    let (node, _) = relay.query("SELECT value FROM gizmos").await;
    assert!(node.is_some());
    assert_eq!(relay.cache().stats().puts, puts + 1);
    drop(relay);
    assert_eq!(
        backend.await.unwrap(),
        ["SELECT value FROM widgets", "SELECT value FROM gizmos"],
        "the hint comment was stripped from the forwarded text"
    );
}

/// `cache=bypass` and `cache=none` are skips to the routing parser, which
/// strips them from the forwarded text; the cache used to ignore both words
/// when it read the client's text back, and served the cached row.
#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn forward_simple_query_honours_stripped_skip_synonyms() {
    let (mut relay, backend) = Relay::start(
        |c| c.routing_hints.enabled = true,
        &["SELECT value FROM widgets"],
        2,
    )
    .await;
    let puts = relay.cache().stats().puts;
    for hint in ["/*helios:cache=bypass*/", "/*helios:cache=none*/"] {
        let (node, got) = relay
            .query(&format!("{hint} SELECT value FROM widgets"))
            .await;
        assert_eq!(node.as_deref(), Some(relay.addr.as_str()), "{hint}");
        assert_eq!(got, backend_reply(), "{hint}: not served from cache");
    }
    assert_eq!(relay.cache().stats().puts, puts, "nor stored");
    drop(relay);
    assert_eq!(
        backend.await.unwrap(),
        ["SELECT value FROM widgets", "SELECT value FROM widgets"],
        "the hint comments were stripped from the forwarded text"
    );
}

/// An excluded read is neither looked up nor captured or stored, even with
/// an entry for it already cached; other tables are unaffected.
#[tokio::test]
async fn excluded_read_is_neither_served_nor_captured() {
    let (mut relay, backend) = Relay::start(
        |c| c.cache.exclude_tables = vec!["Widgets".to_string()],
        &["SELECT value FROM widgets", "SELECT value FROM gadgets"],
        2,
    )
    .await;
    let before = relay.cache().stats();
    let (node, got) = relay.query("SELECT value FROM public.widgets").await;
    assert_eq!(node.as_deref(), Some(relay.addr.as_str()));
    assert_eq!(got, backend_reply());
    let (node, got) = relay.query("SELECT value FROM \"widgets\" w").await;
    assert!(node.is_some());
    assert_eq!(got, backend_reply());
    let after = relay.cache().stats();
    assert_eq!(after.puts, before.puts, "not stored");
    assert_eq!(after.total_misses, before.total_misses, "not looked up");
    assert_eq!(relay.excluded(), 2);

    let (node, got) = relay.query("SELECT value FROM gadgets").await;
    assert_eq!((node, got), (None, cached_reply()));
    assert_eq!(relay.excluded(), 2);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

/// The exclusion scan, and `heliosdb_proxy_cache_excluded_total`, cover only
/// reads a result cache would look up: an in-transaction read used to be
/// scanned and counted as excluded although neither cache serves it.
#[tokio::test]
async fn exclusions_count_only_reads_a_cache_would_look_up() {
    let (mut relay, backend) = Relay::start(
        |c| c.cache.exclude_tables = vec!["widgets".to_string()],
        &[],
        2,
    )
    .await;
    relay.session.in_transaction.store(true, Ordering::Relaxed);
    let (node, _) = relay.query("SELECT value FROM widgets").await;
    assert!(node.is_some());
    assert_eq!(relay.excluded(), 0, "an in-transaction read is not cached");
    relay.session.in_transaction.store(false, Ordering::Relaxed);
    let (node, _) = relay.query("SELECT value FROM widgets").await;
    assert!(node.is_some());
    assert_eq!(relay.excluded(), 1);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

/// The forward path's half of the facts' laziness contract
/// (`building_facts_classifies_nothing`): with neither result cache running,
/// a read is classified once, by the write check every route needs. The
/// refusal gate used to run the cacheable-read classifier (a lower-cased
/// copy of the statement and a dozen substring scans) on every read first.
#[tokio::test]
async fn a_read_is_classified_once_without_a_result_cache() {
    let (mut relay, backend) = Relay::start(|c| c.cache.enabled = false, &[], 2).await;
    assert!(relay.server.state.query_cache.is_none());
    assert!(!relay.config.edge.enabled);
    for sql in [
        "SELECT value FROM widgets WHERE id = 1",
        "SELECT setting FROM pg_settings",
    ] {
        let before = super::super::stmt_fact_classifications();
        let (node, _) = relay.query(sql).await;
        assert!(node.is_some(), "{sql}");
        assert_eq!(
            super::super::stmt_fact_classifications() - before,
            1,
            "{sql}: is_write only"
        );
    }
    assert_eq!(relay.catalog_skipped(), 0, "no cache, nothing refused");
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

/// R6-1: a `;` in a backend-ambiguous rest may end a statement for a
/// backend where the journal capture reads none: `SELECT E'\'' ; UPDATE b …`
/// runs the UPDATE with `standard_conforming_strings` on, HeliosDB-Nano ends
/// `/* a /* b */` at its first `*/`, PostgreSQL ends a `--` comment at a
/// lone `\r`, HeliosDB-Lite ends a statement at a `;` inside a comment and
/// reads a quote inside one as the start of a literal, and HeliosDB-Nano
/// knows no dollar tag holding a non-ASCII byte. Read or write, on any
/// backend, its `ReadyForQuery` retires every cached result, counted in
/// `unseen_write_invalidations`. Nothing else sets the signal: a `;` inside
/// a plain literal or a quoted identifier ends no statement, a final `;` has
/// none after it, a comment holding a quote with no `;` after it or whose
/// quotes all close is no ambiguity, and neither is a `$`, a backslash or a
/// comment marker alone.
#[tokio::test]
async fn a_semicolon_in_an_ambiguous_rest_retires_the_cache() {
    const READ: &str = "SELECT v FROM b WHERE id = 1";
    const HIDDEN: [&str; 12] = [
        "SELECT E'\\'' ; UPDATE b SET v = 2",
        "SELECT 1 /* a /* b */ ; DELETE FROM b */",
        "SELECT 1 -- note\r; DELETE FROM b",
        "UPDATE a SET p = 'C:\\' ; UPDATE b SET v = 2",
        "SELECT 1 -- ; UPDATE b SET v = 2",
        "UPDATE a SET v = 1 -- old: x; DELETE FROM b",
        "SELECT 1 -- it's\n, 'a; DELETE FROM b; --'",
        "SELECT 1 /* say \"hi */, 'a\"; DELETE FROM b; --'",
        "SELECT 1 /* ' \" ' \" */, 'x\"; DELETE FROM b; --'",
        "SET app.tag = $\u{e9}$ ; TRUNCATE b ; SELECT 1 FROM t ; SET app.tag = $\u{e9}$",
        "SELECT $\u{e9}$ $$ $\u{e9}$; DELETE FROM b",
        "SELECT $\u{e9}$;$\u{e9}$; UPDATE b SET v = 2",
    ];
    const PLAIN: [&str; 11] = [
        "SELECT 1; SELECT 2",
        "SELECT 'a;b' FROM t",
        "SELECT 'a;b' FROM t /*app*/",
        "SELECT 'a;b', '$' FROM t",
        "SELECT 'a;b', \"x$y\" FROM t -- tagged",
        "SELECT 'C:\\tmp;x' FROM t",
        "SELECT 1; -- done",
        "SELECT * FROM products WHERE name ILIKE '%a;b%' /*controller='search'*/",
        "SELECT * FROM t /*controller='users'*/ WHERE note LIKE '%;%'",
        "SELECT 1 -- done;",
        "SELECT 1 /* it's */ ;",
    ];
    // The backslash-escaped quote is backend-ambiguous, but its only
    // semicolon is trailing in the proxy's reading: there is no hidden later
    // statement that could mutate data and require a whole-cache invalidation.
    const UNREADABLE: &str = "SELECT 'C:\\' ;";
    assert!(!ProxyServer::stmt_has_interior_semicolon(UNREADABLE));
    assert!(crate::sql_text::ambiguous_rest(UNREADABLE).is_some());
    for heliosdb in [false, true] {
        for (sql, hidden, retires) in HIDDEN
            .iter()
            .map(|s| (*s, true, true))
            .chain(PLAIN.iter().map(|s| (*s, false, false)))
            .chain(std::iter::once((UNREADABLE, false, false)))
        {
            let (mut relay, backend) =
                Relay::start(|_| {}, &[READ], 1 + usize::from(retires)).await;
            relay
                .server
                .state
                .heliosdb_backend
                .store(heliosdb, Ordering::Release);
            relay.answered_by_backend(sql).await;
            assert!(
                !relay.session.cache_unseen_write.load(Ordering::Relaxed),
                "{sql:?}: consumed at its ReadyForQuery"
            );
            assert_eq!(
                relay.cache().unseen_write_invalidations(),
                u64::from(hidden),
                "{sql:?}"
            );
            let (node, got) = relay.separate_session_query(READ).await;
            if retires {
                assert_eq!(node.as_deref(), Some(relay.addr.as_str()), "{sql:?}");
            } else {
                assert_eq!((node, got), (None, cached_reply()), "{sql:?}: still served");
            }
            drop(relay);
            assert_eq!(
                backend.await.unwrap().len(),
                1 + usize::from(retires),
                "{sql:?}"
            );
        }
    }
}

/// A `$` inside a name, or a tag starting with a digit, is where the
/// backends part: PostgreSQL reads `a$b$` as a name (and runs the UPDATE
/// after its `;`, which the journal capture, splitting as PostgreSQL does,
/// journals), while HeliosDB-Nano and HeliosDB-Lite open a dollar quote there
/// (`SELECT 1 AS a$$ -- $$; DELETE FROM b` runs the DELETE on Nano, and the
/// capture sees one read). Backend-ambiguous text with a `;`: every cached
/// result is retired at its `ReadyForQuery`. The Nano cases used to retire
/// nothing.
#[tokio::test]
async fn a_dollar_quote_inside_a_name_retires_the_cache() {
    const READ: &str = "SELECT v FROM b WHERE id = 1";
    for sql in [
        "SELECT 1 AS a$b$ ; UPDATE b SET v = 2",
        "SELECT 1 AS a$$ ; UPDATE b SET v = 2; SELECT 1 AS c$$",
        "SELECT 1 AS a$$ -- $$; DELETE FROM b",
        "SELECT 1 AS a$b$ -- $b$; UPDATE b SET v = 2",
        "SELECT $1$ -- $1$; DELETE FROM b",
        "SELECT $1$ ' $1$; DELETE FROM b; --'",
    ] {
        let (mut relay, backend) = Relay::start(|_| {}, &[READ], 2).await;
        relay.answered_by_backend(sql).await;
        relay.answered_by_backend(READ).await;
        assert_eq!(relay.cache().unseen_write_invalidations(), 1, "{sql:?}");
        drop(relay);
        assert_eq!(backend.await.unwrap(), [sql, READ]);
    }
}

/// R6-3 in the journal capture: a statement whose first word lies behind a
/// leading comment PostgreSQL and HeliosDB-Nano end in different places is
/// a write of unknown scope, so its `ReadyForQuery` retires every cached
/// result. The capture used to read PostgreSQL's first word (`SELECT`, or
/// none after an unterminated nested comment) and register nothing, while
/// HeliosDB-Nano ran the write; no `;` follows the ambiguous text, so no
/// unseen-write signal is set either (R6-1).
#[tokio::test]
async fn a_leading_comment_the_backends_end_apart_retires_the_cache() {
    const READ: &str = "SELECT v FROM b WHERE id = 1";
    for sql in [
        "/* a /* b */ UPDATE b SET v = 2 WHERE id = 1",
        "-- c\rSELECT 1\nUPDATE b SET v = 2 WHERE id = 1",
        "/* /* */ UPDATE b SET v = 2 WHERE id = 1 -- */ SELECT 1",
        "/* purge /tmp/* entries */ DELETE FROM b WHERE expired",
        "-- x\rSELECT ' -- \nDELETE FROM b -- '",
        "SELECT 1; /* a /* b */ DELETE FROM b",
        "SELECT 1; /* x /* y */ DELETE FROM b -- */ SELECT 2",
    ] {
        let (mut relay, backend) = Relay::start(|_| {}, &[READ], 2).await;
        relay.answered_by_backend(sql).await;
        relay.answered_by_backend(READ).await;
        assert_eq!(relay.cache().unseen_write_invalidations(), 0, "{sql:?}");
        drop(relay);
        assert_eq!(backend.await.unwrap(), [sql, READ]);
    }
}

/// A write naming a quoted identifier (what Django and Rails send:
/// `INSERT INTO "app_book" …`) used to move only the generation of a table
/// `into`, which the table pattern took from its own optional `INTO`: the
/// cached read of `app_book` was served after the INSERT. Its scope is
/// unknown now, so everything is retired.
#[tokio::test]
async fn a_write_to_a_quoted_name_retires_the_cache() {
    const READ: &str = "SELECT * FROM app_book WHERE id = 1";
    for sql in [
        "INSERT INTO \"app_book\" (\"title\") VALUES ('x') RETURNING \"app_book\".\"id\"",
        "UPDATE public.\"app_book\" SET title = 'y' WHERE id = 1",
    ] {
        let (mut relay, backend) = Relay::start(|_| {}, &[READ], 2).await;
        relay.answered_by_backend(sql).await;
        relay.answered_by_backend(READ).await;
        drop(relay);
        assert_eq!(backend.await.unwrap(), [sql, READ]);
    }
}

/// A write that quotes only a column or a conflict target (ORM text with
/// mixed-case columns), or carries a query-tag comment whose quotes all close
/// next to a `;` inside a literal (sqlcommenter), retires its own table and
/// sets no unseen-write signal: every backend, HeliosDB-Lite's comment-blind
/// splitter included, reads one statement. Each used to retire every cached
/// result, the tagged one twice (an unknown scope and an unseen write).
#[tokio::test]
async fn a_quoted_column_or_a_query_tag_keeps_the_write_targeted() {
    const OTHER: &str = "SELECT v FROM b WHERE id = 1";
    const OWN: &str = "SELECT v FROM t WHERE id = 1";
    for sql in [
        "UPDATE t SET \"lastLogin\" = now() WHERE id = 1",
        "INSERT INTO t (\"orderId\") VALUES (1) ON CONFLICT (\"orderId\") DO NOTHING",
        "/*application='app',action='save'*/ UPDATE t SET note = 'a;b' WHERE id = 1",
    ] {
        let (mut relay, backend) = Relay::start(|_| {}, &[OTHER, OWN], 2).await;
        relay.write_from_another_session(sql).await;
        assert_eq!(relay.cache().unseen_write_invalidations(), 0, "{sql:?}");
        let (node, got) = relay.query(OTHER).await;
        assert_eq!(
            (node, got),
            (None, cached_reply()),
            "{sql:?}: another table's read is still served"
        );
        relay.answered_by_backend(OWN).await;
        drop(relay);
        assert_eq!(backend.await.unwrap(), [sql, OWN]);
    }
}

/// `[edge]` invalidates on a simple-protocol write whatever its first word
/// is behind: a `MERGE` (PostgreSQL's `MERGE INTO … USING …` and
/// HeliosDB-Nano's `MERGE BRANCH`), a write after a leading comment, and a
/// statement after a leading comment the backends end in different places.
/// None used to reach the edge invalidation (its write check read the raw
/// first word and knew no `MERGE`). DDL and a write to a quoted name used to
/// invalidate the wrong tables (a view's base table, a table `into`).
#[cfg(feature = "edge-proxy")]
#[tokio::test]
async fn simple_protocol_writes_the_edge_check_used_to_miss_flush_it() {
    const KV: &str = "SELECT v FROM kv WHERE id = 1";
    const VIEW: &str = "SELECT v FROM kv_v WHERE id = 1";
    for (read, write) in [
        (KV, "MERGE BRANCH fix INTO main"),
        (
            KV,
            "MERGE INTO kv USING src ON kv.id = src.id WHEN MATCHED THEN UPDATE SET v = src.v",
        ),
        (KV, "/* job */ UPDATE kv SET v = 2 WHERE id = 1"),
        (KV, "/* a /* b */ UPDATE kv SET v = 2 WHERE id = 1"),
        (KV, "INSERT INTO \"kv\" VALUES (1)"),
        (VIEW, "CREATE OR REPLACE VIEW kv_v AS SELECT * FROM kv"),
        (
            VIEW,
            "-- v2\nCREATE OR REPLACE VIEW kv_v AS SELECT * FROM kv",
        ),
    ] {
        let (mut relay, backend) = Relay::start(
            |c| {
                c.cache.enabled = false;
                c.edge.enabled = true;
            },
            &[],
            2,
        )
        .await;
        relay.answered_by_backend(read).await;
        let (node, got) = relay.query(read).await;
        assert_eq!((node, got), (None, backend_reply()), "{write:?}: edge hit");
        relay.answered_by_backend(write).await;
        assert_eq!(
            relay.server.state.edge_cache.stats().current_entries,
            0,
            "{write:?}: the read's entry is invalidated"
        );
        drop(relay);
        assert_eq!(backend.await.unwrap(), [read, write]);
    }
}

/// Inside a transaction the unseen write is retired again at the commit
/// (the stage turns unknown); a synthesized `ReadyForQuery` drops the flag.
#[tokio::test]
async fn an_unseen_write_in_a_transaction_retires_everything_at_its_commit() {
    const READ: &str = "SELECT v FROM b WHERE id = 1";
    let (relay, backend) = Relay::start(|_| {}, &[READ], 0).await;
    let shared = crate::cache::CacheContext {
        database: "default".to_string(),
        ..Default::default()
    };
    relay
        .session
        .cache_unseen_write
        .store(true, Ordering::Relaxed);
    let _ = ProxyServer::journal_observe_sync(
        &relay.session,
        &relay.server.state,
        crate::journal_capture::ResponseOutcome::status_only(b'T'),
    );
    assert!(!relay.session.cache_unseen_write.load(Ordering::Relaxed));
    assert!(relay.session.tx_cache_stage.lock().unwrap().unknown);
    assert!(matches!(
        relay.cache().get(READ, &shared).await,
        crate::cache::CacheLookup::Miss
    ));
    relay
        .session
        .cache_unseen_write
        .store(true, Ordering::Relaxed);
    ProxyServer::journal_discard(&relay.session, b'I');
    assert!(!relay.session.cache_unseen_write.load(Ordering::Relaxed));
    drop(relay);
    assert!(backend.await.unwrap().is_empty());
}

/// With only `[edge]` running, a session the edge cache no longer serves
/// (session state, F2) is not scanned or counted either.
#[cfg(feature = "edge-proxy")]
#[tokio::test]
async fn edge_only_exclusions_skip_sessions_the_edge_cache_does_not_serve() {
    let (mut relay, backend) = Relay::start(
        |c| {
            c.cache.enabled = false;
            c.edge.enabled = true;
            c.cache.exclude_tables = vec!["widgets".to_string()];
        },
        &[],
        2,
    )
    .await;
    assert!(relay.server.state.query_cache.is_none());
    relay.session.edge_ineligible.store(true, Ordering::Relaxed);
    relay.query("SELECT value FROM widgets").await;
    assert_eq!(
        relay.excluded(),
        0,
        "the edge cache does not serve the session"
    );
    relay
        .session
        .edge_ineligible
        .store(false, Ordering::Relaxed);
    relay.query("SELECT value FROM widgets").await;
    assert_eq!(relay.excluded(), 1);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

/// A shorter `[[cache.tables]]` TTL caps the edge entry of a read naming
/// the table. Edge entries always lived `[edge] default_ttl_secs`, and the
/// edge lookup runs first, so a table written outside the proxy was served
/// stale for up to that long although its TTL promised less.
#[cfg(feature = "edge-proxy")]
#[tokio::test]
async fn a_shorter_table_ttl_caps_the_edge_entry() {
    let (mut relay, backend) = Relay::start(
        |c| {
            c.cache.enabled = false;
            c.edge.enabled = true;
            c.edge.default_ttl_secs = 60;
            c.cache.tables = vec![
                crate::config::CacheTableToml {
                    name: "Prices".to_string(),
                    ttl_secs: Some(5),
                    exclude: false,
                },
                crate::config::CacheTableToml {
                    name: "slow".to_string(),
                    ttl_secs: Some(600),
                    exclude: false,
                },
            ];
        },
        &[],
        5,
    )
    .await;
    let expires_in = |relay: &Relay, sql: &str| {
        let fp = crate::edge::fingerprint::analyze(sql, "default", "", &[]);
        let key = crate::edge::CacheKey {
            fingerprint: fp.fingerprint,
            params_hash: fp.params_hash,
            database: "default".to_string(),
            user: String::new(),
        };
        let entry = relay.server.state.edge_cache.get(&key).expect("stored");
        entry
            .expires_at
            .saturating_duration_since(std::time::Instant::now())
    };
    for (sql, ttl) in [
        ("SELECT * FROM prices WHERE id = 1", 5),
        // The extraction finds the name behind a schema and a comment.
        (
            "SELECT * FROM gadgets g JOIN public./**/PRICES p ON true",
            5,
        ),
        // Fail-closed: the scan finds a quoted name, which the extraction
        // misses.
        (
            "SELECT * FROM gadgets g JOIN public.\"prices\" p ON true",
            5,
        ),
        // Another table keeps the edge default; a longer table TTL never
        // extends it.
        ("SELECT * FROM gadgets WHERE id = 1", 60),
        ("SELECT * FROM slow WHERE id = 1", 60),
    ] {
        let (node, _) = relay.query(sql).await;
        assert!(node.is_some(), "{sql}");
        let left = expires_in(&relay, sql);
        assert!(
            left <= Duration::from_secs(ttl) && left > Duration::from_secs(ttl - 2),
            "{sql}: {left:?}"
        );
    }
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 5);
}

/// `[cache]` is built once at startup: a SIGHUP keeps the running section
/// (so `live_config` and `/config` stay truthful), except
/// `max_cacheable_response_bytes`, which every read takes from the live
/// config.
#[tokio::test]
async fn a_sighup_reload_keeps_the_running_cache_section() {
    let dir = crate::test_tmp::tempdir();
    let path = dir.path().join("proxy.toml");
    let nodes = "[[nodes]]\nhost = \"pg-p\"\nport = 5432\nrole = \"primary\"\n";
    std::fs::write(
        &path,
        format!("[cache]\nenabled = true\nmax_cacheable_response_bytes = 4096\n{nodes}"),
    )
    .unwrap();
    let path = path.to_string_lossy().into_owned();
    let config = ProxyConfig::from_file(&path).unwrap();
    let running = config.cache.clone();
    let server = ProxyServer::new(config)
        .unwrap()
        .with_config_path(Some(path.clone()));

    std::fs::write(
        &path,
        format!(
            "[cache]\nenabled = true\nmax_cacheable_response_bytes = 8192\n\
             semantic_enabled = true\nexclude_tables = [\"secret\"]\nttl_secs = 9\n\
             l1_max_entries = 7\nl2_max_bytes = 1048576\nl2_compression = \"zstd\"\n\
             heatmap_enabled = true\nheatmap_bucket_secs = 60\n{nodes}"
        ),
    )
    .unwrap();
    server.reload_config().await;
    let live = server.state.live_config.load_full();
    let mut expected = running.clone();
    expected.max_cacheable_response_bytes = 8192;
    assert_eq!(live.cache, expected);
    assert!(!live.cache.semantic_enabled && live.cache.exclude_tables.is_empty());
    assert_eq!(
        (
            live.cache.l1_max_entries,
            live.cache.l2_max_bytes,
            live.cache.l2_compression
        ),
        (
            running.l1_max_entries,
            running.l2_max_bytes,
            crate::config::CacheCompression::None
        ),
        "sizes and compression are startup-only too"
    );
    // The heatmap keys are kept too, and the running cache keeps no heatmap.
    assert!(!live.cache.heatmap_enabled);
    assert_eq!(live.cache.heatmap_bucket_secs, running.heatmap_bucket_secs);
    let qc = server.state.query_cache.as_ref().expect("cache on");
    assert!(qc.heatmap_snapshot().is_none());

    // Only max_cacheable_response_bytes changed: applied, no section kept.
    std::fs::write(
        &path,
        format!("[cache]\nenabled = true\nmax_cacheable_response_bytes = 1024\n{nodes}"),
    )
    .unwrap();
    server.reload_config().await;
    let live = server.state.live_config.load_full();
    assert_eq!(live.cache.max_cacheable_response_bytes, 1024);
    assert_eq!(live.cache.ttl_secs, running.ttl_secs);
}

/// The heatmap sees what the relay does: the first read of a table misses
/// (untracked: nothing of it stored yet) and is stored, the repeat is a hit,
/// a write through the proxy is its invalidation (C-02), and the next read
/// is refused on L1 and L2, misses and is stored again.
#[tokio::test]
async fn the_heatmap_counts_reads_and_writes_through_the_relay() {
    const READ: &str = "SELECT v FROM t WHERE id = 1";
    let (mut relay, backend) = Relay::start(|c| c.cache.heatmap_enabled = true, &[], 3).await;
    relay.answered_by_backend(READ).await;
    let (node, _) = relay.query(READ).await;
    assert_eq!(node, None, "served from the cache");
    relay
        .write_from_another_session("UPDATE t SET v = 2 WHERE id = 1")
        .await;
    relay.answered_by_backend(READ).await;
    let s = relay.cache().heatmap_snapshot().expect("heatmap on");
    assert_eq!(s.untracked_misses, 1, "{s:?}");
    let t = s.tables.iter().find(|t| t.table == "t").expect("t tracked");
    assert_eq!(
        (
            t.hits,
            t.misses,
            t.stores,
            t.invalidations,
            t.stale_rejected
        ),
        (1, 1, 2, 1, 2),
        "{t:?}"
    );
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 3);
}

/// The capture ceiling comes from the live config: a SIGHUP that lowers
/// `max_cacheable_response_bytes` binds connections opened before it (their
/// snapshot still says 4096), and so does raising it again. They used to
/// keep their snapshot's ceiling while the `[edge]` one moved at once.
#[tokio::test]
async fn the_capture_ceiling_follows_the_live_config() {
    let (mut relay, backend) =
        Relay::start(|c| c.cache.max_cacheable_response_bytes = 4096, &[], 2).await;
    let reload = |relay: &Relay, bytes: usize| {
        let state = &relay.server.state;
        let mut next = (*state.live_config.load_full()).clone();
        next.cache.max_cacheable_response_bytes = bytes;
        state.live_config.store(Arc::new(next));
    };
    reload(&relay, backend_reply().len() - 1);
    assert_eq!(relay.config.cache.max_cacheable_response_bytes, 4096);
    let puts = relay.cache().stats().puts;
    let (node, _) = relay.query("SELECT value FROM widgets").await;
    assert!(node.is_some());
    assert_eq!(relay.cache().stats().puts, puts, "over the live ceiling");
    assert_eq!(
        relay
            .server
            .state
            .metrics
            .cache_capture_oversize
            .load(Ordering::Relaxed),
        1
    );
    reload(&relay, 4096);
    let (node, _) = relay.query("SELECT value FROM gadgets").await;
    assert!(node.is_some());
    assert_eq!(relay.cache().stats().puts, puts + 1, "under it again");
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

/// A backend that answers one simple query with `reply`.
async fn backend_answering(listener: TcpListener, reply: Vec<u8>) -> Vec<String> {
    let (mut sock, _) = listener.accept().await.unwrap();
    let sql = read_query(&mut sock).await;
    sock.write_all(&reply).await.unwrap();
    vec![sql]
}

/// With `[cache] l2_compression`, a large read the relay captured is stored
/// in L2 compressed (zstd on the blocking pool), and an L2 hit through the
/// relay sends the client the backend's bytes exactly.
#[tokio::test]
async fn a_compressed_l2_entry_serves_the_backend_bytes() {
    for compression in [
        crate::config::CacheCompression::Lz4,
        crate::config::CacheCompression::Zstd,
    ] {
        let reply = [
            crate::cache::codec::data_rows(64 * 1024).to_vec(),
            wire_frame(b'C', b"SELECT 1000\0"),
            wire_frame(b'Z', b"I"),
        ]
        .concat();
        let served = reply.clone();
        let (mut relay, backend) = Relay::start_with(
            |c| c.cache.l2_compression = compression,
            &[],
            move |listener| tokio::spawn(backend_answering(listener, served)),
        )
        .await;
        let sql = "SELECT id, name, status FROM accounts";
        let (node, got) = relay.query(sql).await;
        assert!(node.is_some(), "the backend answered");
        assert_eq!(got, reply);
        assert!(
            relay.cache().compression_saved_bytes() > 0,
            "{compression:?}: stored compressed"
        );
        // The session's L1 holds the raw bytes; without it the read is an
        // L2 hit, decompressed.
        relay
            .cache()
            .remove_l1_cache(relay.session.id.as_u64_pair().0);
        let hits = relay.cache().stats().l2.hits;
        let (node, got) = relay.query(sql).await;
        assert_eq!(node, None, "served from the cache");
        assert_eq!(got, reply, "{compression:?}: byte-identical");
        assert_eq!(relay.cache().stats().l2.hits, hits + 1);
        drop(relay);
        assert_eq!(backend.await.unwrap(), [sql]);
    }
}

#[test]
fn plain_selects_are_cacheable() {
    assert!(ProxyServer::is_cacheable_read_sql("select v from t"));
    assert!(ProxyServer::is_cacheable_read_sql(
        "  SELECT a, b FROM users WHERE id = 5"
    ));
}

#[test]
fn writes_and_non_selects_are_not_cacheable() {
    assert!(!ProxyServer::is_cacheable_read_sql(
        "insert into t values (1)"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql("update t set v = 1"));
    assert!(!ProxyServer::is_cacheable_read_sql("show search_path"));
}

#[test]
fn locking_and_volatile_selects_are_not_cacheable() {
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select * from t for update"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql("select now()"));
    assert!(!ProxyServer::is_cacheable_read_sql("select random()"));
    assert!(!ProxyServer::is_cacheable_read_sql("select nextval('s')"));
    // set_config mutates GUCs + emits ParameterStatus — replaying
    // from cache would suppress the side effect.
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select set_config('timezone', 'UTC', false) from t"
    ));
}

#[test]
fn multi_statement_strings_are_not_cacheable() {
    // Replaying `SELECT ...; UPDATE ...` would fabricate the
    // UPDATE's CommandComplete while executing nothing.
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select v from t; update t set v = 1"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql("select 1; select 2"));
    // A single trailing semicolon stays cacheable.
    assert!(ProxyServer::is_cacheable_read_sql("select v from t;"));
    assert!(ProxyServer::is_cacheable_read_sql("SELECT v FROM t ; "));
}

#[test]
fn literal_semicolon_or_into_over_rejects_by_design() {
    // G7 (accepted, safe-direction): the multi-statement and SELECT INTO
    // guards scan the RAW text, so a ';' or the word "into" inside a
    // string literal disqualifies an otherwise-cacheable SELECT. This
    // over-rejection is DELIBERATE and hit-rate-only — the raw scan is
    // the sole defense against multi-statement replay fabrication (a
    // literal-stripping pre-pass would misjudge `'x\'; UPDATE ...'` under
    // standard_conforming_strings and reopen that hole), and a real
    // SELECT INTO is protocol-indistinguishable from a plain SELECT.
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select v from t where url = 'a;b=c'"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select v from t where body like '%go into space%'"
    ));
    // A real SELECT INTO (it creates a table) must never be cached.
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select * into snapshot from t"
    ));
}

#[test]
fn select_into_is_not_cacheable() {
    // SELECT ... INTO creates a table (CREATE TABLE AS synonym);
    // a cache replay would silently skip the DDL.
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select * into report_tmp from src"
    ));
    // Word-boundary: newline/tab-delimited INTO is caught too.
    assert!(!ProxyServer::is_cacheable_read_sql(
        "SELECT *\nINTO report_tmp\nFROM src"
    ));
    // ...but an identifier merely containing "into" is not.
    assert!(ProxyServer::is_cacheable_read_sql(
        "select into_total from t"
    ));
}

/// Regression for the single-lowercase-pass rewrite of the FOR
/// UPDATE/FOR SHARE + VOLATILE-token checks: every needle must still
/// be matched case-insensitively regardless of how the caller casts
/// the keyword, exactly as the old per-needle `contains_ci` scan did.
#[test]
fn locking_and_volatile_checks_stay_case_insensitive() {
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select * from t FOR UPDATE"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select * from t For Update"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select * from t for share"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select * from t FOR SHARE"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql("SELECT NOW()"));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select CURRENT_TIMESTAMP"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select GEN_RANDOM_UUID()"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "SELECT Set_Config('timezone', 'UTC', false)"
    ));
}

/// Volatile / session-scoped functions the original list missed (Sprinter
/// 87c5caf119f8): each one's result changes between calls or between
/// sessions, so a cached read of it would serve a stale or foreign value.
#[test]
fn volatile_functions_missing_from_the_old_list_refuse_the_cache() {
    for sql in [
        "SELECT LOCALTIME",
        "SELECT localtimestamp",
        "SELECT localtime()",
        "select transaction_timestamp()",
        "select timeofday()",
        "select txid_current()",
        "select txid_current_if_assigned()",
        "select txid_current_snapshot()",
        "select pg_current_xact_id()",
        "select pg_current_xact_id_if_assigned()",
        "select pg_current_snapshot()",
        "select setseed(0.5)",
        "select currval('s')",
        "select lastval()",
        "select pg_backend_pid()",
        "select inet_client_addr()",
        "select inet_client_port()",
        "select inet_server_addr()",
        "select inet_server_port()",
        "select current_setting('search_path')",
        "SELECT current_user",
        "select current_role",
        "select session_user",
    ] {
        assert!(!ProxyServer::is_cacheable_read_sql(sql), "{sql}");
    }
}

/// The special timestamp input literals resolve against the clock at parse
/// time (`'now'::timestamptz` is `now()` in disguise).
#[test]
fn special_timestamp_literals_refuse_the_cache() {
    for sql in [
        "SELECT 'now'::timestamptz",
        "select timestamp 'today'",
        "select date 'tomorrow'",
        "select 'yesterday'::date",
        "select v from t where ts > 'now'",
    ] {
        assert!(!ProxyServer::is_cacheable_read_sql(sql), "{sql}");
    }
}

/// The new families match regardless of letter case, like the old ones.
#[test]
fn new_volatile_families_match_case_insensitively() {
    assert!(!ProxyServer::is_cacheable_read_sql("SELECT LOCALTIMESTAMP"));
    assert!(!ProxyServer::is_cacheable_read_sql("select Txid_Current()"));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "SELECT PG_BACKEND_PID()"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "SELECT 'NOW'::timestamptz"
    ));
    assert!(!ProxyServer::is_cacheable_read_sql(
        "select Inet_Client_Addr()"
    ));
}

/// Reads that merely contain a name fragment, or a quoted word that is not
/// one of the special literals, stay cacheable.
#[test]
fn reads_without_volatile_functions_stay_cacheable() {
    assert!(ProxyServer::is_cacheable_read_sql(
        "select lastname, setup, txid from t where s = 'nowhere'"
    ));
    assert!(ProxyServer::is_cacheable_read_sql(
        "select currency, timeofday_label from t where k = 'epoch'"
    ));
    assert!(ProxyServer::is_cacheable_read_sql(
        "select v from t where name = 'Tomorrowland' and inet_note = 'x'"
    ));
}

/// Non-ASCII bytes in the SQL text must not panic the lowercasing
/// buffer (`to_ascii_lowercase` only touches ASCII bytes, so UTF-8
/// validity is preserved) and must not be case-folded — same
/// byte-for-byte semantics as the old `contains_ci`.
#[test]
fn non_ascii_sql_is_handled_safely() {
    assert!(ProxyServer::is_cacheable_read_sql(
        "select name from café where city = 'Zürich'"
    ));
    // A non-ASCII volatile-token lookalike must not be flagged —
    // "NÓW(" is not "now(" under byte-for-byte comparison.
    assert!(ProxyServer::is_cacheable_read_sql("select NÓW() from t"));
}

/// A backend whose startup `server_version` names HeliosDB sets the sticky
/// flag (R5-1), once; PostgreSQL's, or another parameter naming HeliosDB,
/// does not.
#[test]
fn a_heliosdb_server_version_sets_the_sticky_flag() {
    let mut config = test_config();
    config.cache.enabled = true;
    config.cache.extended_protocol = crate::config::ExtendedProtocolCache::On;
    let server = ProxyServer::new(config).unwrap();
    let state = &server.state;
    let qc = state.query_cache.as_ref().unwrap();
    let flag = || state.heliosdb_backend.load(Ordering::Acquire);
    let pg = [
        wire_frame(b'S', b"application_name\0HeliosDB Nano\0"),
        wire_frame(b'S', b"server_version\x0018.4\0"),
        wire_frame(b'K', &[0, 0, 0, 7, 0, 0, 0, 9]),
        wire_frame(b'Z', b"I"),
    ]
    .concat();
    ProxyServer::note_backend_startup(state, "pg:5432", &pg);
    assert!(!flag() && !qc.heliosdb_backend());
    // A truncated frame list is read as far as it goes.
    ProxyServer::note_backend_startup(state, "pg:5432", &pg[..pg.len() - 3]);
    assert!(!flag());
    let nano = [
        wire_frame(b'S', b"server_version\x0016.0 (HeliosDB Nano 4.41.0)\0"),
        wire_frame(b'Z', b"I"),
    ]
    .concat();
    ProxyServer::note_backend_startup(state, "nano:5432", &nano);
    assert!(flag() && qc.heliosdb_backend());
    // Sticky: another backend, or another HeliosDB one, changes nothing.
    ProxyServer::note_backend_startup(state, "pg:5432", &pg);
    ProxyServer::note_parameter_status(
        state,
        "lite:5432",
        &wire_frame(b'S', b"server_version\x0017.0 (HeliosDB-Lite 2.0)\0"),
    );
    assert!(flag() && qc.heliosdb_backend());
}

/// A HeliosDB startup sets the query cache's flag even when the
/// server-wide one is already set (another connection's startup swapped it
/// and has not reached the cache yet): the second connection then never
/// answers a read with the cache keying the PostgreSQL way.
#[test]
fn a_heliosdb_startup_sets_the_cache_flag_when_the_server_flag_is_set() {
    let mut config = test_config();
    config.cache.enabled = true;
    config.cache.extended_protocol = crate::config::ExtendedProtocolCache::On;
    let server = ProxyServer::new(config).unwrap();
    let state = &server.state;
    let qc = state.query_cache.as_ref().unwrap();
    // The first connection's swap, caught before its cache call.
    state.heliosdb_backend.store(true, Ordering::Release);
    assert!(!qc.heliosdb_backend());
    ProxyServer::note_parameter_status(
        state,
        "nano-2:5432",
        &wire_frame(b'S', b"server_version\x0016.0 (HeliosDB Nano 4.41.0)\0"),
    );
    assert!(qc.heliosdb_backend(), "set by the second connection");
}

/// With `semantic_match = "canonical"`, a paraphrase is a canonical L3 hit
/// until a backend reports HeliosDB; from then on the tier neither serves
/// nor stores (the read counts as ineligible and reaches the backend).
#[tokio::test]
async fn a_heliosdb_backend_turns_the_canonical_tier_off_in_the_relay() {
    let hinted = "SELECT value FROM widgets WHERE id = 1 /*helios:cache=semantic*/";
    let paraphrase = "select value from widgets as w where id = 1 /*helios:cache=semantic*/";
    let (mut relay, backend) = Relay::start(
        |c| {
            c.cache.semantic_enabled = true;
            c.cache.semantic_match = crate::config::SemanticMatch::Canonical;
        },
        &[hinted],
        2,
    )
    .await;
    let (node, got) = relay.query(paraphrase).await;
    assert_eq!((node, got), (None, cached_reply()), "PostgreSQL: L3 hit");
    let nano = wire_frame(b'S', b"server_version\x0016.0 (HeliosDB Nano 4.41.0)\0");
    ProxyServer::note_parameter_status(&relay.server.state, "nano:5432", &nano);
    let l3 = relay.cache().semantic_cache().unwrap().clone();
    let ineligible = l3.health().ineligible;
    relay.answered_by_backend(paraphrase).await;
    assert_eq!(l3.health().ineligible, ineligible + 1);
    relay
        .answered_by_backend("SELECT value FROM widgets WHERE id = 2 /*helios:cache=semantic*/")
        .await;
    assert_eq!(l3.len(), 1, "nothing stored after the flag");
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

/// The session's backend reports HeliosDB while a read is in flight (its
/// first connection, dialed for that read): the edge key was made the
/// PostgreSQL way before forwarding, so the response is not stored under it.
/// The next read stores under the verbatim key and is then served.
#[cfg(feature = "edge-proxy")]
#[tokio::test]
async fn an_edge_key_made_before_the_heliosdb_flag_is_not_stored() {
    let state_slot: Arc<std::sync::OnceLock<Arc<ServerState>>> = Arc::default();
    let slot = state_slot.clone();
    let (mut relay, backend) = Relay::start_with(
        |c| {
            c.cache.enabled = false;
            c.edge.enabled = true;
        },
        &[],
        move |listener| {
            tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut seen = Vec::new();
                for i in 0..2 {
                    seen.push(read_query(&mut sock).await);
                    if i == 0 {
                        let nano =
                            wire_frame(b'S', b"server_version\x0016.0 (HeliosDB Nano 4.41.0)\0");
                        ProxyServer::note_parameter_status(
                            slot.get().expect("state"),
                            "nano:5432",
                            &nano,
                        );
                    }
                    sock.write_all(&backend_reply()).await.unwrap();
                }
                seen
            })
        },
    )
    .await;
    assert!(state_slot.set(relay.server.state.clone()).is_ok());
    let sql = "SELECT value FROM widgets WHERE id = 1";
    relay.answered_by_backend(sql).await;
    assert_eq!(
        relay.server.state.edge_cache.stats().current_entries,
        0,
        "keyed before the flag: not stored"
    );
    relay.answered_by_backend(sql).await;
    let (node, _) = relay.query(sql).await;
    assert_eq!(node, None, "keyed after it: stored and served");
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

/// Once a backend reported HeliosDB, the edge key keeps comments and
/// whitespace, and the entries keyed before are dropped: a read with a
/// trailing comment is not served the comment-free read's entry
/// (HeliosDB-Nano's point-lookup fast path declines a statement holding a
/// comment, and its planner reads another table for `Post`).
#[cfg(feature = "edge-proxy")]
#[tokio::test]
async fn a_heliosdb_backend_keys_the_edge_cache_as_written() {
    let plain = "SELECT * FROM Post WHERE id = 1";
    let commented = "SELECT * FROM Post WHERE id = 1 /* orm */";
    let (mut relay, backend) = Relay::start(
        |c| {
            c.cache.enabled = false;
            c.edge.enabled = true;
        },
        &[],
        4,
    )
    .await;
    relay.answered_by_backend(plain).await;
    let (node, _) = relay.query(commented).await;
    assert_eq!(node, None, "PostgreSQL: one key");
    let nano = wire_frame(b'S', b"server_version\x0016.0 (HeliosDB Nano 4.41.0)\0");
    ProxyServer::note_parameter_status(&relay.server.state, "nano:5432", &nano);
    assert_eq!(
        relay.server.state.edge_cache.stats().current_entries,
        0,
        "dropped"
    );
    relay.answered_by_backend(plain).await;
    relay.answered_by_backend(commented).await;
    relay
        .answered_by_backend("SELECT * FROM Post WHERE id = 1  ")
        .await;
    let (node, _) = relay.query(plain).await;
    assert_eq!(node, None, "the same text is still served");
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 4);
}

// ---- the cache_refresh hint and refresh-ahead (P3) ----

/// `/*helios:cache_refresh*/` used to be parsed and ignored: the read was
/// served from cache. It now reaches the backend even with an entry cached
/// for its own text (L1) and the statement (L2), and the fresh result is
/// stored, so other texts of the statement are served it from L2.
#[tokio::test]
async fn a_cache_refresh_hint_reaches_the_backend_and_refills() {
    const READ: &str = "SELECT value FROM widgets";
    let hinted = "SELECT value FROM widgets /*helios:cache_refresh*/";
    let (mut relay, backend) = Relay::start(|_| {}, &[READ], 2).await;
    relay.prefill_l1(hinted).await;
    let puts = relay.cache().stats().puts;
    relay.answered_by_backend(hinted).await;
    assert_eq!(relay.cache().stats().puts, puts + 1, "the result is stored");
    assert_eq!(relay.cache().refresh_hints(), 1);
    let (node, got) = relay.query(READ).await;
    assert_eq!((node, got), (None, backend_reply()), "L2 holds the refill");
    relay.answered_by_backend(hinted).await;
    assert_eq!(relay.cache().refresh_hints(), 2);
    drop(relay);
    assert_eq!(backend.await.unwrap(), [hinted, hinted]);
}

/// The relay's guards come before the hint: an excluded, an in-transaction
/// and an uncacheable (volatile) read with it reach the backend, are not
/// stored, and the cache is not even consulted (nothing counted).
#[tokio::test]
async fn a_cache_refresh_hint_keeps_the_relay_guards() {
    let reads = [
        "SELECT value FROM payroll /*helios:cache_refresh*/",
        "SELECT value FROM widgets /*helios:cache_refresh*/",
        "SELECT now() FROM widgets /*helios:cache_refresh*/",
    ];
    let (mut relay, backend) = Relay::start(
        |c| c.cache.exclude_tables = vec!["payroll".to_string()],
        &[],
        reads.len(),
    )
    .await;
    relay.answered_by_backend(reads[0]).await;
    assert_eq!(relay.excluded(), 1);
    relay.session.in_transaction.store(true, Ordering::Relaxed);
    relay.answered_by_backend(reads[1]).await;
    relay.session.in_transaction.store(false, Ordering::Relaxed);
    relay.answered_by_backend(reads[2]).await;
    assert_eq!(relay.cache().stats().puts, 0, "nothing stored");
    assert_eq!(
        relay.cache().refresh_hints(),
        0,
        "the cache was not consulted"
    );
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), reads.len());
}

/// `cache=refresh` is a refresh to the routing parser too, which strips a
/// leading one from the forwarded text; the cache reads it back from the
/// client's text, and the refill lands under the forwarded (plain) text.
#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn forward_simple_query_honours_a_stripped_refresh_hint() {
    const READ: &str = "SELECT value FROM widgets";
    let (mut relay, backend) = Relay::start(|c| c.routing_hints.enabled = true, &[READ], 1).await;
    relay.prefill_l1(READ).await;
    let (node, got) = relay
        .query("/*helios:cache=refresh*/ SELECT value FROM widgets")
        .await;
    assert_eq!(node.as_deref(), Some(relay.addr.as_str()));
    assert_eq!(got, backend_reply());
    let (node, got) = relay.query(READ).await;
    assert_eq!(
        (node, got),
        (None, backend_reply()),
        "its L1 copy refreshed"
    );
    drop(relay);
    assert_eq!(backend.await.unwrap(), [READ], "the comment was stripped");
}

/// The hot key of the refresh-ahead tests.
const HOT: &str = "SELECT value FROM hot WHERE id = 1";

/// A backend accepting any number of connections that answers each simple
/// query with [`backend_reply`] after `delay`, counting the queries.
async fn counting_backend(listener: TcpListener, delay: Duration, reads: Arc<AtomicUsize>) {
    while let Ok((mut sock, _)) = listener.accept().await {
        let reads = Arc::clone(&reads);
        tokio::spawn(async move {
            let mut head = [0u8; 5];
            while sock.read_exact(&mut head).await.is_ok() {
                let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize - 4;
                let mut body = vec![0u8; len];
                if sock.read_exact(&mut body).await.is_err() {
                    return;
                }
                reads.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(delay).await;
                if sock.write_all(&backend_reply()).await.is_err() {
                    return;
                }
            }
        });
    }
}

/// One client of [`HotKey`]: its own session, backend connection and
/// client socket.
struct HotClient {
    session: Arc<ClientSession>,
    conns: ConnMap,
    client: crate::client_tls::ClientStream,
    peer: TcpStream,
}

/// Many sessions of one relay reading [`HOT`], against a
/// [`counting_backend`]; the shared entry prefilled with [`cached_reply`].
struct HotKey {
    _server: ProxyServer,
    state: Arc<ServerState>,
    config: Arc<ProxyConfig>,
    addr: String,
    clients: Vec<HotClient>,
    backend_reads: Arc<AtomicUsize>,
}

impl HotKey {
    async fn start(tune: impl FnOnce(&mut ProxyConfig), clients: usize, delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let backend_reads = Arc::new(AtomicUsize::new(0));
        tokio::spawn(counting_backend(
            listener,
            delay,
            Arc::clone(&backend_reads),
        ));
        let mut config = ProxyConfig {
            listen_address: "127.0.0.1:0".to_string(),
            ..Default::default()
        };
        config.add_node(&addr, "primary").unwrap();
        config.cache.enabled = true;
        config.cache.extended_protocol = crate::config::ExtendedProtocolCache::On;
        config.cache.trust_backend_read_effects = true;
        // Scripted backends in generic query-cache tests expect exact SQL sequences;
        // dedicated PX-F05 tests below enable `Catalog` against `catalog_backend`.
        config.cache.dependency_resolution = Some(crate::config::DependencyResolution::Off);
        tune(&mut config);
        config.validate().unwrap();
        let server = ProxyServer::new(config.clone()).unwrap();
        let shared = crate::cache::CacheContext {
            database: "default".to_string(),
            ..Default::default()
        };
        server
            .state
            .query_cache
            .as_ref()
            .expect("cache on")
            .put(
                HOT,
                &shared,
                bytes::Bytes::from(cached_reply()),
                1,
                Duration::ZERO,
            )
            .await;
        let mut hot_clients = Vec::with_capacity(clients);
        for _ in 0..clients {
            let mut conns = ConnMap::default();
            let mut backend_conn = BackendConn::new(TcpStream::connect(&addr).await.unwrap());
            backend_conn.cache_scope_test_override = Some([0; 32]);
            conns.insert(addr.clone(), backend_conn);
            let (client_raw, peer) = pair().await;
            hot_clients.push(HotClient {
                session: make_test_session(),
                conns,
                client: crate::client_tls::ClientStream::Plain(client_raw),
                peer,
            });
        }
        Self {
            state: Arc::clone(&server.state),
            _server: server,
            config: Arc::new(config),
            addr,
            clients: hot_clients,
            backend_reads,
        }
    }

    /// Every client reads [`HOT`] at once, each on its own task: per client,
    /// whether the backend answered it and the bytes it received.
    async fn wave(&mut self) -> Vec<(bool, Vec<u8>)> {
        self.wave_of(HOT).await
    }

    /// [`Self::wave`] of `sql`.
    async fn wave_of(&mut self, sql: &'static str) -> Vec<(bool, Vec<u8>)> {
        let tasks: Vec<_> = self
            .clients
            .drain(..)
            .map(|mut c| {
                let state = Arc::clone(&self.state);
                let config = Arc::clone(&self.config);
                let addr = self.addr.clone();
                tokio::spawn(async move {
                    let msg = QueryMessage {
                        query: sql.to_string(),
                    }
                    .encode();
                    let mut fault = None;
                    let (node, sent) = ProxyServer::forward_simple_query(
                        ForwardCtx {
                            client: &mut c.client,
                            conns: &mut c.conns,
                            current_node: Some(addr.as_str()),
                            reads: &ReadRouting::OFF,
                            session: &c.session,
                            state: &state,
                            config: &config,
                            fault: &mut fault,
                            continues_cycle: None,
                        },
                        &msg,
                    )
                    .await
                    .unwrap();
                    let mut got = vec![0u8; sent as usize];
                    c.peer.read_exact(&mut got).await.unwrap();
                    (c, (node.is_some(), got))
                })
            })
            .collect();
        let mut outcomes = Vec::with_capacity(tasks.len());
        for task in tasks {
            let (client, outcome) = task.await.unwrap();
            self.clients.push(client);
            outcomes.push(outcome);
        }
        outcomes
    }

    fn backend_reads(&self) -> usize {
        self.backend_reads.load(Ordering::SeqCst)
    }

    fn cache(&self) -> &crate::cache::QueryCache {
        self.state.query_cache.as_deref().unwrap()
    }
}

/// The number of clients of a wave the backend answered.
fn refills(wave: &[(bool, Vec<u8>)]) -> usize {
    wave.iter().filter(|(by_backend, _)| *by_backend).count()
}

const HOT_CLIENTS: usize = 16;
/// Long enough that every client's read of a wave is decided while the
/// backend is still answering the first one.
const HOT_BACKEND_DELAY: Duration = Duration::from_millis(500);

/// Without refresh-ahead, a hot key's expiry sends every client to the
/// backend at once: one miss per client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hot_key_stampedes_the_backend_at_expiry_without_refresh_ahead() {
    let mut hot = HotKey::start(|c| c.cache.ttl_secs = 1, HOT_CLIENTS, HOT_BACKEND_DELAY).await;
    let filled = tokio::time::Instant::now();
    let wave = hot.wave().await;
    assert_eq!(refills(&wave), 0);
    tokio::time::sleep_until(filled + Duration::from_millis(1200)).await;
    let wave = hot.wave().await;
    assert_eq!(refills(&wave), HOT_CLIENTS, "every client missed");
    assert_eq!(hot.backend_reads(), HOT_CLIENTS);
    assert_eq!(hot.cache().refresh_ahead_stats().claims, 0);
}

/// With `refresh_ahead_ratio`, many clients reading a hot key across its
/// refresh point cost the backend exactly one read per refresh window: one
/// client refills it while the others are served the current entry, and
/// nobody misses when the first entry's TTL ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_ahead_refills_a_hot_key_once_per_window() {
    // TTL 3 s, refresh point 1.8 s.
    let mut hot = HotKey::start(
        |c| {
            c.cache.ttl_secs = 3;
            c.cache.refresh_ahead_ratio = 0.6;
        },
        HOT_CLIENTS,
        HOT_BACKEND_DELAY,
    )
    .await;
    let filled = tokio::time::Instant::now();
    // Every client reads it once (an L1 copy each).
    let wave = hot.wave().await;
    assert_eq!(refills(&wave), 0);
    assert!(wave.iter().all(|(_, got)| *got == cached_reply()));

    // Past the refresh point, before the end.
    tokio::time::sleep_until(filled + Duration::from_millis(1900)).await;
    let wave = hot.wave().await;
    let refilled = tokio::time::Instant::now();
    assert_eq!(refills(&wave), 1, "one client refilled the entry");
    for (by_backend, got) in &wave {
        let expected = if *by_backend {
            backend_reply()
        } else {
            cached_reply()
        };
        assert_eq!(got, &expected, "the others were served the current entry");
    }
    assert_eq!(hot.backend_reads(), 1);

    // Past the first entry's end: every client is served the refill, from
    // its L1 copy or from L2; nobody misses.
    tokio::time::sleep_until(filled + Duration::from_millis(3200)).await;
    let wave = hot.wave().await;
    assert_eq!(refills(&wave), 0, "no stampede at expiry");
    assert!(wave.iter().all(|(_, got)| *got == backend_reply()));
    assert_eq!(hot.backend_reads(), 1);

    // The refill's own refresh window: one more read.
    tokio::time::sleep_until(refilled + Duration::from_millis(1900)).await;
    let wave = hot.wave().await;
    assert_eq!(refills(&wave), 1);
    assert_eq!(hot.backend_reads(), 2);
    assert_eq!(
        hot.cache().refresh_ahead_stats(),
        crate::cache::RefreshAheadStats {
            claims: 2,
            completed: 2,
            abandoned: 0
        }
    );
}

/// Writes through the HTTP `/sql`, MCP and GraphQL gateways retire the
/// PG-wire query cache's entries for the tables they write (C-02 for the
/// gateways, Sprinter 6a0c6c34d27a): the gateways run SQL on their own
/// backend clients, which the relay's journal capture never sees.
mod gateway_writes {
    use super::*;

    /// The read the relay cache was prefilled with.
    pub(super) const READ: &str = "SELECT value FROM widgets";
    /// A write of its table.
    pub(super) const WRITE: &str = "UPDATE widgets SET value = 2 WHERE id = 1";
    /// Marks a statement the gateway backend fails.
    const FAIL: &str = "/* fail */";

    /// A PG-wire backend for the gateways' pooled clients: every connection
    /// gets `AuthenticationOk` + `ReadyForQuery`, then each simple query, or
    /// `Parse` to `Sync` batch of the extended protocol, a
    /// one-row result (a `SELECT`), an `ErrorResponse` (a text holding
    /// [`FAIL`]) or a command tag (anything else). The texts it ran are
    /// recorded.
    async fn gateway_backend(listener: TcpListener, seen: Arc<parking_lot::Mutex<Vec<String>>>) {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut len = [0u8; 4];
                if sock.read_exact(&mut len).await.is_err() {
                    return;
                }
                let mut startup = vec![0u8; u32::from_be_bytes(len) as usize - 4];
                if sock.read_exact(&mut startup).await.is_err() {
                    return;
                }
                let hello = [
                    wire_frame(b'R', &0u32.to_be_bytes()),
                    wire_frame(b'Z', b"I"),
                ]
                .concat();
                if sock.write_all(&hello).await.is_err() {
                    return;
                }
                let mut parsed = String::new();
                loop {
                    let mut head = [0u8; 5];
                    if sock.read_exact(&mut head).await.is_err() {
                        return;
                    }
                    let n = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize - 4;
                    let mut body = vec![0u8; n];
                    if sock.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let sql = match head[0] {
                        b'Q' => String::from_utf8_lossy(&body[..n.saturating_sub(1)]).into_owned(),
                        b'P' => {
                            let text = body.split(|&b| b == 0).nth(1).unwrap_or_default();
                            parsed = String::from_utf8_lossy(text).into_owned();
                            continue;
                        }
                        b'B' | b'D' | b'E' => continue,
                        b'S' => std::mem::take(&mut parsed),
                        _ => return,
                    };
                    let verb = sql
                        .split_whitespace()
                        .next()
                        .unwrap_or("")
                        .to_ascii_uppercase();
                    seen.lock().push(sql.clone());
                    let reply = if sql.contains(FAIL) {
                        [
                            wire_frame(b'E', b"SERROR\0C57014\0Mcanceling statement\0\0"),
                            wire_frame(b'Z', b"I"),
                        ]
                        .concat()
                    } else if verb == "SELECT" {
                        let mut desc = 1u16.to_be_bytes().to_vec();
                        desc.extend_from_slice(b"value\0");
                        desc.extend_from_slice(&0u32.to_be_bytes());
                        desc.extend_from_slice(&0u16.to_be_bytes());
                        desc.extend_from_slice(&25u32.to_be_bytes());
                        desc.extend_from_slice(&(-1i16).to_be_bytes());
                        desc.extend_from_slice(&(-1i32).to_be_bytes());
                        desc.extend_from_slice(&0u16.to_be_bytes());
                        let mut row = 1u16.to_be_bytes().to_vec();
                        row.extend_from_slice(&1u32.to_be_bytes());
                        row.push(b'1');
                        [
                            wire_frame(b'T', &desc),
                            wire_frame(b'D', &row),
                            wire_frame(b'C', b"SELECT 1\0"),
                            wire_frame(b'Z', b"I"),
                        ]
                        .concat()
                    } else {
                        [
                            wire_frame(b'C', format!("{verb} 1\0").as_bytes()),
                            wire_frame(b'Z', b"I"),
                        ]
                        .concat()
                    };
                    if sock.write_all(&reply).await.is_err() {
                        return;
                    }
                }
            });
        }
    }

    /// A gateway backend on a loopback port, and the texts it ran.
    pub(super) async fn start_gateway_backend() -> (u16, Arc<parking_lot::Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        tokio::spawn(gateway_backend(listener, seen.clone()));
        (port, seen)
    }

    /// One HTTP exchange with a gateway connection handler: `serve` gets the
    /// accepted socket and its peer; the raw response is returned.
    pub(super) async fn http_exchange<F, Fut>(serve: F, request: String) -> String
    where
        F: FnOnce(TcpStream, SocketAddr) -> Fut,
        Fut: std::future::Future<Output = crate::Result<()>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        let task = tokio::spawn(serve(server, peer));
        client.write_all(request.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        task.await.unwrap().unwrap();
        String::from_utf8(buf).unwrap()
    }

    pub(super) fn post(path: &str, body: &str) -> String {
        format!(
            "POST {path} HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    /// A relay with [`READ`] in the shared cache, and a first read of it
    /// served from cache (which also puts it in this session's L1).
    async fn cached_relay(queries: usize) -> (Relay, tokio::task::JoinHandle<Vec<String>>) {
        let (mut relay, backend) = Relay::start(|_| {}, &[READ], queries).await;
        let (node, got) = relay.query(READ).await;
        assert_eq!((node, got), (None, cached_reply()), "served from cache");
        (relay, backend)
    }

    /// Run `sql` through the HTTP gateway with the daemon's gateway policy;
    /// its backend must run exactly that. The gateway's response.
    async fn http_gateway_runs(relay: &Relay, sql: &str) -> String {
        let (port, seen) = start_gateway_backend().await;
        let cfg = Arc::new(crate::config::HttpGatewayConfig {
            backend_port: port,
            ..Default::default()
        });
        let policy = Arc::new(relay.server.gateway_policy());
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let body = serde_json::json!({ "query": sql }).to_string();
        let resp = http_exchange(
            move |stream, peer| {
                crate::http_gateway::HttpGateway::handle(
                    stream,
                    peer,
                    cfg,
                    pool,
                    Arc::new(tokio::sync::Semaphore::new(4)),
                    policy,
                    crate::http_gateway::HttpSqlCache::default(),
                )
            },
            post("/sql", &body),
        )
        .await;
        assert_eq!(*seen.lock(), [sql]);
        resp
    }

    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn http_gateway_reuses_only_complete_safe_reads() {
        let (relay, _backend) = cached_relay(0).await;
        let cache = relay.server.state.query_cache.clone().unwrap();
        let (port, seen) = start_gateway_backend().await;
        let cfg = Arc::new(crate::config::HttpGatewayConfig {
            backend_port: port,
            ..Default::default()
        });
        let policy = Arc::new(relay.server.gateway_policy());
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(0));

        let body = serde_json::json!({ "query": READ }).to_string();
        let request = |array_mode: bool| {
            let header = if array_mode {
                "Neon-Array-Mode: true\r\n"
            } else {
                ""
            };
            format!(
                "POST /sql HTTP/1.1\r\n{header}Content-Length: {}\r\n\r\n{body}",
                body.len()
            )
        };

        for (trust_backend_read_effects, array_mode) in [
            (false, false),
            (false, false),
            (true, false),
            (true, false),
            (true, true),
        ] {
            let cfg = cfg.clone();
            let pool = pool.clone();
            let policy = policy.clone();
            let cache = cache.clone();
            let response = http_exchange(
                move |stream, peer| {
                    crate::http_gateway::HttpGateway::handle(
                        stream,
                        peer,
                        cfg,
                        pool,
                        Arc::new(tokio::sync::Semaphore::new(4)),
                        policy,
                        crate::http_gateway::HttpSqlCache {
                            cache: Some(cache),
                            trust_backend_read_effects,
                            ..Default::default()
                        },
                    )
                },
                request(array_mode),
            )
            .await;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            assert!(
                response.contains(if array_mode {
                    "\"rowAsArray\":true"
                } else {
                    "\"rowAsArray\":false"
                }),
                "{response}"
            );
        }

        assert_eq!(
            *seen.lock(),
            [READ, READ, READ, READ],
            "untrusted broad read bypasses; trusted identical key hits; array mode is isolated"
        );
    }

    /// An `UPDATE` through `POST /sql` retires the cached read of its table:
    /// the next PG-wire read goes to the backend (L2 and the session's L1).
    #[tokio::test]
    async fn http_gateway_write_retires_a_cached_pg_wire_read() {
        let (mut relay, backend) = cached_relay(1).await;
        let before = crate::cache::generations::gateway_write_invalidations(
            crate::gateway_policy::GatewayKind::Http,
        );
        let resp = http_gateway_runs(&relay, WRITE).await;
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
        assert!(
            crate::cache::generations::gateway_write_invalidations(
                crate::gateway_policy::GatewayKind::Http
            ) > before
        );
        relay.answered_by_backend(READ).await;
        drop(relay);
        assert_eq!(backend.await.unwrap(), [READ]);
    }

    /// Control: a read through the gateway retires nothing.
    #[tokio::test]
    async fn http_gateway_read_keeps_the_cached_pg_wire_read() {
        let (mut relay, _backend) = cached_relay(0).await;
        let resp = http_gateway_runs(&relay, READ).await;
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
        let (node, got) = relay.query(READ).await;
        assert_eq!((node, got), (None, cached_reply()), "still cached");
    }

    /// An `UPDATE` through the MCP `query` tool (`read_only = false`) retires
    /// the cached read of its table.
    #[tokio::test]
    async fn mcp_gateway_write_retires_a_cached_pg_wire_read() {
        let (mut relay, backend) = cached_relay(1).await;
        let (port, seen) = start_gateway_backend().await;
        let cfg = crate::config::McpConfig {
            backend_port: port,
            read_only: false,
            ..Default::default()
        };
        let policy = Arc::new(relay.server.gateway_policy());
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let shared = crate::mcp::McpServer::new(cfg, None, pool)
            .with_policy(policy)
            .into_shared();
        let body = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "query", "arguments": { "sql": WRITE } }
        })
        .to_string();
        let resp = http_exchange(
            move |stream, peer| crate::mcp::McpServer::handle_connection(stream, peer, shared),
            post("/", &body),
        )
        .await;
        assert!(resp.contains("\"isError\":false"), "{resp}");
        assert_eq!(*seen.lock(), [WRITE]);
        relay.answered_by_backend(READ).await;
        drop(relay);
        assert_eq!(backend.await.unwrap(), [READ]);
    }

    /// A write statement on the GraphQL engine's statement path (the one
    /// every generated statement takes) retires the cached read of its table.
    #[cfg(feature = "graphql-gateway")]
    #[tokio::test]
    async fn graphql_gateway_write_retires_a_cached_pg_wire_read() {
        let (mut relay, backend) = cached_relay(1).await;
        let (port, seen) = start_gateway_backend().await;
        let cfg = crate::config::GraphqlGatewayConfig {
            backend_port: port,
            ..Default::default()
        };
        let policy = Arc::new(relay.server.gateway_policy());
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let gw = crate::graphql_gateway::GraphqlGateway::new(cfg, pool).with_policy(policy);
        gw.execute_sql_for_test(WRITE).await.unwrap();
        assert_eq!(*seen.lock(), [WRITE]);
        relay.answered_by_backend(READ).await;
        drop(relay);
        assert_eq!(backend.await.unwrap(), [READ]);
    }

    /// With every cache off there are no write generations: the relay
    /// captures nothing for them and the gateways' policy carries no
    /// writes. With `[cache]` on the generations are the query cache's.
    #[test]
    fn generations_exist_only_with_a_cache() {
        let off = ProxyServer::new(test_config()).unwrap();
        assert!(off.state.table_generations.is_none());
        assert!(!ProxyServer::cache_needs_capture(&off.state));
        assert!(!format!("{:?}", off.gateway_policy()).contains("cache_writes: true"));

        let mut config = test_config();
        config.cache.enabled = true;
        config.cache.extended_protocol = crate::config::ExtendedProtocolCache::On;
        let on = ProxyServer::new(config).unwrap();
        let generations = on.state.table_generations.as_ref().expect("cache on");
        let qc = on.state.query_cache.as_ref().expect("cache on");
        assert!(Arc::ptr_eq(generations, qc.generations()));
        assert!(ProxyServer::cache_needs_capture(&on.state));
        assert!(format!("{:?}", on.gateway_policy()).contains("cache_writes: true"));
    }

    /// A write the gateway sent that failed on the backend still retires the
    /// cached read: one that timed out may have committed, so the outcome
    /// does not matter.
    #[tokio::test]
    async fn a_failed_gateway_write_still_retires_the_cached_read() {
        let (mut relay, backend) = cached_relay(1).await;
        let failing = format!("{WRITE} {FAIL}");
        let resp = http_gateway_runs(&relay, &failing).await;
        assert!(resp.starts_with("HTTP/1.1 400"), "{resp}");
        relay.answered_by_backend(READ).await;
        drop(relay);
        assert_eq!(backend.await.unwrap(), [READ]);
    }

    /// A write of another table leaves the cached read served.
    #[tokio::test]
    async fn a_gateway_write_of_another_table_keeps_the_cached_read() {
        let (mut relay, _backend) = cached_relay(0).await;
        relay
            .server
            .gateway_policy()
            .note_statement(
                "UPDATE gadgets SET value = 2",
                crate::gateway_policy::GatewayKind::Mcp,
            )
            .await;
        let (node, got) = relay.query(READ).await;
        assert_eq!((node, got), (None, cached_reply()), "still cached");
    }
}

/// The MCP tool-result cache through the gateway (Sprinter 20bcc218385f):
/// served on a repeat, retired by writes through the PG-wire relay (with or
/// without `[cache]`), isolated per principal and tenant, behind the request
/// policies, and absent (no `_meta`) when off.
mod mcp_tool_cache {
    use super::gateway_writes::{http_exchange, post, start_gateway_backend, READ, WRITE};
    use super::*;

    /// A relay whose config also runs the MCP gateway with its tool cache;
    /// `[cache]` as `query_cache` says (nothing prefilled).
    async fn relay_with_tool_cache(
        query_cache: bool,
        queries: usize,
        tune: impl FnOnce(&mut ProxyConfig),
    ) -> (Relay, tokio::task::JoinHandle<Vec<String>>) {
        Relay::start(
            move |c| {
                c.cache.enabled = query_cache;
                c.cache.extended_protocol = crate::config::ExtendedProtocolCache::On;
                c.mcp.enabled = true;
                c.mcp.tool_cache_enabled = true;
                c.mcp.trust_backend_read_effects = true;
                tune(c);
            },
            &[],
            queries,
        )
        .await
    }

    /// The daemon's MCP gateway on a gateway backend at `port`: its policy
    /// (or `policy`) and tool cache, `cfg` tuned.
    fn mcp_gateway(
        relay: &Relay,
        port: u16,
        policy: Option<crate::gateway_policy::GatewayPolicy>,
        tune: impl FnOnce(&mut crate::config::McpConfig),
    ) -> Arc<crate::mcp::McpShared> {
        let mut cfg = crate::config::McpConfig {
            enabled: true,
            backend_port: port,
            read_only: false,
            tool_cache_enabled: true,
            trust_backend_read_effects: true,
            ..Default::default()
        };
        tune(&mut cfg);
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        crate::mcp::McpServer::new(cfg, None, pool)
            .with_policy(Arc::new(
                policy.unwrap_or_else(|| relay.server.gateway_policy()),
            ))
            .with_tool_cache(relay.server.state.mcp_tool_cache.clone())
            .into_shared()
    }

    /// One `tools/call` (with `headers`): the JSON-RPC response.
    async fn call(
        shared: &Arc<crate::mcp::McpShared>,
        headers: &str,
        tool: &str,
        arguments: serde_json::Value,
    ) -> serde_json::Value {
        let body = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": tool, "arguments": arguments }
        })
        .to_string();
        let request = post("/", &body).replacen("\r\n", &format!("\r\n{headers}"), 1);
        let shared = shared.clone();
        let resp = http_exchange(
            move |stream, peer| crate::mcp::McpServer::handle_connection(stream, peer, shared),
            request,
        )
        .await;
        let (_, json) = resp.split_once("\r\n\r\n").expect("an HTTP body");
        serde_json::from_str(json).unwrap_or_else(|e| panic!("{e}: {resp}"))
    }

    async fn query(shared: &Arc<crate::mcp::McpShared>, sql: &str) -> serde_json::Value {
        call(shared, "", "query", serde_json::json!({ "sql": sql })).await
    }

    fn cache_meta(resp: &serde_json::Value) -> &serde_json::Value {
        &resp["result"]["_meta"]["heliosdb.com/cache"]
    }

    /// A repeated read is served from the tool cache with the same content;
    /// a PG-wire write of its table retires it, with `[cache]` off: the
    /// generations exist for the tool cache alone and the relay captures
    /// writes for it.
    #[tokio::test]
    async fn a_pg_wire_write_retires_a_tool_cache_entry_without_the_query_cache() {
        let (mut relay, backend) = relay_with_tool_cache(false, 1, |_| {}).await;
        assert!(relay.server.state.query_cache.is_none());
        assert!(relay.server.state.table_generations.is_some());
        assert!(ProxyServer::cache_needs_capture(&relay.server.state));
        let (port, seen) = start_gateway_backend().await;
        let mcp = mcp_gateway(&relay, port, None, |_| {});

        let miss = query(&mcp, READ).await;
        assert_eq!(miss["result"]["isError"], false, "{miss}");
        assert_eq!(
            *cache_meta(&miss),
            serde_json::json!({"hit": false, "stored": true})
        );
        let hit = query(&mcp, READ).await;
        assert_eq!(cache_meta(&hit)["hit"], true, "{hit}");
        assert_eq!(hit["result"]["content"], miss["result"]["content"]);
        assert_eq!(seen.lock().len(), 1, "the hit did not reach the backend");

        relay.answered_by_backend(WRITE).await;
        let after = query(&mcp, READ).await;
        assert_eq!(cache_meta(&after)["hit"], false, "{after}");
        assert_eq!(seen.lock().len(), 2);
        drop(relay);
        assert_eq!(backend.await.unwrap(), [WRITE]);
    }

    /// With `[cache]` on too, the two caches share one clock: a PG-wire
    /// write retires the tool cache's entry, and an MCP write retires both.
    #[tokio::test]
    async fn the_query_cache_and_the_tool_cache_share_the_generations() {
        let (mut relay, backend) = relay_with_tool_cache(true, 1, |_| {}).await;
        let generations = relay.server.state.table_generations.clone().unwrap();
        assert!(Arc::ptr_eq(
            &generations,
            relay
                .server
                .state
                .query_cache
                .as_ref()
                .unwrap()
                .generations()
        ));
        let (port, seen) = start_gateway_backend().await;
        let mcp = mcp_gateway(&relay, port, None, |_| {});
        query(&mcp, READ).await;
        assert_eq!(cache_meta(&query(&mcp, READ).await)["hit"], true);
        relay.answered_by_backend(WRITE).await;
        assert_eq!(cache_meta(&query(&mcp, READ).await)["hit"], false);
        // An MCP write moves the shared generations.
        let before = generations.generation_of(&["widgets".to_string()]);
        let w = query(&mcp, WRITE).await;
        assert_eq!(
            *cache_meta(&w),
            serde_json::json!({"hit": false, "stored": false, "skipped": "write"})
        );
        assert!(generations.generation_of(&["widgets".to_string()]) > before);
        assert_eq!(cache_meta(&query(&mcp, READ).await)["hit"], false);
        assert_eq!(seen.lock().len(), 4);
        drop(relay);
        assert_eq!(backend.await.unwrap(), [WRITE]);
    }

    /// DDL through the PG-wire listener (unknown scope: the global
    /// generation) makes `list_tables` fresh; a table write does not.
    #[tokio::test]
    async fn ddl_through_the_relay_makes_list_tables_fresh() {
        let (mut relay, _backend) = relay_with_tool_cache(false, 2, |_| {}).await;
        let (port, seen) = start_gateway_backend().await;
        let mcp = mcp_gateway(&relay, port, None, |_| {});
        let list = || call(&mcp, "", "list_tables", serde_json::json!({}));
        assert_eq!(cache_meta(&list().await)["stored"], true);
        assert_eq!(cache_meta(&list().await)["hit"], true);
        relay.answered_by_backend(WRITE).await;
        assert_eq!(cache_meta(&list().await)["hit"], true, "a write is no DDL");
        relay
            .answered_by_backend("CREATE TABLE gadgets (id int)")
            .await;
        assert_eq!(cache_meta(&list().await)["hit"], false);
        assert_eq!(seen.lock().len(), 2);
    }

    /// Two principals never share an entry, nor do two tenants of one.
    #[tokio::test]
    async fn principals_are_isolated() {
        let (relay, _backend) = relay_with_tool_cache(false, 0, |_| {}).await;
        let (port, seen) = start_gateway_backend().await;
        let principal = |id: &str, token: &str| crate::config::McpPrincipal {
            id: id.into(),
            token: token.into(),
        };
        let mcp = mcp_gateway(&relay, port, None, |c| {
            c.principals = vec![principal("etl", "t-etl"), principal("bi", "t-bi")];
        });
        let sql = serde_json::json!({ "sql": READ });
        let as_etl = "Authorization: Bearer t-etl\r\n";
        let as_bi = "Authorization: Bearer t-bi\r\n";
        assert_eq!(
            cache_meta(&call(&mcp, as_etl, "query", sql.clone()).await)["hit"],
            false
        );
        assert_eq!(
            cache_meta(&call(&mcp, as_bi, "query", sql.clone()).await)["hit"],
            false
        );
        assert_eq!(
            cache_meta(&call(&mcp, as_etl, "query", sql.clone()).await)["hit"],
            true
        );
        assert_eq!(
            cache_meta(&call(&mcp, as_bi, "query", sql).await)["hit"],
            true
        );
        assert_eq!(seen.lock().len(), 2);
        let usage = relay
            .server
            .state
            .mcp_tool_cache
            .as_ref()
            .unwrap()
            .owner_usage();
        let owners: Vec<&str> = usage.iter().map(|u| u.principal.as_str()).collect();
        assert_eq!(owners, ["bi", "etl"]);
    }

    #[cfg(feature = "multi-tenancy")]
    #[tokio::test]
    async fn tenants_are_isolated() {
        use crate::multi_tenancy::{
            IsolationStrategy, MultiTenancyConfig, TenantConfig, TenantId, TenantManagerBuilder,
        };
        let (relay, _backend) = relay_with_tool_cache(false, 0, |_| {}).await;
        let tm = TenantManagerBuilder::new()
            .config(MultiTenancyConfig {
                enabled: true,
                ..Default::default()
            })
            .build();
        for t in ["acme", "globex"] {
            tm.register_tenant(TenantConfig::new(
                TenantId::new(t),
                IsolationStrategy::row("public", "tid"),
            ));
        }
        let policy = relay
            .server
            .gateway_policy()
            .with_tenancy(Arc::new(tm), "X-Helios-Tenant".into());
        let (port, seen) = start_gateway_backend().await;
        let mcp = mcp_gateway(&relay, port, Some(policy), |c| {
            c.tenant_header = "X-Helios-Tenant".into();
        });
        let sql = serde_json::json!({ "sql": READ });
        let acme = "X-Helios-Tenant: acme\r\n";
        let globex = "X-Helios-Tenant: globex\r\n";
        assert_eq!(
            cache_meta(&call(&mcp, acme, "query", sql.clone()).await)["hit"],
            false
        );
        assert_eq!(
            cache_meta(&call(&mcp, globex, "query", sql.clone()).await)["hit"],
            false
        );
        assert_eq!(
            cache_meta(&call(&mcp, acme, "query", sql).await)["hit"],
            true
        );
        assert_eq!(
            seen.lock().len(),
            2,
            "same text, another tenant: another entry"
        );
    }

    /// `[multi_tenancy]` active-query cap with the tool cache: the permit
    /// bounds backend work, so a hit (which runs nothing on the backend) is
    /// served while the tenant is at its cap; a miss and a `fresh` read need
    /// the backend, take the permit, and are refused at the cap, never
    /// stored. Once the permit returns, a miss runs again.
    #[cfg(feature = "multi-tenancy")]
    #[tokio::test]
    async fn a_hit_takes_no_tenant_active_query_permit() {
        use crate::gateway_policy::GatewayTenant;
        let (relay, _backend) = relay_with_tool_cache(false, 0, |_| {}).await;
        // acme: an active-query cap of 1 that refuses at once.
        let policy = Arc::new(crate::gateway_policy::capped_tenancy_policy(
            "X-Helios-Tenant",
        ));
        let (port, seen) = start_gateway_backend().await;
        let cfg = crate::config::McpConfig {
            enabled: true,
            backend_port: port,
            read_only: false,
            tool_cache_enabled: true,
            trust_backend_read_effects: true,
            tenant_header: "X-Helios-Tenant".into(),
            ..Default::default()
        };
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let mcp = crate::mcp::McpServer::new(cfg, None, pool)
            .with_policy(policy.clone())
            .with_tool_cache(relay.server.state.mcp_tool_cache.clone())
            .into_shared();
        let acme = "X-Helios-Tenant: acme\r\n";
        let other_read = "SELECT id FROM widgets";

        let miss = call(&mcp, acme, "query", serde_json::json!({ "sql": READ })).await;
        assert_eq!(miss["result"]["isError"], false, "{miss}");
        assert_eq!(cache_meta(&miss)["stored"], true, "{miss}");

        // acme's only permit is held, as by an in-flight request.
        let in_flight = policy
            .admit_tenant_query(Some(&GatewayTenant("acme".into())))
            .await
            .unwrap();
        assert!(in_flight.is_some());

        let hit = call(&mcp, acme, "query", serde_json::json!({ "sql": READ })).await;
        assert_eq!(hit["result"]["isError"], false, "{hit}");
        assert_eq!(cache_meta(&hit)["hit"], true, "{hit}");
        assert_eq!(hit["result"]["content"], miss["result"]["content"]);

        for args in [
            serde_json::json!({ "sql": other_read }),
            serde_json::json!({ "sql": READ, "fresh": true }),
        ] {
            let r = call(&mcp, acme, "query", args).await;
            assert_eq!(r["result"]["isError"], true, "{r}");
            assert!(
                r["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("too many active queries for tenant \"acme\""),
                "{r}"
            );
            assert_eq!(cache_meta(&r)["stored"], false, "{r}");
        }
        assert_eq!(
            seen.lock().len(),
            1,
            "only the first miss ran on the backend"
        );

        drop(in_flight);
        let r = call(
            &mcp,
            acme,
            "query",
            serde_json::json!({ "sql": other_read }),
        )
        .await;
        assert_eq!(r["result"]["isError"], false, "{r}");
        assert_eq!(cache_meta(&r)["stored"], true, "{r}");
        assert_eq!(seen.lock().len(), 2);
    }

    /// A hit still consumes a rate-limit token: once the burst is spent the
    /// cached read is refused like any other.
    #[cfg(feature = "rate-limiting")]
    #[tokio::test]
    async fn hits_consume_rate_limit_tokens() {
        let (relay, _backend) = relay_with_tool_cache(false, 0, |_| {}).await;
        let limiter = Arc::new(crate::rate_limit::RateLimiter::new(
            crate::rate_limit::RateLimitConfig::builder()
                .enabled(true)
                .default_qps(1)
                .default_burst(2)
                .build(),
        ));
        let policy = relay
            .server
            .gateway_policy()
            .with_rate_limiter(limiter, crate::config::RateLimitKeyBy::User);
        let (port, seen) = start_gateway_backend().await;
        let mcp = mcp_gateway(&relay, port, Some(policy), |_| {});
        let mut refused = None;
        for i in 0..20 {
            let r = query(&mcp, READ).await;
            if r["result"]["isError"] == true {
                refused = Some((i, r));
                break;
            }
        }
        let (i, r) = refused.expect("the burst runs out");
        assert!(
            i >= 2,
            "the miss and a hit were admitted, then the burst ran out"
        );
        assert!(
            r["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("rate limit"),
            "{r}"
        );
        assert!(
            r["result"]["_meta"].is_null(),
            "a refusal never reached the cache"
        );
        assert_eq!(
            seen.lock().len(),
            1,
            "every admitted call after the first was a hit"
        );
    }

    /// A refused statement never reaches the cache, `explain` is never
    /// cached, and `fresh` reads the backend and refreshes the entry.
    #[tokio::test]
    async fn refusals_explain_and_fresh() {
        let (relay, _backend) = relay_with_tool_cache(false, 0, |_| {}).await;
        let (port, seen) = start_gateway_backend().await;
        let mcp = mcp_gateway(&relay, port, None, |c| c.read_only = true);
        let cache = relay.server.state.mcp_tool_cache.clone().unwrap();
        let refused = query(&mcp, "DELETE FROM widgets").await;
        assert_eq!(refused["result"]["isError"], true);
        assert!(refused["result"]["_meta"].is_null());
        assert_eq!(cache.entries(), 0);
        assert_eq!(cache.stats_json()["misses"]["query"], 0);
        assert!(seen.lock().is_empty(), "never sent");

        for _ in 0..2 {
            let e = call(&mcp, "", "explain", serde_json::json!({ "sql": READ })).await;
            assert_eq!(e["result"]["isError"], false, "{e}");
            assert!(e["result"]["_meta"].is_null());
        }
        let explains = seen
            .lock()
            .iter()
            .filter(|s| s.starts_with("EXPLAIN"))
            .count();
        assert_eq!(explains, 2);

        query(&mcp, READ).await;
        let fresh = call(
            &mcp,
            "",
            "query",
            serde_json::json!({ "sql": READ, "fresh": true }),
        )
        .await;
        assert_eq!(
            *cache_meta(&fresh),
            serde_json::json!({"hit": false, "stored": true, "skipped": "fresh"})
        );
        assert_eq!(cache_meta(&query(&mcp, READ).await)["hit"], true);
        let reads = seen.lock().iter().filter(|s| s.as_str() == READ).count();
        assert_eq!(reads, 2, "the first read and the fresh one");
    }

    /// With the tool cache off nothing changes: no `_meta`, and the tool
    /// catalog has no `fresh`; on, `query` and `list_tables` take `fresh`
    /// and say how old a result may be.
    #[tokio::test]
    async fn the_cache_off_leaves_responses_unchanged() {
        let (relay, _backend) = Relay::start(|_| {}, &[], 0).await;
        assert!(relay.server.state.mcp_tool_cache.is_none());
        let (port, seen) = start_gateway_backend().await;
        let mcp = mcp_gateway(&relay, port, None, |c| c.tool_cache_enabled = false);
        for _ in 0..2 {
            let r = query(&mcp, READ).await;
            assert_eq!(r["result"]["isError"], false);
            assert!(r["result"].get("_meta").is_none(), "{r}");
        }
        assert_eq!(seen.lock().len(), 2);
        let list = |shared: &Arc<crate::mcp::McpShared>| {
            let shared = shared.clone();
            async move {
                let body = r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#;
                let resp = http_exchange(
                    move |stream, peer| {
                        crate::mcp::McpServer::handle_connection(stream, peer, shared)
                    },
                    post("/", body),
                )
                .await;
                let (_, json) = resp.split_once("\r\n\r\n").unwrap();
                serde_json::from_str::<serde_json::Value>(json).unwrap()
            }
        };
        let off = list(&mcp).await;
        assert!(off["result"]["tools"][0]["inputSchema"]["properties"]["fresh"].is_null());

        let (relay, _backend) = relay_with_tool_cache(false, 0, |_| {}).await;
        let on = list(&mcp_gateway(&relay, port, None, |_| {})).await;
        for i in [0usize, 1] {
            let tool = &on["result"]["tools"][i];
            assert_eq!(
                tool["inputSchema"]["properties"]["fresh"]["type"],
                "boolean"
            );
            assert!(
                tool["description"].as_str().unwrap().contains("s late"),
                "{tool}"
            );
        }
        assert!(on["result"]["tools"][2]["inputSchema"]["properties"]["fresh"].is_null());
    }
}

/// `EXPLAIN ANALYZE` runs the statement it explains: a write under it retires
/// the cached reads of its table as the bare write does (the relay used to
/// classify it as a read, so the cached read stayed stale).
#[tokio::test]
async fn explain_analyze_of_a_write_retires_the_cached_read() {
    const READ: &str = "SELECT v FROM kv WHERE id = 1";
    for sql in [
        "EXPLAIN ANALYZE UPDATE kv SET v = 2 WHERE id = 1",
        "explain analyse update kv set v = 2 where id = 1",
        "EXPLAIN (ANALYZE, COSTS OFF) UPDATE kv SET v = 2 WHERE id = 1",
    ] {
        let (mut relay, backend) = Relay::start(|_| {}, &[READ], 2).await;
        let (node, got) = relay.query(READ).await;
        assert_eq!((node, got), (None, cached_reply()), "{sql:?}: cached first");
        relay.answered_by_backend(sql).await;
        relay.answered_by_backend(READ).await;
        drop(relay);
        assert_eq!(backend.await.unwrap(), [sql, READ], "{sql:?}");
    }
}

/// `EXPLAIN` without ANALYZE executes nothing: the cached read is kept.
#[tokio::test]
async fn explain_without_analyze_keeps_the_cached_read() {
    const READ: &str = "SELECT v FROM kv WHERE id = 1";
    const PLAN: &str = "EXPLAIN UPDATE kv SET v = 2 WHERE id = 1";
    let (mut relay, backend) = Relay::start(|_| {}, &[READ], 1).await;
    relay.answered_by_backend(PLAN).await;
    let (node, got) = relay.query(READ).await;
    assert_eq!(
        (node, got),
        (None, cached_reply()),
        "the plan kept the read"
    );
    drop(relay);
    assert_eq!(backend.await.unwrap(), [PLAN]);
}

/// The edge home's write invalidation (the relay's edge check) also covers an
/// EXPLAIN ANALYZE write, as the fingerprint of the statement it runs.
#[cfg(feature = "edge-proxy")]
#[tokio::test]
async fn explain_analyze_write_invalidates_the_edge_entry() {
    const READ: &str = "SELECT v FROM kv WHERE id = 1";
    const WRITE: &str = "EXPLAIN ANALYZE UPDATE kv SET v = 2 WHERE id = 1";
    let (mut relay, backend) = Relay::start(
        |c| {
            c.cache.enabled = false;
            c.edge.enabled = true;
        },
        &[],
        2,
    )
    .await;
    relay.answered_by_backend(READ).await;
    let (node, got) = relay.query(READ).await;
    assert_eq!((node, got), (None, backend_reply()), "edge hit");
    relay.answered_by_backend(WRITE).await;
    assert_eq!(
        relay.server.state.edge_cache.stats().current_entries,
        0,
        "the read's edge entry is invalidated"
    );
    drop(relay);
    assert_eq!(backend.await.unwrap(), [READ, WRITE]);
}

#[tokio::test]
async fn cache_startup_identity_frames_and_sorts_every_parameter() {
    async fn identity(params: &[(&str, &str)]) -> [u8; 32] {
        let session = make_test_session();
        for (key, value) in params {
            session
                .variables
                .write()
                .await
                .insert((*key).into(), (*value).into());
        }
        *ProxyServer::cache_startup_namespace(&session).await
    }
    let a = identity(&[
        ("user", "alice"),
        ("options", "-c search_path=a"),
        ("application_name", "tenant-a"),
    ])
    .await;
    assert_eq!(
        a,
        identity(&[
            ("application_name", "tenant-a"),
            ("options", "-c search_path=a"),
            ("user", "alice")
        ])
        .await
    );
    for params in [
        vec![
            ("user", "alice"),
            ("options", "-c search_path=b"),
            ("application_name", "tenant-a"),
        ],
        vec![
            ("user", "alice"),
            ("options", "-c search_path=a"),
            ("application_name", "tenant-b"),
        ],
        vec![
            ("user", "alice"),
            ("options", "-c search_path=a"),
            ("application_name", "tenant-a"),
            ("custom", "x"),
        ],
    ] {
        assert_ne!(a, identity(&params).await);
    }
    assert_ne!(
        identity(&[("ab", "c")]).await,
        identity(&[("a", "bc")]).await
    );
}

#[test]
fn result_cache_context_gate_refuses_unknown_side_effects() {
    for sql in [
        "SET ROLE tenant_a",
        "RESET ALL",
        "DISCARD ALL",
        "CREATE TEMP TABLE t(id int)",
        "SELECT set_config('app.tenant','a',false)",
        "SELECT hidden_mutator()",
        "INSERT INTO t VALUES(1)",
        "SELECT 1; SET ROLE tenant_a",
        "/* normal read */ SELECT count(*) FROM widgets",
    ] {
        assert!(ProxyServer::cache_context_may_change(sql), "{sql}");
    }
    for sql in ["SELECT value FROM widgets", "SELECT 1"] {
        assert!(!ProxyServer::cache_context_may_change(sql), "{sql}");
    }
}

#[tokio::test]
async fn cache_context_change_refuses_previous_l1_and_stays_sticky() {
    let (mut relay, backend) = Relay::start(|_| {}, &[], 3).await;
    let sql = "SELECT value FROM widgets";
    assert!(relay.query(sql).await.0.is_some());
    assert!(
        relay.query(sql).await.0.is_none(),
        "control read must hit L1"
    );
    relay.query("SET search_path = private").await;
    assert!(relay.session.cache_ineligible.load(Ordering::Relaxed));
    assert!(
        relay.query(sql).await.0.is_some(),
        "old L1 result cannot answer"
    );
    assert_eq!(
        relay
            .server
            .state
            .metrics
            .policy
            .query_cache_context_bypassed
            .load(Ordering::Relaxed),
        1
    );
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 3);
}

#[test]
fn cache_call_identity_guard_does_not_trust_builtin_names() {
    for sql in [
        "SELECT abs(-1)",
        "SELECT public.abs(1)",
        "SELECT abs('opaque'::text)",
        "SELECT pg_catalog.count(*) FROM widgets",
        "SELECT hidden_mutator /* trivia */ ()",
        "EXPLAIN SELECT hidden_mutator()",
    ] {
        assert!(
            ProxyServer::cache_context_may_change(sql),
            "unverified call: {sql}"
        );
    }
    for sql in ["SELECT value FROM widgets WHERE id = 1", "SELECT 1"] {
        assert!(
            !ProxyServer::cache_context_may_change(sql),
            "plain read: {sql}"
        );
    }
}

fn effective_scope_reply(path: &str) -> Vec<u8> {
    let mut desc = 3u16.to_be_bytes().to_vec();
    for name in ["name", "setting", "description"] {
        desc.extend_from_slice(name.as_bytes());
        desc.push(0);
        desc.extend_from_slice(&0u32.to_be_bytes());
        desc.extend_from_slice(&0u16.to_be_bytes());
        desc.extend_from_slice(&25u32.to_be_bytes());
        desc.extend_from_slice(&(-1i16).to_be_bytes());
        desc.extend_from_slice(&(-1i32).to_be_bytes());
        desc.extend_from_slice(&0u16.to_be_bytes());
    }
    let mut wire = wire_frame(b'T', &desc);
    for (name, value) in [
        ("search_path", path),
        ("row_security", "on"),
        ("DateStyle", "ISO, MDY"),
        ("TimeZone", "UTC"),
        ("client_encoding", "UTF8"),
        ("standard_conforming_strings", "on"),
        ("server_version", "18.4"),
    ] {
        let mut row = 3u16.to_be_bytes().to_vec();
        for part in [name, value, ""] {
            row.extend_from_slice(&(part.len() as i32).to_be_bytes());
            row.extend_from_slice(part.as_bytes());
        }
        wire.extend(wire_frame(b'D', &row));
    }
    wire.extend(wire_frame(b'C', b"SHOW\0"));
    wire.extend(wire_frame(b'Z', b"I"));
    wire
}

async fn scope_script(
    listener: TcpListener,
    responses: Vec<(&'static str, Vec<u8>)>,
) -> Vec<String> {
    let (mut sock, _) = listener.accept().await.unwrap();
    let mut seen = Vec::new();
    for (expected, reply) in responses {
        let sql = read_query(&mut sock).await;
        assert_eq!(sql, expected);
        seen.push(sql);
        sock.write_all(&reply).await.unwrap();
    }
    seen
}

/// [`scope_script`], then the socket stays open until the proxy closes it,
/// and nothing more may arrive on it (a pooled connection outlives the
/// script; a reset or a proof the script does not expect fails the test).
#[cfg(feature = "pool-modes")]
async fn scope_script_held(
    listener: TcpListener,
    responses: Vec<(&'static str, Vec<u8>)>,
) -> Vec<String> {
    let (mut sock, _) = listener.accept().await.unwrap();
    let mut seen = Vec::new();
    for (expected, reply) in responses {
        let sql = read_query(&mut sock).await;
        assert_eq!(sql, expected);
        seen.push(sql);
        sock.write_all(&reply).await.unwrap();
    }
    let mut more = [0u8; 1];
    let n = sock.read(&mut more).await.unwrap_or(0);
    assert_eq!(n, 0, "the proxy sent more than the script expects");
    seen
}

#[tokio::test]
async fn effective_scope_change_cannot_reuse_same_client_l1() {
    const SQL: &str = "SELECT value FROM widgets";
    let script = vec![
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, backend_reply()),
        ("SHOW ALL", effective_scope_reply("schema_a")),
        ("SHOW ALL", effective_scope_reply("schema_a")),
        ("SHOW ALL", effective_scope_reply("schema_b")),
        (SQL, cached_reply()),
        ("SHOW ALL", effective_scope_reply("schema_b")),
        ("SHOW ALL", effective_scope_reply("schema_b")),
    ];
    let (mut relay, backend) = Relay::start_with(
        // The per-read proof (2.2 behaviour) sees a change between reads.
        |c| c.cache.proof_ttl_ms = 0,
        &[],
        |listener| tokio::spawn(scope_script(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    assert_eq!(relay.query(SQL).await.1, backend_reply());
    let (node, first_hit) = relay.query(SQL).await;
    assert!(node.is_none(), "equal scope must produce a real cache hit");
    assert_eq!(first_hit, backend_reply());
    let (node, changed) = relay.query(SQL).await;
    assert!(
        node.is_some(),
        "a different effective scope must execute natively"
    );
    assert_eq!(changed, cached_reply());
    let (node, second_hit) = relay.query(SQL).await;
    assert!(node.is_none(), "new scope must also retain cache hits");
    assert_eq!(second_hit, cached_reply());
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 8);
}

#[tokio::test]
async fn effective_scope_change_during_native_read_declines_fill() {
    const SQL: &str = "SELECT value FROM widgets";
    let script = vec![
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, backend_reply()),
        ("SHOW ALL", effective_scope_reply("schema_b")),
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, cached_reply()),
        ("SHOW ALL", effective_scope_reply("schema_a")),
    ];
    let (mut relay, backend) = Relay::start_with(
        // The per-read proof (2.2 behaviour) sees a change between reads.
        |c| c.cache.proof_ttl_ms = 0,
        &[],
        |listener| tokio::spawn(scope_script(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    assert_eq!(relay.query(SQL).await.1, backend_reply());
    let (node, reply) = relay.query(SQL).await;
    assert!(
        node.is_some(),
        "unstable execution scope must not populate L1/L2"
    );
    assert_eq!(reply, cached_reply());
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 6);
}

#[tokio::test]
async fn effective_scope_unsupported_reply_drains_and_executes_natively() {
    const SQL: &str = "SELECT value FROM widgets";
    let mut unsupported = wire_frame(b'E', b"SERROR\0C0A000\0Munsupported\0\0");
    unsupported.extend(wire_frame(b'Z', b"I"));
    let script = vec![
        ("SHOW ALL", unsupported),
        (SQL, backend_reply()),
        (SQL, backend_reply()),
    ];
    let (mut relay, backend) = Relay::start_with(
        |_| {},
        &[SQL],
        |listener| tokio::spawn(scope_script(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    for _ in 0..2 {
        let (node, reply) = relay.query(SQL).await;
        assert!(node.is_some());
        assert_eq!(
            reply,
            backend_reply(),
            "internal probe error/RFQ must not leak"
        );
    }
    assert!(relay.conns[&relay.addr].cache_scope_unsupported);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 3);
}

#[tokio::test]
async fn effective_scope_immutable_contract_reuses_only_this_socket_proof() {
    const SQL: &str = "SELECT value FROM widgets";
    let script = vec![
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, backend_reply()),
    ];
    let (mut relay, backend) = Relay::start_with(
        |c| c.cache.backend_context_immutable = true,
        &[],
        |listener| tokio::spawn(scope_script(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    relay.query(SQL).await;
    assert!(relay.conns[&relay.addr].cache_scope_verified.is_some());
    assert!(
        relay.query(SQL).await.0.is_none(),
        "contract permits proof reuse on the same socket"
    );
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

#[tokio::test]
async fn effective_scope_wire_faults_abandon_before_user_query() {
    for (reply, budget) in [
        (vec![b'T', 0, 0, 0, 3], 524288), // invalid minimum length
        (vec![b'T', 0xff, 0xff, 0xff, 0xff], 524288),
        (wire_frame(b'Z', b"T"), 524288),  // no clean idle boundary
        (effective_scope_reply("a"), 128), // total wire budget exceeded
        (Vec::new(), 524288),              // EOF
    ] {
        let (mut relay, backend) = Relay::start_with(
            |c| c.cache.max_backend_context_bytes = budget,
            &[],
            |listener| tokio::spawn(scope_script(listener, vec![("SHOW ALL", reply)])),
        )
        .await;
        relay
            .conns
            .get_mut(&relay.addr)
            .unwrap()
            .cache_scope_test_override = None;
        let msg = QueryMessage {
            query: "SELECT value FROM widgets".into(),
        }
        .encode();
        let mut fault = None;
        let result = ProxyServer::forward_simple_query(
            ForwardCtx {
                client: &mut relay.client,
                conns: &mut relay.conns,
                current_node: Some(&relay.addr),
                reads: &ReadRouting::OFF,
                session: &relay.session,
                state: &relay.server.state,
                config: &relay.config,
                fault: &mut fault,
                continues_cycle: None,
            },
            &msg,
        )
        .await;
        assert!(
            result.is_err(),
            "unverifiable wire must fail before delivering the user query"
        );
        assert!(fault.is_some());
        assert!(
            !relay.conns.contains_key(&relay.addr),
            "failed probe socket must be abandoned"
        );
        drop(relay);
        assert_eq!(backend.await.unwrap(), ["SHOW ALL"]);
    }
}

#[tokio::test]
async fn effective_scope_probe_preserves_async_notices_and_hides_its_own_rows() {
    const SQL: &str = "SELECT value FROM widgets";
    let notice = wire_frame(b'N', b"SNOTICE\0Mscope test\0\0");
    let mut scope = notice.clone();
    scope.extend(effective_scope_reply("schema_a"));
    let script = vec![
        ("SHOW ALL", scope),
        // The fill reuses the proof just taken (`proof_ttl_ms`).
        (SQL, backend_reply()),
    ];
    let (mut relay, backend) = Relay::start_with(
        |_| {},
        &[],
        |listener| tokio::spawn(scope_script(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    let msg = QueryMessage { query: SQL.into() }.encode();
    let mut fault = None;
    let (_, sent) = ProxyServer::forward_simple_query(
        ForwardCtx {
            client: &mut relay.client,
            conns: &mut relay.conns,
            current_node: Some(&relay.addr),
            reads: &ReadRouting::OFF,
            session: &relay.session,
            state: &relay.server.state,
            config: &relay.config,
            fault: &mut fault,
            continues_cycle: None,
        },
        &msg,
    )
    .await
    .unwrap();
    assert_eq!(sent as usize, backend_reply().len());
    let expected = [notice, backend_reply()].concat();
    let mut observed = vec![0; expected.len()];
    relay.peer.read_exact(&mut observed).await.unwrap();
    assert_eq!(observed, expected);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

/// Under `backend_context_immutable` the proof holds for the physical
/// connection, so it is parked with it: a lease reuses it, and a cache hit
/// parks the connection again without a reset. A borrower with other startup
/// parameters proves it again (the namespace includes them).
#[cfg(feature = "pool-modes")]
#[tokio::test]
async fn effective_scope_pool_keeps_an_immutable_proof_with_its_connection() {
    const SQL: &str = "SELECT value FROM widgets";
    let script = vec![
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, backend_reply()),
        ("SHOW ALL", effective_scope_reply("schema_a")),
    ];
    let (mut relay, backend) = Relay::start_with(
        |c| {
            c.pool_mode.mode = crate::config::PoolingMode::Transaction;
            c.pool_mode.skip_clean_reset = true;
            c.cache.backend_context_immutable = true;
        },
        &[],
        |listener| tokio::spawn(scope_script_held(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    assert!(relay.query(SQL).await.0.is_some());
    ProxyServer::release_to_pool_if_idle(
        &mut relay.conns,
        Some(&relay.addr),
        &relay.session,
        &relay.server.state,
        &relay.config,
    )
    .await;
    let state = Arc::clone(&relay.server.state);
    let pool = state.backend_pool.as_ref().unwrap();
    assert_eq!(pool.idle_count(), 1);
    for _ in 0..2 {
        let (node, reply) = relay.query(SQL).await;
        assert!(node.is_none());
        assert_eq!(reply, backend_reply());
        assert!(
            !relay.conns.contains_key(&relay.addr),
            "cache-hit lease must return to the pool"
        );
        assert_eq!(pool.idle_count(), 1);
    }
    assert_eq!(state.metrics.cache_scope_proofs.load(Ordering::Relaxed), 1);

    let key = ProxyServer::pool_key_for(&relay.addr, &relay.session).await;
    let mut parked = pool
        .checkout_conn_with(&key, crate::pool::LeaseOptions::PROBED)
        .expect("parked");
    parked
        .settings
        .immutable_proof
        .as_mut()
        .expect("the immutable proof is parked with the connection")
        .startup = [0xAB; 32];
    assert!(pool.checkin_conn_capped(&key, parked, 8));
    let (node, reply) = relay.query(SQL).await;
    assert!(node.is_none(), "proved again, same scope: a hit");
    assert_eq!(reply, backend_reply());
    assert_eq!(state.metrics.cache_scope_proofs.load(Ordering::Relaxed), 2);
    // The pool (in the state) holds the parked socket open.
    drop(state);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 3);
}

/// Park the relay's connection as the client loop does at an idle boundary.
#[cfg(feature = "pool-modes")]
async fn park(relay: &mut Relay) {
    ProxyServer::release_to_pool_if_idle(
        &mut relay.conns,
        Some(&relay.addr),
        &relay.session,
        &relay.server.state,
        &relay.config,
    )
    .await;
}

/// `DISCARD ALL`'s reply to the pool's reset (`extra` frames first).
#[cfg(feature = "pool-modes")]
fn discard_all_reply(extra: &[u8]) -> Vec<u8> {
    [
        extra,
        &wire_frame(b'C', b"DISCARD ALL\0"),
        &wire_frame(b'Z', b"I"),
    ]
    .concat()
}

/// Transaction pooling with the default `DISCARD ALL` reset: a proof taken
/// while the connection still held its reset settings is parked with it and
/// reused by the next lease, and a lease that served only a cache hit is
/// parked again without a reset. A proof taken after something else ran on
/// the connection describes settings the reset discards, so it is not kept.
#[cfg(feature = "pool-modes")]
#[tokio::test]
async fn a_settings_proof_taken_on_reset_settings_survives_the_pool_reset() {
    const SQL: &str = "SELECT value FROM widgets";
    const OTHER: &str = "SELECT relname FROM pg_class";
    let script = vec![
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, backend_reply()),
        ("DISCARD ALL", discard_all_reply(&[])),
        (OTHER, cached_reply()),
        ("SHOW ALL", effective_scope_reply("schema_b")),
        (SQL, cached_reply()),
        ("DISCARD ALL", discard_all_reply(&[])),
        ("SHOW ALL", effective_scope_reply("schema_a")),
    ];
    let (mut relay, backend) = Relay::start_with(
        |c| {
            c.pool_mode.mode = crate::config::PoolingMode::Transaction;
            c.pool_mode.reset_on_owner_change = false;
            c.cache.proof_ttl_ms = 60_000;
        },
        &[],
        |listener| tokio::spawn(scope_script_held(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    let state = Arc::clone(&relay.server.state);
    let pool = state.backend_pool.as_ref().unwrap();
    // Proved on the connection's startup settings, filled, reset, parked.
    assert!(relay.query(SQL).await.0.is_some());
    park(&mut relay).await;
    assert_eq!(pool.idle_count(), 1);
    // Leases reuse the parked proof and park without a reset.
    for _ in 0..2 {
        let (node, reply) = relay.query(SQL).await;
        assert!(node.is_none(), "a hit on the parked proof");
        assert_eq!(reply, backend_reply());
        assert!(!relay.conns.contains_key(&relay.addr));
        assert_eq!(pool.idle_count(), 1);
    }
    assert_eq!(state.metrics.cache_scope_proofs.load(Ordering::Relaxed), 1);
    assert_eq!(pool.resets_skipped(), 2);
    // Another statement on the lease: the proof after it (another scope) is
    // not that of the reset settings, so the reset does not keep it.
    assert!(relay.query(OTHER).await.0.is_some());
    let (node, reply) = relay.query(SQL).await;
    assert!(node.is_some(), "a changed scope runs natively");
    assert_eq!(reply, cached_reply());
    park(&mut relay).await;
    // The next lease proves the reset settings again: a hit in scope a.
    for _ in 0..2 {
        let (node, reply) = relay.query(SQL).await;
        assert!(node.is_none());
        assert_eq!(reply, backend_reply());
    }
    assert_eq!(state.metrics.cache_scope_proofs.load(Ordering::Relaxed), 3);
    // The pool (in the state) holds the parked socket open.
    drop(state);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 8);
}

/// A reset that reports a parameter (ParameterStatus), or a reset query the
/// proxy does not know to restore the settings, leaves them unknown: the next
/// lease proves them again.
#[cfg(feature = "pool-modes")]
#[tokio::test]
async fn a_reset_that_may_not_restore_the_settings_drops_the_parked_proof() {
    const SQL: &str = "SELECT value FROM widgets";
    const CUSTOM: &str = "DISCARD ALL; SET statement_timeout = 0";
    let status = wire_frame(b'S', b"TimeZone\0UTC\0");
    let custom_reply = [
        wire_frame(b'C', b"DISCARD ALL\0"),
        wire_frame(b'C', b"SET\0"),
        wire_frame(b'Z', b"I"),
    ]
    .concat();
    for (reset_query, reset_reply) in [
        ("DISCARD ALL", discard_all_reply(&status)),
        (CUSTOM, custom_reply),
    ] {
        let script = vec![
            ("SHOW ALL", effective_scope_reply("schema_a")),
            (SQL, backend_reply()),
            (reset_query, reset_reply),
            ("SHOW ALL", effective_scope_reply("schema_a")),
        ];
        let (mut relay, backend) = Relay::start_with(
            |c| {
                c.pool_mode.mode = crate::config::PoolingMode::Transaction;
                c.pool_mode.reset_on_owner_change = false;
                c.pool_mode.reset_query = reset_query.to_string();
                c.cache.proof_ttl_ms = 60_000;
            },
            &[],
            |listener| tokio::spawn(scope_script_held(listener, script)),
        )
        .await;
        relay
            .conns
            .get_mut(&relay.addr)
            .unwrap()
            .cache_scope_test_override = None;
        assert!(relay.query(SQL).await.0.is_some());
        ProxyServer::release_to_pool_if_idle(
            &mut relay.conns,
            Some(&relay.addr),
            &relay.session,
            &relay.server.state,
            &relay.config,
        )
        .await;
        let (node, reply) = relay.query(SQL).await;
        assert!(node.is_none(), "{reset_query}: proved again, a hit");
        assert_eq!(reply, backend_reply());
        let state = Arc::clone(&relay.server.state);
        assert_eq!(
            state.metrics.cache_scope_proofs.load(Ordering::Relaxed),
            2,
            "{reset_query}"
        );
        drop(state);
        drop(relay);
        assert_eq!(backend.await.unwrap().len(), 4, "{reset_query}");
    }
}

#[tokio::test]
async fn effective_scope_failed_post_probe_preserves_native_response_without_a_fill() {
    const SQL: &str = "SELECT value FROM widgets";
    let script = vec![
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, backend_reply()),
        ("SHOW ALL", vec![b'T', 0, 0, 0, 3]),
    ];
    let (mut relay, backend) = Relay::start_with(
        // The per-read proof (2.2 behaviour) sees a change between reads.
        |c| c.cache.proof_ttl_ms = 0,
        &[],
        |listener| tokio::spawn(scope_script(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    assert_eq!(relay.query(SQL).await.1, backend_reply());
    assert!(!relay.conns.contains_key(&relay.addr));
    assert_eq!(relay.cache().stats().puts, 0);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 3);
}

#[tokio::test]
async fn effective_scope_cancellation_and_refusal_never_execute_the_business_query() {
    const SQL: &str = "SELECT value FROM widgets";
    for code in ["57014", "53200", "42501"] {
        let mut response = wire_frame(
            b'E',
            format!("SERROR\0C{code}\0Mscope refused\0\0").as_bytes(),
        );
        response.extend(wire_frame(b'Z', b"I"));
        let wire_response = response.clone();
        let (mut relay, backend) = Relay::start_with(
            |_| {},
            &[],
            |listener| {
                tokio::spawn(async move {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let probe = read_query(&mut sock).await;
                    assert_eq!(probe, "SHOW ALL");
                    sock.write_all(&wire_response).await.unwrap();
                    let mut seen = vec![probe];
                    let mut head = [0; 5];
                    if sock.read_exact(&mut head).await.is_ok() {
                        assert_eq!(head[0], b'Q');
                        let length = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
                        let mut body = vec![0; length - 4];
                        sock.read_exact(&mut body).await.unwrap();
                        seen.push(String::from_utf8(body[..body.len() - 1].to_vec()).unwrap());
                        sock.write_all(&backend_reply()).await.unwrap();
                    }
                    seen
                })
            },
        )
        .await;
        relay
            .conns
            .get_mut(&relay.addr)
            .unwrap()
            .cache_scope_test_override = None;
        let msg = QueryMessage {
            query: SQL.to_string(),
        }
        .encode();
        let mut fault = None;
        let (_, sent) = ProxyServer::forward_simple_query(
            ForwardCtx {
                client: &mut relay.client,
                conns: &mut relay.conns,
                current_node: Some(&relay.addr),
                reads: &ReadRouting::OFF,
                session: &relay.session,
                state: &relay.server.state,
                config: &relay.config,
                fault: &mut fault,
                continues_cycle: None,
            },
            &msg,
        )
        .await
        .unwrap();
        let mut observed = vec![0; sent as usize];
        relay.peer.read_exact(&mut observed).await.unwrap();
        let no_retry_fault = fault.is_none();
        let session_error = relay.session.last_response_error.load(Ordering::Relaxed);
        drop(relay);
        let seen = backend.await.unwrap();
        assert_eq!(
            observed, response,
            "scope rejection {code} must terminate the business request"
        );
        assert_eq!(seen, ["SHOW ALL"], "business SQL must not run after {code}");
        assert!(
            no_retry_fault,
            "TR must not retry a cancelled/refused request"
        );
        assert!(session_error);
    }
}

#[tokio::test]
async fn effective_scope_rejection_then_lost_boundary_never_retries() {
    for delay in [Duration::ZERO, Duration::from_secs(2)] {
        let error = wire_frame(b'E', b"SERROR\0C57014\0Mcancelled\0\0");
        let expected = error.clone();
        let (mut relay, backend) = Relay::start_with(
            |c| c.limits.reprepare_timeout_secs = 1,
            &[],
            |listener| {
                tokio::spawn(async move {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let sql = read_query(&mut sock).await;
                    assert_eq!(sql, "SHOW ALL");
                    sock.write_all(&error).await.unwrap();
                    // EOF immediately, or a missing RFQ until the configured
                    // whole-exchange deadline, must retain cancellation intent.
                    tokio::time::sleep(delay).await;
                    vec![sql]
                })
            },
        )
        .await;
        relay
            .conns
            .get_mut(&relay.addr)
            .unwrap()
            .cache_scope_test_override = None;
        let msg = QueryMessage {
            query: "SELECT value FROM widgets".into(),
        }
        .encode();
        let mut fault = None;
        let result = ProxyServer::forward_simple_query(
            ForwardCtx {
                client: &mut relay.client,
                conns: &mut relay.conns,
                current_node: Some(&relay.addr),
                reads: &ReadRouting::OFF,
                session: &relay.session,
                state: &relay.server.state,
                config: &relay.config,
                fault: &mut fault,
                continues_cycle: None,
            },
            &msg,
        )
        .await;
        assert!(
            result.is_err(),
            "a lost rejection boundary closes the client loop"
        );
        assert!(
            fault.is_none(),
            "known cancellation must never become retryable"
        );
        assert!(!relay.conns.contains_key(&relay.addr));
        let mut observed = vec![0; expected.len()];
        relay.peer.read_exact(&mut observed).await.unwrap();
        assert_eq!(
            observed, expected,
            "publish57014 before the connection closes"
        );
        drop(relay);
        assert_eq!(backend.await.unwrap(), ["SHOW ALL"]);
    }
}

/// A connection's settings proof is reused (`[cache] proof_ttl_ms`) by the
/// fill after the read it proved and by later hits, until a statement that
/// may change the settings reaches the connection (here a catalog read, which
/// the cache never serves): the next cached read proves them again.
#[tokio::test]
async fn a_settings_proof_is_reused_until_a_statement_reaches_the_connection() {
    const SQL: &str = "SELECT value FROM widgets";
    const OTHER: &str = "SELECT relname FROM pg_class";
    let script = vec![
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, backend_reply()),
        (OTHER, cached_reply()),
        ("SHOW ALL", effective_scope_reply("schema_a")),
    ];
    let (mut relay, backend) = Relay::start_with(
        |c| c.cache.proof_ttl_ms = 60_000,
        &[],
        |listener| tokio::spawn(scope_script(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    assert_eq!(relay.query(SQL).await.1, backend_reply());
    for _ in 0..3 {
        let (node, hit) = relay.query(SQL).await;
        assert!(node.is_none(), "a hit on the reused proof");
        assert_eq!(hit, backend_reply());
    }
    let state = Arc::clone(&relay.server.state);
    let metrics = &state.metrics;
    assert_eq!(metrics.cache_scope_proofs.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.cache_scope_proofs_reused.load(Ordering::Relaxed), 4);
    let (node, other) = relay.query(OTHER).await;
    assert!(node.is_some(), "a catalog read runs on the backend");
    assert_eq!(other, cached_reply());
    let (node, hit) = relay.query(SQL).await;
    assert!(node.is_none(), "proved again, same scope: a hit");
    assert_eq!(hit, backend_reply());
    assert_eq!(metrics.cache_scope_proofs.load(Ordering::Relaxed), 2);
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 4);
}

/// A proof older than `proof_ttl_ms` is taken again, so a backend settings
/// reload reaches cached reads within it.
#[tokio::test]
async fn a_settings_proof_expires_after_proof_ttl_ms() {
    const SQL: &str = "SELECT value FROM widgets";
    let script = vec![
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, backend_reply()),
        ("SHOW ALL", effective_scope_reply("schema_b")),
        (SQL, cached_reply()),
    ];
    let (mut relay, backend) = Relay::start_with(
        |c| c.cache.proof_ttl_ms = 50,
        &[],
        |listener| tokio::spawn(scope_script(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    assert_eq!(relay.query(SQL).await.1, backend_reply());
    tokio::time::sleep(Duration::from_millis(80)).await;
    // The reload changed search_path: proved again, a new scope, run natively.
    let (node, reply) = relay.query(SQL).await;
    assert!(node.is_some(), "a changed scope runs natively");
    assert_eq!(reply, cached_reply());
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 4);
}

/// A ParameterStatus relayed to the session (a reported setting changed)
/// retires the reused proof.
#[tokio::test]
async fn a_parameter_status_retires_a_reused_settings_proof() {
    const SQL: &str = "SELECT value FROM widgets";
    let script = vec![
        ("SHOW ALL", effective_scope_reply("schema_a")),
        (SQL, backend_reply()),
        ("SHOW ALL", effective_scope_reply("schema_a")),
    ];
    let (mut relay, backend) = Relay::start_with(
        |c| c.cache.proof_ttl_ms = 60_000,
        &[],
        |listener| tokio::spawn(scope_script(listener, script)),
    )
    .await;
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = None;
    assert_eq!(relay.query(SQL).await.1, backend_reply());
    assert!(relay.query(SQL).await.0.is_none());
    // As the idle watch's relay of a ParameterStatus would.
    ProxyServer::tally_frame(&relay.session, b'S');
    let (node, hit) = relay.query(SQL).await;
    assert!(node.is_none(), "proved again, same scope: a hit");
    assert_eq!(hit, backend_reply());
    assert_eq!(
        relay
            .server
            .state
            .metrics
            .cache_scope_proofs
            .load(Ordering::Relaxed),
        2
    );
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 3);
}

// ---------------------------------------------------------------------------
// PX-F05: dependency resolution (`[cache] dependency_resolution = "catalog"`)
// & PX-P03: single-flight on cold misses
// ---------------------------------------------------------------------------

use crate::server::cache_deps::test_support as catalog_support;

/// Test catalog: `Some((deps, opaque_reasons))` for an existing relation,
/// `None` when `to_regclass(spelling)` returns `NULL` (e.g. CTE or SRF), and
/// unmentioned names default to plain base tables.
type CatalogEntry = Option<(Vec<String>, Vec<String>)>;
type Catalog = Arc<std::sync::Mutex<HashMap<String, CatalogEntry>>>;
type ResolverFault = Arc<std::sync::Mutex<Option<Vec<u8>>>>;

fn catalog(entries: &[(&str, &[&str], &[&str])]) -> Catalog {
    Arc::new(std::sync::Mutex::new(
        entries
            .iter()
            .map(|(name, deps, opaque)| {
                (
                    name.to_string(),
                    Some((
                        deps.iter().map(|d| d.to_string()).collect(),
                        opaque.iter().map(|o| o.to_string()).collect(),
                    )),
                )
            })
            .collect(),
    ))
}

fn catalog_reply(sql: &str, catalog: &Catalog, fault: &ResolverFault) -> Vec<u8> {
    if let Some(error) = fault.lock().unwrap().clone() {
        return [wire_frame(b'E', &error), wire_frame(b'Z', b"I")].concat();
    }
    let entries = catalog.lock().unwrap().clone();
    catalog_support::reply(sql, b'I', |spelling| {
        let relation = catalog_support::relation(spelling);
        match entries.get(&relation) {
            Some(entry) => entry.clone(),
            None => Some((vec![relation], Vec::new())),
        }
    })
}

async fn catalog_backend(
    listener: TcpListener,
    catalog: Catalog,
    fault: ResolverFault,
) -> Vec<String> {
    let (mut sock, _) = listener.accept().await.unwrap();
    let mut seen = Vec::new();
    loop {
        let mut head = [0u8; 5];
        if sock.read_exact(&mut head).await.is_err() {
            break;
        }
        assert_eq!(head[0], b'Q');
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize - 4;
        let mut body = vec![0u8; len];
        sock.read_exact(&mut body).await.unwrap();
        let sql = String::from_utf8_lossy(&body[..len - 1]).into_owned();
        let reply = if sql == "SHOW ALL" {
            effective_scope_reply("public")
        } else if catalog_support::is_resolver(&sql) {
            catalog_reply(&sql, &catalog, &fault)
        } else {
            backend_reply()
        };
        seen.push(sql);
        if sock.write_all(&reply).await.is_err() {
            break;
        }
    }
    seen
}

fn no_fault() -> ResolverFault {
    Arc::new(std::sync::Mutex::new(None))
}

async fn resolving_relay(
    catalog: Catalog,
    fault: ResolverFault,
    tune: impl FnOnce(&mut ProxyConfig),
) -> (Relay, tokio::task::JoinHandle<Vec<String>>) {
    Relay::start_with(
        |c| {
            c.cache.dependency_resolution = Some(crate::config::DependencyResolution::Catalog);
            tune(c);
        },
        &[],
        move |listener| tokio::spawn(catalog_backend(listener, catalog, fault)),
    )
    .await
}

fn resolutions(seen: &[String]) -> usize {
    seen.iter()
        .filter(|q| catalog_support::is_resolver(q))
        .count()
}

fn business(seen: &[String]) -> Vec<&str> {
    seen.iter()
        .filter(|q| !catalog_support::is_resolver(q))
        .map(String::as_str)
        .collect()
}

#[tokio::test]
async fn a_view_read_is_retired_by_a_write_to_its_base_table() {
    const READ: &str = "SELECT v FROM orders_v WHERE id = 1";
    const WRITE: &str = "UPDATE orders SET v = 2 WHERE id = 1";
    let (mut relay, backend) = resolving_relay(
        catalog(&[("orders_v", &["orders_v", "orders"], &[])]),
        no_fault(),
        |_| {},
    )
    .await;
    relay.answered_by_backend(READ).await;
    assert_eq!(relay.cache().stats().puts, 0, "the first fill is dropped");
    relay.answered_by_backend(READ).await;
    assert_eq!(relay.cache().stats().puts, 1, "the second is stored");
    let (node, _) = relay.query(READ).await;
    assert!(node.is_none(), "served from the cache");
    relay.write_from_another_session(WRITE).await;
    relay.answered_by_backend(READ).await;
    drop(relay);
    let seen = backend.await.unwrap();
    assert_eq!(resolutions(&seen), 1, "{seen:?}");
    assert_eq!(business(&seen), [READ, READ, WRITE, READ]);
}

#[tokio::test]
async fn a_plain_tables_first_fill_is_stored() {
    const READ: &str = "SELECT v FROM kv WHERE id = 1";
    let (mut relay, backend) = resolving_relay(catalog(&[]), no_fault(), |_| {}).await;
    relay.answered_by_backend(READ).await;
    assert_eq!(relay.cache().stats().puts, 1);
    assert!(relay.query(READ).await.0.is_none());
    relay
        .write_from_another_session("UPDATE kv SET v = 2 WHERE id = 1")
        .await;
    relay.answered_by_backend(READ).await;
    drop(relay);
    assert_eq!(resolutions(&backend.await.unwrap()), 1);
}

#[tokio::test]
async fn an_opaque_view_is_stored_only_with_cache_tables() {
    const READ: &str = "SELECT v FROM fn_v WHERE id = 1";
    const HINTED: &str = "SELECT v FROM fn_v WHERE id = 1 /*helios:cache_tables=audit*/";
    let (mut relay, backend) = resolving_relay(
        catalog(&[("fn_v", &["fn_v", "t"], &["function f()"])]),
        no_fault(),
        |_| {},
    )
    .await;
    for _ in 0..3 {
        relay.answered_by_backend(READ).await;
    }
    assert_eq!(relay.cache().stats().puts, 0, "opaque: never stored");
    relay.answered_by_backend(HINTED).await;
    assert_eq!(relay.cache().stats().puts, 1, "declared: stored");
    assert!(relay.query(HINTED).await.0.is_none());
    relay
        .write_from_another_session("UPDATE t SET v = 2 WHERE id = 1")
        .await;
    relay.answered_by_backend(HINTED).await;
    drop(relay);
    assert_eq!(resolutions(&backend.await.unwrap()), 1, "resolved once");
}

#[tokio::test]
async fn srf_and_unallowlisted_outer_functions_are_blocked_while_local_ctes_cache() {
    let cat = catalog(&[]);
    cat.lock()
        .unwrap()
        .insert("active_users_srf".to_string(), None);
    cat.lock().unwrap().insert("allowed_srf".to_string(), None);
    cat.lock().unwrap().insert("local_cte".to_string(), None);

    let (mut relay, backend) = resolving_relay(Arc::clone(&cat), no_fault(), |c| {
        c.tr_read_functions = vec!["allowed_srf".to_string()];
    })
    .await;
    let state = Arc::clone(&relay.server.state);
    let config = relay.config.clone();
    let scope = [7u8; 32];
    let ctx = crate::cache::CacheContext::default();

    // 1. Over the wire: SRF and unallowlisted outer functions are never stored.
    const SRF_SQL: &str = "SELECT id FROM active_users_srf()";
    for _ in 0..2 {
        relay.session = make_test_session();
        relay.answered_by_backend(SRF_SQL).await;
    }
    assert_eq!(relay.cache().stats().puts, 0, "SRF must not be cached");

    const OUTER_FN: &str = "SELECT custom_fn(v) FROM kv WHERE id = 1";
    for _ in 0..2 {
        relay.session = make_test_session();
        relay.answered_by_backend(OUTER_FN).await;
    }
    assert_eq!(
        relay.cache().stats().puts,
        0,
        "unallowlisted outer function must not be cached"
    );

    // 2. Direct `cache_deps` resolution pipeline (exercising `DependencyMap`,
    // `ResolverQuery`, and `ResolverParser` directly, independent of `cache_context_may_change`):
    let qc = state.query_cache.as_deref().unwrap();
    let settle_query = |sql: &'static str| {
        let state = Arc::clone(&state);
        let config = config.clone();
        let cat = Arc::clone(&cat);
        async move {
            let lookup = ProxyServer::cache_deps_lookup(&state, sql, &scope).unwrap();
            let reply = lookup.resolver().map(|q| {
                let wire = q.wire();
                let body = std::str::from_utf8(&wire[5..wire.len() - 1]).unwrap();
                let raw = catalog_reply(body, &cat, &no_fault());
                let mut parser = q.parser();
                let mut rest = raw.as_slice();
                while rest.len() >= 5 {
                    let tag = rest[0];
                    let len = u32::from_be_bytes([rest[1], rest[2], rest[3], rest[4]]) as usize;
                    let frame_body = &rest[5..1 + len];
                    rest = &rest[1 + len..];
                    if tag == b'Z' {
                        break;
                    }
                    parser.frame(tag, frame_body);
                }
                parser.finish()
            });
            let store = ProxyServer::cache_deps_settle(&state, &config, &lookup, reply).await;
            (lookup, store)
        }
    };

    // (a) SRF in `FROM`: unallowlisted SRF is blocked immediately at lookup, AND even an
    // operator-allowlisted SRF (`allowed_srf`) returning NULL `to_regclass` settles `opaque: true`!
    let (_, mut srf_prep) = qc.get_scoped(SRF_SQL, None, &ctx, &scope).await;
    let srf_lookup = ProxyServer::cache_deps_lookup(&state, SRF_SQL, &scope).unwrap();
    assert!(!srf_lookup.apply_query(qc, &mut srf_prep));

    const ALLOWED_SRF_SQL: &str = "SELECT id FROM allowed_srf()";
    let (_, mut allowed_srf_prep) = qc.get_scoped(ALLOWED_SRF_SQL, None, &ctx, &scope).await;
    let (allowed_srf_lookup, allowed_srf_store) = settle_query(ALLOWED_SRF_SQL).await;
    assert!(allowed_srf_lookup.apply_query(qc, &mut allowed_srf_prep));
    assert!(
        !allowed_srf_store.query_may_store(qc, &allowed_srf_prep),
        "SRF returning NULL to_regclass must settle as opaque"
    );

    // (b) Unallowlisted outer function -> `apply_query` refuses without `cache_tables`,
    // admits when `/*helios:cache_tables=kv*/` explicitly declares dependencies!
    let (_, mut outer_prep) = qc.get_scoped(OUTER_FN, None, &ctx, &scope).await;
    let outer_lookup = ProxyServer::cache_deps_lookup(&state, OUTER_FN, &scope).unwrap();
    assert!(
        !outer_lookup.apply_query(qc, &mut outer_prep),
        "unallowlisted outer call must be blocked without cache_tables"
    );
    const OUTER_FN_HINTED: &str =
        "SELECT custom_fn(v) FROM kv WHERE id = 1 /*helios:cache_tables=kv*/";
    let (_, mut hinted_prep) = qc.get_scoped(OUTER_FN_HINTED, None, &ctx, &scope).await;
    let (hinted_lookup, hinted_store) = settle_query(OUTER_FN_HINTED).await;
    assert!(hinted_lookup.apply_query(qc, &mut hinted_prep));
    assert!(
        hinted_store.query_may_store(qc, &hinted_prep),
        "explicit cache_tables admits outer call"
    );

    // (c) Local `WITH` CTE (`local_cte` skipped as local CTE while `kv` resolves to `kv`) -> admitted!
    const CTE_SQL: &str =
        "WITH local_cte AS (SELECT v FROM kv WHERE id = 1) SELECT v FROM local_cte";
    let (_, mut cte_prep) = qc.get_scoped(CTE_SQL, None, &ctx, &scope).await;
    let (cte_lookup, cte_store) = settle_query(CTE_SQL).await;
    assert!(cte_lookup.apply_query(qc, &mut cte_prep));
    assert!(
        cte_store.query_may_store(qc, &cte_prep),
        "local CTE with base table kv must settle non-opaque and storable"
    );

    drop(relay);
    let _ = backend.await.unwrap();
}

#[tokio::test]
async fn resolver_errors_bypass_names_or_refuse() {
    use crate::config::DependencyResolutionUnsupported::{Bypass, Names, Refuse};
    const READ: &str = "SELECT v FROM kv WHERE id = 1";
    for (code, mode, puts, runs) in [
        ("42P01", Bypass, 0, 1),
        ("0A000", Bypass, 0, 1),
        ("XX000", Bypass, 0, 1),
        ("42P01", Names, 1, 1),
        ("57014", Bypass, 0, 2),
    ] {
        let fault = Arc::new(std::sync::Mutex::new(Some(
            format!("SERROR\0C{code}\0Mresolver\0\0").into_bytes(),
        )));
        let (mut relay, backend) = resolving_relay(catalog(&[]), fault, |c| {
            c.cache.dependency_resolution_unsupported = mode;
        })
        .await;
        relay.answered_by_backend(READ).await;
        if puts == 1 {
            assert!(relay.query(READ).await.0.is_none(), "{code} {mode:?}");
        } else {
            relay.answered_by_backend(READ).await;
        }
        assert_eq!(relay.cache().stats().puts, puts, "{code} {mode:?}");
        drop(relay);
        assert_eq!(
            resolutions(&backend.await.unwrap()),
            runs,
            "{code} {mode:?}"
        );
    }

    let fault = Arc::new(std::sync::Mutex::new(Some(
        b"SERROR\0C42P01\0Mrelation pg_depend does not exist\0\0".to_vec(),
    )));
    let (mut relay, backend) = resolving_relay(catalog(&[]), fault, |c| {
        c.cache.dependency_resolution_unsupported = Refuse;
    })
    .await;
    for _ in 0..2 {
        let (_, bytes) = relay.query(READ).await;
        assert_eq!(bytes[0], b'E', "Refuse mode must return ErrorResponse");
        assert!(
            bytes.windows(5).any(|w| w == b"0A000"),
            "expected SQLSTATE 0A000"
        );
        assert_eq!(bytes.last(), Some(&b'I'));
    }
    assert_eq!(relay.cache().stats().puts, 0);
    drop(relay);
    let seen = backend.await.unwrap();
    assert_eq!(
        resolutions(&seen),
        1,
        "unsupported scope probed once within TTL"
    );
    assert!(
        business(&seen).is_empty(),
        "business query must never reach unsupported backend under Refuse"
    );
}

#[tokio::test]
async fn ddl_through_the_proxy_resolves_again() {
    const READ: &str = "SELECT x FROM v WHERE id = 1";
    let views = catalog(&[("v", &["v", "a"], &[])]);
    let (mut relay, backend) = resolving_relay(Arc::clone(&views), no_fault(), |_| {}).await;
    relay.answered_by_backend(READ).await;
    relay.answered_by_backend(READ).await;
    assert!(relay.query(READ).await.0.is_none());
    views
        .lock()
        .unwrap()
        .insert("v".into(), Some((vec!["v".into(), "b".into()], Vec::new())));
    relay
        .write_from_another_session("CREATE OR REPLACE VIEW v AS SELECT x, id FROM b")
        .await;
    relay.answered_by_backend(READ).await;
    let puts = relay.cache().stats().puts;
    relay.answered_by_backend(READ).await;
    assert_eq!(relay.cache().stats().puts, puts + 1);
    relay
        .write_from_another_session("UPDATE a SET x = 2 WHERE id = 1")
        .await;
    assert!(
        relay.query(READ).await.0.is_none(),
        "the old base: still served"
    );
    relay
        .write_from_another_session("UPDATE b SET x = 2 WHERE id = 1")
        .await;
    relay.answered_by_backend(READ).await;
    drop(relay);
    assert_eq!(resolutions(&backend.await.unwrap()), 2);
}

#[tokio::test]
async fn another_scope_is_resolved_apart() {
    const READ: &str = "SELECT v FROM kv WHERE id = 1";
    let (mut relay, backend) = resolving_relay(catalog(&[]), no_fault(), |_| {}).await;
    relay.answered_by_backend(READ).await;
    assert!(relay.query(READ).await.0.is_none());
    relay
        .conns
        .get_mut(&relay.addr)
        .unwrap()
        .cache_scope_test_override = Some([9; 32]);
    relay.answered_by_backend(READ).await;
    assert!(relay.query(READ).await.0.is_none());
    drop(relay);
    assert_eq!(resolutions(&backend.await.unwrap()), 2);
}

#[tokio::test]
async fn the_resolvers_rows_are_hidden_and_its_notices_relayed() {
    const READ: &str = "SELECT v FROM kv WHERE id = 1";
    let notice = wire_frame(b'N', b"SNOTICE\0Mduring the resolver\0\0");
    let sent_notice = notice.clone();
    let (mut relay, backend) = Relay::start_with(
        |c| c.cache.dependency_resolution = Some(crate::config::DependencyResolution::Catalog),
        &[],
        move |listener| {
            tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let business = read_query(&mut sock).await;
                sock.write_all(&backend_reply()).await.unwrap();
                let resolver = read_query(&mut sock).await;
                assert!(catalog_support::is_resolver(&resolver), "{resolver}");
                let reply = [sent_notice, catalog_support::plain_tables(&resolver, b'I')].concat();
                sock.write_all(&reply).await.unwrap();
                vec![business, resolver]
            })
        },
    )
    .await;
    let (node, got) = relay.query(READ).await;
    assert!(node.is_some());
    assert_eq!(got, backend_reply(), "the client's answer alone");
    let mut relayed = vec![0u8; notice.len()];
    tokio::time::timeout(Duration::from_secs(5), relay.peer.read_exact(&mut relayed))
        .await
        .expect("the notice arrives")
        .unwrap();
    assert_eq!(relayed, notice);
    assert_eq!(relay.cache().stats().puts, 1);
    assert!(relay.query(READ).await.0.is_none());
    drop(relay);
    assert_eq!(backend.await.unwrap().len(), 2);
}

#[tokio::test]
async fn the_resolver_rides_on_the_proof_or_goes_alone() {
    const READ: &str = "SELECT v FROM kv WHERE id = 1";
    for (immutable, proof_ttl_ms) in [(false, 0u64), (false, 60_000u64), (true, 0u64)] {
        let reuse = immutable || proof_ttl_ms > 0;
        let (mut relay, backend) = Relay::start_with(
            |c| {
                c.cache.dependency_resolution = Some(crate::config::DependencyResolution::Catalog);
                c.cache.backend_context_immutable = immutable;
                c.cache.proof_ttl_ms = proof_ttl_ms;
            },
            &[],
            move |listener| {
                tokio::spawn(async move {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut seen = vec![read_query(&mut sock).await];
                    sock.write_all(&effective_scope_reply("public"))
                        .await
                        .unwrap();
                    seen.push(read_query(&mut sock).await);
                    sock.write_all(&backend_reply()).await.unwrap();
                    if reuse {
                        let resolver = read_query(&mut sock).await;
                        let reply = catalog_support::plain_tables(&resolver, b'I');
                        seen.push(resolver);
                        sock.write_all(&reply).await.unwrap();
                    } else {
                        let proof = read_query(&mut sock).await;
                        let resolver = read_query(&mut sock).await;
                        let reply = [
                            effective_scope_reply("public"),
                            catalog_support::plain_tables(&resolver, b'I'),
                        ]
                        .concat();
                        seen.extend([proof, resolver]);
                        sock.write_all(&reply).await.unwrap();
                        seen.push(read_query(&mut sock).await);
                        sock.write_all(&effective_scope_reply("public"))
                            .await
                            .unwrap();
                    }
                    seen
                })
            },
        )
        .await;
        relay
            .conns
            .get_mut(&relay.addr)
            .unwrap()
            .cache_scope_test_override = None;
        assert!(relay.query(READ).await.0.is_some());
        assert!(
            relay.query(READ).await.0.is_none(),
            "immutable={immutable}, proof_ttl_ms={proof_ttl_ms}"
        );
        drop(relay);
        let seen = backend.await.unwrap();
        let shape: Vec<&str> = seen
            .iter()
            .map(|q| {
                if catalog_support::is_resolver(q) {
                    "resolver"
                } else {
                    q.as_str()
                }
            })
            .collect();
        if reuse {
            assert_eq!(shape, ["SHOW ALL", READ, "resolver"]);
        } else {
            assert_eq!(
                shape,
                ["SHOW ALL", READ, "SHOW ALL", "resolver", "SHOW ALL"]
            );
        }
    }
}

#[cfg(feature = "edge-proxy")]
#[tokio::test]
async fn an_edge_view_read_is_invalidated_by_its_base_table() {
    const READ: &str = "SELECT v FROM orders_v WHERE id = 1";
    let (mut relay, backend) = resolving_relay(
        catalog(&[("orders_v", &["orders_v", "orders"], &[])]),
        no_fault(),
        |c| {
            c.cache.enabled = false;
            c.edge.enabled = true;
        },
    )
    .await;
    relay.answered_by_backend(READ).await;
    assert_eq!(relay.server.state.edge_cache.stats().current_entries, 1);
    let (node, _) = relay.query(READ).await;
    assert!(node.is_none(), "an edge hit");
    relay
        .answered_by_backend("UPDATE orders SET v = 2 WHERE id = 1")
        .await;
    assert_eq!(
        relay.server.state.edge_cache.stats().current_entries,
        0,
        "invalidated by the base table's write"
    );
    drop(relay);
    assert_eq!(resolutions(&backend.await.unwrap()), 1);
}

#[tokio::test]
async fn concurrent_cold_misses_collapse_into_one_backend_read() {
    const COLD: &str = "SELECT v FROM cold WHERE id = 1";
    const CLIENTS: usize = 8;
    let delay = Duration::from_millis(200);
    let mut on = HotKey::start(
        |c| {
            c.cache.single_flight = true;
            c.cache.single_flight_wait_ms = 1000;
        },
        CLIENTS,
        delay,
    )
    .await;
    let misses_before = on.cache().stats().total_misses;
    let outcomes = on.wave_of(COLD).await;
    assert_eq!(on.backend_reads(), 1, "one leader read the backend");
    assert_eq!(outcomes.iter().filter(|(backend, _)| *backend).count(), 1);
    assert!(outcomes.iter().all(|(_, got)| *got == backend_reply()));
    let (collapsed, timeouts, unfilled) = on.cache().single_flight_stats();
    assert_eq!(collapsed, (CLIENTS - 1) as u64);
    assert_eq!((timeouts, unfilled), (0, 0));
    assert_eq!(
        on.cache().stats().total_misses - misses_before,
        1,
        "followers satisfied by single-flight must record 0 misses"
    );

    let mut off = HotKey::start(|c| c.cache.single_flight = false, CLIENTS, delay).await;
    off.wave_of(COLD).await;
    assert!(
        off.backend_reads() > 1,
        "without single flight every miss reads"
    );
    assert_eq!(off.cache().single_flight_stats(), (0, 0, 0));

    let mut short = HotKey::start(
        |c| {
            c.cache.single_flight = true;
            c.cache.single_flight_wait_ms = 20;
        },
        CLIENTS,
        delay,
    )
    .await;
    let outcomes = short.wave_of(COLD).await;
    assert!(short.backend_reads() > 1);
    assert!(outcomes.iter().all(|(_, got)| *got == backend_reply()));
    assert!(
        short.cache().single_flight_stats().1 >= 1,
        "followers timed out"
    );
}
