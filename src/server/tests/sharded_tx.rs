//! Transactions on several shards: which shard gets which statement, in what
//! order, and what the client is told when a shard refuses or goes away.
use super::scripted_pg::{
    ready_status, sqlstate_of, startup_bytes_with_params, tag_of, wire, PgClient,
};
use super::*;
use crate::backend::{BackendConfig, TlsMode};
use crate::config::{
    KeyFamily, ShardFunction, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig, ShardingConfig,
    TwoPhaseCommitMode,
};
use crate::sharding::write_coord::{TwoPhaseCoordinator, TwoPhaseFaultPoint};
use std::collections::BTreeMap;
use std::sync::Mutex as StdMutex;

/// What a shard does, once, with a statement.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    /// Refuses it with this SQLSTATE.
    Refuse(&'static str),
    /// Closes the connection before it runs.
    CloseBefore,
    /// Runs it, then closes the connection without an answer.
    CloseAfter,
}

/// PostgreSQL servers with transactions and prepared transactions, as far as a
/// commit across shards needs them. They share one log, so that a test sees
/// the order of statements across shards. Shard `n` owns the region `r<n>`.
#[derive(Default)]
struct Cluster {
    addrs: Vec<String>,
    log: StdMutex<Vec<(usize, String)>>,
    /// Shard, how the statement begins, what happens.
    faults: StdMutex<Vec<(usize, &'static str, Fault)>>,
    /// The writes of each prepared transaction.
    prepared: StdMutex<BTreeMap<(usize, String), Vec<String>>>,
    /// Committed writes, by shard.
    stored: StdMutex<Vec<usize>>,
    /// Type and text of the value a read returns; the name of the shard if unset.
    value: StdMutex<Option<(u32, &'static str)>>,
    closing: Vec<tokio::sync::Notify>,
}

/// The transaction of one connection.
struct Tx {
    status: u8,
    writes: Vec<String>,
    /// How many of the writes the savepoint keeps.
    savepoint: usize,
    /// An Execute runs: outside a transaction its writes wait for the Sync.
    executing: bool,
}

fn error(code: &str) -> Vec<u8> {
    let body = format!("SERROR\0VERROR\0C{code}\0Mrefused by the shard\0\0");
    wire(b'E', body.as_bytes())
}

fn tag(text: &str) -> Vec<u8> {
    wire(b'C', format!("{text}\0").as_bytes())
}

fn text_rows(columns: &[(&str, u32)], rows: &[Vec<String>]) -> Vec<u8> {
    let mut head = (columns.len() as u16).to_be_bytes().to_vec();
    for (name, oid) in columns {
        head.extend_from_slice(name.as_bytes());
        head.push(0);
        head.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        head.extend_from_slice(&oid.to_be_bytes());
        head.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0]);
    }
    let mut out = wire(b'T', &head);
    for row in rows {
        let mut body = (row.len() as u16).to_be_bytes().to_vec();
        for value in row {
            body.extend_from_slice(&(value.len() as u32).to_be_bytes());
            body.extend_from_slice(value.as_bytes());
        }
        out.extend(wire(b'D', &body));
    }
    out.extend(tag(&format!("SELECT {}", rows.len())));
    out
}

impl Cluster {
    async fn start(shards: usize) -> Arc<Self> {
        let mut listeners = Vec::new();
        for _ in 0..shards {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addr = |l: &TcpListener| l.local_addr().unwrap().to_string();
        let cluster = Arc::new(Self {
            addrs: listeners.iter().map(addr).collect(),
            closing: listeners.iter().map(|_| Default::default()).collect(),
            ..Default::default()
        });
        for (shard, listener) in listeners.into_iter().enumerate() {
            let cluster = Arc::clone(&cluster);
            tokio::spawn(async move {
                while let Ok((sock, _)) = listener.accept().await {
                    tokio::spawn(Arc::clone(&cluster).serve(shard, sock));
                }
            });
        }
        cluster
    }

    async fn serve(self: Arc<Self>, shard: usize, mut sock: TcpStream) -> Option<()> {
        loop {
            let len = sock.read_u32().await.ok()? as usize;
            let mut startup = vec![0; len - 4];
            sock.read_exact(&mut startup).await.ok()?;
            if startup[..4] != 80_877_103u32.to_be_bytes() {
                break;
            }
            sock.write_all(b"N").await.ok()?; // no TLS
        }
        let hello = [
            wire(b'R', &[0; 4]),
            wire(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]),
            wire(b'Z', b"I"),
        ];
        sock.write_all(&hello.concat()).await.ok()?;
        let mut tx = Tx {
            status: b'I',
            writes: Vec::new(),
            savepoint: 0,
            executing: false,
        };
        let mut statements: HashMap<String, String> = HashMap::new();
        let mut portals: HashMap<String, String> = HashMap::new();
        let mut skipping = false;
        loop {
            let mut head = [0; 5];
            tokio::select! {
                read = sock.read_exact(&mut head) => read.ok()?,
                _ = self.closing[shard].notified() => return None,
            };
            let len = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
            let mut body = vec![0; len - 4];
            sock.read_exact(&mut body).await.ok()?;
            let field = |n| {
                let text = body.split(|b| *b == 0).nth(n).unwrap_or_default();
                String::from_utf8_lossy(text).into_owned()
            };
            // A Describe or Close: its kind, then a name.
            let named = || field(0).split_off(1);
            tx.executing = head[0] == b'E';
            let mut reply = match head[0] {
                b'X' => return None,
                b'Q' if field(0).starts_with("COPY") => wire(b'G', &[0; 3]),
                b'Q' => {
                    let sql = field(0);
                    if sql.starts_with("DISCARD ALL") {
                        statements.clear();
                    }
                    statements.remove("");
                    self.run(shard, &sql, &mut tx)?
                }
                b'c' => self.run(shard, "COPY DONE", &mut tx)?,
                b'S' => {
                    if tx.status == b'I' {
                        let writes = std::mem::take(&mut tx.writes);
                        if !skipping {
                            self.store(shard, writes);
                        }
                    }
                    skipping = false;
                    Vec::new()
                }
                _ if skipping => continue,
                b'P' if field(1).starts_with("nonsense") => error("42601"),
                b'P' if !field(0).is_empty() && statements.contains_key(&field(0)) => {
                    error("42P05")
                }
                b'P' => {
                    statements.insert(field(0), field(1));
                    wire(b'1', b"")
                }
                b'B' => match statements.get(&field(1)) {
                    Some(sql) => {
                        portals.insert(field(0), sql.clone());
                        wire(b'2', b"")
                    }
                    None => error("26000"),
                },
                b'D' if body[0] == b'P' => wire(b'n', b""),
                b'D' if statements.contains_key(&named()) => {
                    [wire(b't', &[0, 0]), wire(b'n', b"")].concat()
                }
                b'D' => error("26000"),
                b'C' => {
                    if body[0] == b'S' {
                        statements.remove(&named());
                    }
                    wire(b'3', b"")
                }
                b'E' => match portals.get(&field(0)) {
                    Some(sql) => self.run(shard, sql, &mut tx)?,
                    None => error("34000"),
                },
                _ => continue,
            };
            match head[0] {
                b'Q' if reply[0] == b'G' => {}
                b'Q' | b'S' | b'c' => reply.extend(wire(b'Z', &[tx.status])),
                _ => {
                    skipping = reply[0] == b'E';
                    if skipping && tx.status == b'T' {
                        tx.status = b'E';
                    }
                }
            }
            sock.write_all(&reply).await.ok()?;
        }
    }

    /// The answer to a statement, without ReadyForQuery. `None` closes the
    /// connection.
    fn run(&self, shard: usize, sql: &str, tx: &mut Tx) -> Option<Vec<u8>> {
        self.log.lock().unwrap().push((shard, sql.to_string()));
        let fault = {
            let mut faults = self.faults.lock().unwrap();
            let known =
                |(at, start, _): &(usize, &str, Fault)| *at == shard && sql.starts_with(*start);
            faults.iter().position(known).map(|i| faults.remove(i).2)
        };
        if fault == Some(Fault::CloseBefore) {
            return None;
        }
        let refused = match fault {
            Some(Fault::Refuse(code)) => Some(code),
            _ => None,
        };
        let answer = self.execute(shard, sql, refused, tx);
        (fault != Some(Fault::CloseAfter)).then_some(answer)
    }

    fn execute(&self, shard: usize, sql: &str, refused: Option<&str>, tx: &mut Tx) -> Vec<u8> {
        let sql = if sql == "END" { "COMMIT" } else { sql };
        let starts = |start: &str| sql.starts_with(start);
        let gid = sql.split('\'').nth(1).unwrap_or_default().to_string();
        if starts("COMMIT PREPARED") || starts("ROLLBACK PREPARED") {
            if let Some(code) = refused {
                return error(code);
            }
            let Some(writes) = self.prepared.lock().unwrap().remove(&(shard, gid)) else {
                return error("42704");
            };
            if starts("ROLLBACK") {
                return tag("ROLLBACK PREPARED");
            }
            self.store(shard, writes);
            return tag("COMMIT PREPARED");
        }
        if starts("ROLLBACK TO") && refused.is_none() && tx.status != b'I' {
            tx.status = b'T';
            tx.writes.truncate(tx.savepoint);
            return tag("ROLLBACK");
        }
        if ["COMMIT", "ROLLBACK", "PREPARE TRANSACTION"]
            .iter()
            .any(|s| starts(s))
        {
            // The transaction ends here, whatever becomes of it.
            let writes = std::mem::take(&mut tx.writes);
            let failed = std::mem::replace(&mut tx.status, b'I') == b'E';
            if let Some(code) = refused {
                return error(code);
            }
            if failed || starts("ROLLBACK") {
                return tag("ROLLBACK");
            }
            if starts("COMMIT") {
                self.store(shard, writes);
                return tag("COMMIT");
            }
            self.prepared.lock().unwrap().insert((shard, gid), writes);
            return tag("PREPARE TRANSACTION");
        }
        if let Some(code) = refused.or((tx.status == b'E').then_some("25P02")) {
            if tx.status == b'T' {
                tx.status = b'E';
            }
            return error(code);
        }
        if starts("SAVEPOINT") {
            tx.savepoint = tx.writes.len();
            return tag("SAVEPOINT");
        }
        if starts("BEGIN") {
            tx.status = b'T';
            tx.savepoint = 0;
            return tag("BEGIN");
        }
        if starts("DISCARD ALL") {
            if tx.status != b'I' {
                tx.status = b'E';
                return error("25001");
            }
            return tag("DISCARD ALL");
        }
        if sql.contains("pg_prepared_xacts") {
            let prepared = self.prepared.lock().unwrap();
            let here = prepared.keys().filter(|(at, _)| *at == shard);
            let rows: Vec<_> = here
                .map(|(_, gid)| vec![gid.clone(), "app".into()])
                .collect();
            return text_rows(&[("gid", 25), ("database", 25)], &rows);
        }
        let writes_in_with = starts("WITH") && sql.contains("DELETE");
        if starts("INSERT") || starts("UPDATE") || starts("COPY") || writes_in_with {
            if tx.status == b'T' || tx.executing {
                tx.writes.push(sql.to_string());
            } else {
                self.store(shard, vec![sql.to_string()]);
            }
        }
        for (verb, done) in [
            ("INSERT", "INSERT 0 1"),
            ("UPDATE", "UPDATE 1"),
            ("COPY", "COPY 1"),
        ] {
            if starts(verb) {
                return tag(done);
            }
        }
        match *self.value.lock().unwrap() {
            Some((oid, value)) => text_rows(&[("v", oid)], &[vec![value.into()]]),
            None => text_rows(&[("shard", 25)], &[vec![format!("s{shard}")]]),
        }
    }

    fn store(&self, shard: usize, writes: Vec<String>) {
        let mut stored = self.stored.lock().unwrap();
        stored.extend(writes.iter().map(|_| shard));
    }

    /// The shards of the committed writes.
    fn stored(&self) -> Vec<usize> {
        let mut stored = self.stored.lock().unwrap().clone();
        stored.sort_unstable();
        stored
    }

    fn fault(&self, shard: usize, statement: &'static str, fault: Fault) {
        self.faults.lock().unwrap().push((shard, statement, fault));
    }

    /// The statements that begin and end transactions, in order, as `(shard,
    /// statement)` without the names of prepared transactions.
    fn control(&self) -> Vec<(usize, String)> {
        let log = self.log.lock().unwrap();
        let control = ["BEGIN", "COMMIT", "ROLLBACK", "PREPARE"];
        log.iter()
            .filter(|(_, sql)| control.iter().any(|c| sql.starts_with(c)))
            .map(|(shard, sql)| (*shard, sql.split(" '").next().unwrap().to_string()))
            .collect()
    }

    fn ran(&self, shard: usize, text: &str) -> bool {
        let log = self.log.lock().unwrap();
        log.iter()
            .any(|(at, sql)| *at == shard && sql.contains(text))
    }

    fn prepared_on(&self) -> Vec<usize> {
        let prepared = self.prepared.lock().unwrap();
        prepared.keys().map(|(shard, _)| *shard).collect()
    }

    fn config(&self, log_dir: Option<&std::path::Path>) -> ProxyConfig {
        let mut config = test_config();
        config.nodes.clear();
        for addr in &self.addrs {
            config.add_node(addr, "primary").unwrap();
        }
        let shard = |(i, addr): (usize, &String)| ShardGroupConfig {
            id: format!("s{i}"),
            primary: addr.clone(),
            list_values: vec![format!("r{i}")],
            ..Default::default()
        };
        config.sharding = ShardingConfig {
            enabled: true,
            default_function: ShardFunction::List,
            two_phase_commit_mode: Some(TwoPhaseCommitMode::On),
            two_phase_journal_dir: log_dir.map(Into::into),
            shards: self.addrs.iter().enumerate().map(shard).collect(),
            tables: vec![ShardedTableConfig {
                name: "accounts".into(),
                key_columns: vec![ShardKeyColumn {
                    name: "region".into(),
                    family: KeyFamily::Text,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        config
    }

    fn logins(&self) -> Vec<(String, BackendConfig)> {
        let login = |addr: &String| BackendConfig {
            host: "127.0.0.1".into(),
            port: addr.rsplit_once(':').unwrap().1.parse().unwrap(),
            user: "app".into(),
            password: None,
            database: Some("app".into()),
            application_name: None,
            tls_mode: TlsMode::Disable,
            connect_timeout: Duration::from_secs(5),
            query_timeout: Duration::from_secs(5),
            tls_config: crate::backend::tls::default_client_config(),
        };
        let named = |(i, addr)| (format!("s{i}"), login(addr));
        self.addrs.iter().enumerate().map(named).collect()
    }
}

/// A write on `shard`.
fn insert(shard: usize) -> String {
    format!("INSERT INTO accounts (region, v) VALUES ('r{shard}', 1)")
}

fn parse(name: &str, sql: &str) -> Vec<u8> {
    wire(b'P', format!("{name}\0{sql}\0\0\0").as_bytes())
}

/// A Bind of the unnamed portal to the statement `name`, with text parameters.
fn bind(name: &str, values: &[&str]) -> Vec<u8> {
    let mut body = format!("\0{name}\0\0\0").into_bytes();
    body.extend_from_slice(&(values.len() as u16).to_be_bytes());
    for value in values {
        body.extend_from_slice(&(value.len() as u32).to_be_bytes());
        body.extend_from_slice(value.as_bytes());
    }
    body.extend_from_slice(&[0, 0]);
    wire(b'B', &body)
}

fn describe(name: &str) -> Vec<u8> {
    wire(b'D', format!("S{name}\0").as_bytes())
}

/// Execute of the unnamed portal.
fn execute() -> Vec<u8> {
    wire(b'E', &[0; 5])
}

/// Parse, Bind and Execute of an unnamed statement without parameters.
fn step(sql: &str) -> Vec<u8> {
    [parse("", sql), bind("", &[]), execute()].concat()
}

fn sync() -> Vec<u8> {
    wire(b'S', b"")
}

fn flush() -> Vec<u8> {
    wire(b'H', b"")
}

fn types(frames: &[Vec<u8>]) -> String {
    frames.iter().map(|frame| char::from(frame[0])).collect()
}

/// A client that reads the answer to a Flush, and notices the end of its
/// connection.
struct RawClient(TcpStream);

impl RawClient {
    async fn connect(server: &ProxyServer, config: &ProxyConfig) -> Self {
        let (proxy, client) = pair().await;
        let peer = proxy.peer_addr().unwrap();
        tokio::spawn(ProxyServer::handle_client(
            proxy,
            peer,
            server.state.clone(),
            Arc::new(config.clone()),
            server.shutdown_tx.clone(),
        ));
        let mut client = Self(client);
        let startup = startup_bytes_with_params(&[("user", "app"), ("database", "app")]);
        assert!(types(&client.ask(&startup, b'Z').await).ends_with('Z'));
        client
    }

    /// Send `bytes` and read up to the first message of type `last`, or to the
    /// end of the connection.
    async fn ask(&mut self, bytes: &[u8], last: u8) -> Vec<Vec<u8>> {
        self.0.write_all(bytes).await.unwrap();
        let mut frames: Vec<Vec<u8>> = Vec::new();
        while frames.last().is_none_or(|frame| frame[0] != last) {
            let read = tokio::time::timeout(Duration::from_secs(10), self.frame());
            match read.await.expect("an answer, or the end of the connection") {
                Some(frame) => frames.push(frame),
                None => break,
            }
        }
        frames
    }

    async fn frame(&mut self) -> Option<Vec<u8>> {
        let mut frame = vec![0; 5];
        self.0.read_exact(&mut frame).await.ok()?;
        let len = u32::from_be_bytes(frame[1..].try_into().unwrap()) as usize;
        frame.resize(len + 1, 0);
        self.0.read_exact(&mut frame[5..]).await.ok()?;
        Some(frame)
    }
}

/// A client with a transaction open: the shard where its `BEGIN` went, and the
/// two others.
struct Begun {
    cluster: Arc<Cluster>,
    server: ProxyServer,
    client: PgClient,
    home: usize,
    a: usize,
    b: usize,
    _log_dir: tempfile::TempDir,
}

impl Begun {
    async fn new() -> Self {
        Self::configured(|_| {}).await
    }

    async fn configured(change: impl Fn(&mut ProxyConfig)) -> Self {
        let cluster = Cluster::start(3).await;
        let log_dir = crate::test_tmp::tempdir();
        let mut config = cluster.config(Some(log_dir.path()));
        change(&mut config);
        let server = ProxyServer::new(config.clone()).unwrap();
        let mut client = PgClient::connect(&server, &config).await;
        assert_eq!(ready_status(&client.query("BEGIN").await), b'T');
        let home = cluster.control()[0].0;
        let coordinator = &server.state.sharding.as_ref().unwrap().two_phase;
        // As at startup: from here on, something pending is something new.
        assert_eq!(coordinator.recover_in_doubt(&[]).await, Ok(0));
        Self {
            cluster,
            server,
            client,
            home,
            a: (home + 1) % 3,
            b: (home + 2) % 3,
            _log_dir: log_dir,
        }
    }

    /// With a write on each of `shards`.
    async fn with_writes(shards: impl Fn(&Self) -> Vec<usize>) -> Self {
        let mut tx = Self::new().await;
        for shard in shards(&tx) {
            assert_eq!(
                tag_of(&tx.write(shard).await).as_deref(),
                Some("INSERT 0 1")
            );
        }
        tx
    }

    async fn write(&mut self, shard: usize) -> Vec<Vec<u8>> {
        self.client.query(&insert(shard)).await
    }

    /// The answer to the extended-protocol messages `batch`.
    async fn send(&mut self, batch: &[Vec<u8>]) -> Vec<Vec<u8>> {
        self.client.send_raw(&batch.concat()).await;
        self.client.reply().await
    }

    fn coordinator(&self) -> &TwoPhaseCoordinator {
        &self.server.state.sharding.as_ref().unwrap().two_phase
    }

    /// The client's next transaction runs as if nothing had happened.
    async fn assert_usable(&mut self) {
        let before = self.cluster.stored().len();
        assert_eq!(ready_status(&self.client.query("BEGIN").await), b'T');
        for shard in [self.a, self.b] {
            assert_eq!(
                tag_of(&self.write(shard).await).as_deref(),
                Some("INSERT 0 1")
            );
        }
        let end = self.client.query("COMMIT").await;
        assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
        assert_eq!(self.cluster.stored().len(), before + 2);
    }
}

/// Whoever can still refuse is asked first: the shards that wrote prepare,
/// then the one with an unlisted table commits, and only then the prepared
/// parts are committed.
#[tokio::test]
async fn a_commit_asks_every_shard_before_it_is_final() {
    let mut tx = Begun::new().await;
    let (home, a, b) = (tx.home, tx.a, tx.b);
    let unlisted = tx.client.query("INSERT INTO notes VALUES (1)").await;
    assert_eq!(tag_of(&unlisted).as_deref(), Some("INSERT 0 1"));
    assert!(tx.cluster.ran(home, "notes"));
    for shard in [a, b] {
        assert_eq!(
            tag_of(&tx.write(shard).await).as_deref(),
            Some("INSERT 0 1")
        );
    }
    let end = tx.client.query("COMMIT").await;
    assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
    assert_eq!(ready_status(&end), b'I');
    let mut control = tx.cluster.control();
    assert_eq!(control.len(), 9, "{control:?}");
    let mut shards = [home, a, b];
    shards.sort_unstable();
    control[3..6].sort_by_key(|(shard, _)| *shard); // side by side prepare
    control[6..9].sort_by_key(|(shard, _)| *shard); // side by side commit prepared
    let want = [
        (home, "BEGIN"),
        (a, "BEGIN"),
        (b, "BEGIN"),
        (shards[0], "PREPARE TRANSACTION"),
        (shards[1], "PREPARE TRANSACTION"),
        (shards[2], "PREPARE TRANSACTION"),
        (shards[0], "COMMIT PREPARED"),
        (shards[1], "COMMIT PREPARED"),
        (shards[2], "COMMIT PREPARED"),
    ];
    assert_eq!(control, want.map(|(shard, sql)| (shard, sql.to_string())));
    let mut everywhere = vec![home, a, b];
    everywhere.sort_unstable();
    assert_eq!(tx.cluster.stored(), everywhere);
    assert!(!tx.coordinator().recovery_pending());
    tx.assert_usable().await;
}

/// A deferred constraint fails at COMMIT: the client gets the shard's error,
/// not a confirmation.
#[tokio::test]
async fn a_commit_that_the_shard_refuses_is_not_confirmed() {
    for extended in [false, true] {
        let mut tx = Begun::with_writes(|tx| vec![tx.a]).await;
        tx.cluster.fault(tx.a, "COMMIT", Fault::Refuse("23505"));
        if extended {
            let frames = [
                wire(b'P', b"\0COMMIT\0\0\0"),
                wire(b'B', &[0; 8]),
                wire(b'E', &[0; 5]),
                wire(b'S', b""),
            ];
            tx.client.send_raw(&frames.concat()).await;
        } else {
            tx.client.send("COMMIT").await;
        }
        let end = tx.client.reply().await;
        assert_eq!(sqlstate_of(&end).as_deref(), Some("23505"), "{end:?}");
        assert_eq!((tag_of(&end), ready_status(&end)), (None, b'I'));
        assert!(tx.cluster.stored().is_empty());
        tx.assert_usable().await;
    }
}

/// A shard that cannot prepare: its error reaches the client, and no part of
/// the transaction stays open anywhere.
#[tokio::test]
async fn a_refused_prepare_leaves_nothing_behind() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    tx.cluster.fault(tx.b, "PREPARE", Fault::Refuse("55000"));
    let end = tx.client.query("COMMIT").await;
    assert_eq!(sqlstate_of(&end).as_deref(), Some("55000"), "{end:?}");
    let text = String::from_utf8_lossy(&end[0]).into_owned();
    assert!(text.contains("max_prepared_transactions"), "{text}");
    assert_eq!(ready_status(&end), b'I');
    assert_eq!(
        (tx.cluster.stored(), tx.cluster.prepared_on()),
        (vec![], vec![])
    );
    assert!(tx.cluster.ran(tx.a, "ROLLBACK PREPARED"));
    assert!(!tx.coordinator().recovery_pending());
    tx.assert_usable().await;
}

/// The answer to PREPARE was lost, so that part may be prepared: the client
/// learns that nothing is stored, and recovery rolls the part back.
#[tokio::test]
async fn a_prepare_without_an_answer_is_left_to_recovery() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    tx.cluster.fault(tx.b, "PREPARE", Fault::CloseAfter);
    let end = tx.client.query("COMMIT").await;
    assert_eq!(sqlstate_of(&end).as_deref(), Some("40001"), "{end:?}");
    assert_eq!(tx.cluster.prepared_on(), [tx.b]);
    assert!(tx.coordinator().recovery_pending());
    assert_eq!(tx.coordinator().recover_in_doubt(&[]).await, Ok(1));
    assert_eq!(
        (tx.cluster.stored(), tx.cluster.prepared_on()),
        (vec![], vec![])
    );
    assert!(!tx.coordinator().recovery_pending());
    tx.assert_usable().await;
}

/// Once the decision is logged, a lost connection does not change it: the part
/// is committed on a new one, and if that fails too, later.
#[tokio::test]
async fn a_logged_commit_survives_lost_connections() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    let mut both = vec![tx.a, tx.b];
    both.sort_unstable();
    tx.cluster
        .fault(tx.b, "COMMIT PREPARED", Fault::CloseBefore);
    let end = tx.client.query("COMMIT").await;
    assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
    assert_eq!(tx.cluster.stored(), both);

    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    let mut both = vec![tx.a, tx.b];
    both.sort_unstable();
    for _ in 0..2 {
        tx.cluster
            .fault(tx.b, "COMMIT PREPARED", Fault::CloseBefore);
    }
    let end = tx.client.query("COMMIT").await;
    assert_eq!(sqlstate_of(&end).as_deref(), Some("08007"), "{end:?}");
    assert_eq!(
        (tx.cluster.stored(), tx.cluster.prepared_on()),
        (vec![tx.a], vec![tx.b])
    );
    assert_eq!(tx.coordinator().recover_in_doubt(&[]).await, Ok(1));
    assert_eq!(
        (tx.cluster.stored(), tx.cluster.prepared_on()),
        (both, vec![])
    );
}

/// A shard whose connection is gone has rolled its part back.
#[tokio::test]
async fn a_transaction_that_lost_a_shard_is_not_committed() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    tx.cluster.closing[tx.a].notify_waiters();
    let end = tx.client.query("COMMIT").await;
    assert_eq!(sqlstate_of(&end).as_deref(), Some("40001"), "{end:?}");
    assert_eq!(
        (tx.cluster.stored(), tx.cluster.prepared_on()),
        (vec![], vec![])
    );
    tx.assert_usable().await;
}

/// A shard that does not begin gets no statement of the transaction: it would
/// commit at once.
#[tokio::test]
async fn a_shard_that_cannot_begin_gets_no_statement() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a]).await;
    tx.cluster.fault(tx.b, "BEGIN", Fault::Refuse("57P03"));
    let refused = tx.write(tx.b).await;
    assert_eq!(
        sqlstate_of(&refused).as_deref(),
        Some("08006"),
        "{refused:?}"
    );
    assert!(!tx.cluster.ran(tx.b, "INSERT"));
    // The statement failed: a COMMIT must not store the rest without it.
    assert_eq!(ready_status(&refused), b'E');
    let end = tx.client.query("COMMIT").await;
    assert_eq!(tag_of(&end).as_deref(), Some("ROLLBACK"), "{end:?}");
    assert!(tx.cluster.stored().is_empty());
    tx.assert_usable().await;
}

/// After an error the transaction is over on every shard, not only on the one
/// that reported it.
#[tokio::test]
async fn an_error_on_one_shard_aborts_the_transaction_on_all() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    tx.cluster.fault(tx.a, "INSERT", Fault::Refuse("23505"));
    let failed = tx.write(tx.a).await;
    assert_eq!(sqlstate_of(&failed).as_deref(), Some("23505"));
    assert_eq!(ready_status(&failed), b'E');
    let sql = format!("UPDATE accounts SET v = 2 WHERE region = 'r{}'", tx.b);
    let next = tx.client.query(&sql).await;
    assert_eq!(sqlstate_of(&next).as_deref(), Some("25P02"), "{next:?}");
    assert_eq!(ready_status(&next), b'E');
    assert!(!tx.cluster.ran(tx.b, "UPDATE"));
    let end = tx.client.query("COMMIT").await;
    assert_eq!(tag_of(&end).as_deref(), Some("ROLLBACK"), "{end:?}");
    assert!(tx.cluster.stored().is_empty());
    tx.assert_usable().await;
}

/// The next process finishes what the log of the last one leaves open, and
/// nothing else: a prepared transaction it does not know belongs to another
/// proxy. Two processes never work from one log.
#[tokio::test]
async fn recovery_goes_by_its_own_log() {
    let cluster = Cluster::start(2).await;
    let dir = crate::test_tmp::tempdir();
    let logins = cluster.logins();
    let first = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
    for crash in [
        TwoPhaseFaultPoint::CrashAfterLogBeforeCommit,
        TwoPhaseFaultPoint::CrashAfterPrepareBeforeLog,
    ] {
        let write = |(id, login): &(String, BackendConfig)| {
            (
                id.clone(),
                login.clone(),
                vec!["INSERT INTO t VALUES (1)".to_string()],
            )
        };
        let parts = logins.iter().map(write).collect();
        assert!(first.execute_2pc(parts, true, crash).await.is_err());
    }
    assert_eq!(cluster.prepared_on(), [0, 0, 1, 1]);
    let foreign = (1, "hdb2pc_7_of_another_proxy_1".to_string());
    cluster.prepared.lock().unwrap().insert(foreign, vec![]);
    drop(first);
    // It crashed while it was writing a line.
    let log = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_none_or(|e| e != "lock"))
        .unwrap();
    let torn = [std::fs::read(&log).unwrap(), b"{\"tx_id\":\"hdb2".to_vec()];
    std::fs::write(&log, torn.concat()).unwrap();

    let second = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
    assert!(second.recovery_pending());
    assert_eq!(second.recover_in_doubt(&logins).await, Ok(4));
    assert_eq!(cluster.stored(), [0, 1], "one decided, one not");
    assert_eq!(cluster.prepared_on(), [1], "the other proxy's");
    assert!(!second.recovery_pending());

    let third = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
    let busy = third.recover_in_doubt(&logins).await.unwrap_err();
    assert!(busy.contains("another process"), "{busy}");
    assert!(third.recovery_pending(), "it tries again");
    drop(second);
    assert_eq!(third.recover_in_doubt(&logins).await, Ok(0));
    assert_eq!(cluster.prepared_on(), [1]);
}

/// Rewrite rules, the tenant filter and routing hints apply to a statement
/// that runs on a shard as to any other. Its shard hint is still read.
#[cfg(all(
    feature = "query-rewriting",
    feature = "multi-tenancy",
    feature = "routing-hints"
))]
#[tokio::test]
async fn a_sharded_statement_passes_the_policies_of_any_other() {
    let cluster = Cluster::start(2).await;
    let mut config = cluster.config(None);
    config.routing_hints.enabled = true;
    config.query_rewrite.enabled = true;
    config.query_rewrite.rules = vec![crate::config::RewriteRuleToml {
        match_table: Some("acounts".into()),
        replace_table_with: Some("accounts".into()),
        ..Default::default()
    }];
    config.multi_tenancy.enabled = true;
    config.multi_tenancy.identify_by = "user".into();
    config.multi_tenancy.tenant_column = "org".into();
    config.multi_tenancy.tenant_tables = vec!["accounts".into()];
    config.multi_tenancy.tenants = vec!["app".into()];
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut client = PgClient::connect(&server, &config).await;

    let read = client
        .query("SELECT v FROM acounts WHERE region = 'r1'")
        .await;
    assert_eq!(sqlstate_of(&read), None, "{read:?}");
    let reads = |shard| {
        let log = cluster.log.lock().unwrap();
        let reads = log.iter().filter(|(at, _)| *at == shard);
        let reads = reads.filter(|(_, sql)| sql.contains("SELECT v"));
        reads.map(|(_, sql)| sql.clone()).collect::<Vec<_>>()
    };
    assert_eq!((reads(0).len(), reads(1).len()), (0, 1));
    let sql = &reads(1)[0];
    assert!(
        sql.contains("accounts") && !sql.contains("acounts"),
        "{sql}"
    );
    assert!(sql.contains("org") && sql.contains("'app'"), "{sql}");

    let hinted = "/*helios:route=primary,shard=s0*/ SELECT v FROM accounts";
    let read = client.query(hinted).await;
    assert_eq!(sqlstate_of(&read), None, "{read:?}");
    assert_eq!((reads(0).len(), reads(1).len()), (1, 1));

    let plan = client
        .query("EXPLAIN SHARD SELECT v FROM accounts WHERE region = 'r0'")
        .await;
    assert_eq!(sqlstate_of(&plan), None, "{plan:?}");
    assert!(plan.iter().any(|f| f[0] == b'D'), "{plan:?}");
    assert_eq!(
        (reads(0).len(), reads(1).len()),
        (1, 1),
        "explained, not run"
    );
}

/// The shards answer a read of all of them in text. A client that asked for
/// binary results gets those, or an error: never text that is called binary.
#[tokio::test]
async fn a_read_of_every_shard_is_binary_where_asked_or_refused() {
    let cluster = Cluster::start(2).await;
    let config = cluster.config(None);
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut client = PgClient::connect(&server, &config).await;
    let batch = [
        wire(b'P', b"\0SELECT v FROM accounts\0\0\0"),
        // No parameters, every column in binary.
        wire(b'B', &[0, 0, 0, 0, 0, 0, 0, 1, 0, 1]),
        wire(b'D', b"P\0"),
        wire(b'E', &[0, 0, 0, 0, 0]),
        wire(b'C', b"P\0"),
        wire(b'S', b""),
    ]
    .concat();

    *cluster.value.lock().unwrap() = Some((701, "12.5"));
    client.send_raw(&batch).await;
    let reply = client.reply().await;
    let tags: Vec<u8> = reply.iter().map(|f| f[0]).collect();
    assert_eq!(tags, b"12TDDC3Z", "{reply:?}");
    let value = [&8u32.to_be_bytes()[..], &12.5f64.to_be_bytes()].concat();
    for row in reply.iter().filter(|f| f[0] == b'D') {
        assert_eq!(row[7..], value);
    }

    // Row 19: binary `numeric` (OID 1700) is encoded in exact PostgreSQL wire format.
    *cluster.value.lock().unwrap() = Some((1700, "12.5"));
    client.send_raw(&batch).await;
    let reply = client.reply().await;
    let tags: Vec<u8> = reply.iter().map(|f| f[0]).collect();
    assert_eq!(tags, b"12TDDC3Z", "{reply:?}");
    let numeric_12_5 = [
        12u32.to_be_bytes().as_slice(),
        &2u16.to_be_bytes(),      // ndigits = 2
        &0i16.to_be_bytes(),      // weight = 0
        &0x0000u16.to_be_bytes(), // sign = positive
        &1u16.to_be_bytes(),      // dscale = 1
        &12u16.to_be_bytes(),     // integer digit 12
        &5000u16.to_be_bytes(),   // fractional digit .5000
    ]
    .concat();
    for row in reply.iter().filter(|f| f[0] == b'D') {
        assert_eq!(row[7..], numeric_12_5);
    }

    // Unsupported binary OID (`point`, OID 600) still fails closed with 0A000.
    *cluster.value.lock().unwrap() = Some((600, "(1,2)"));
    client.send_raw(&batch).await;
    let reply = client.reply().await;
    let tags: Vec<u8> = reply.iter().map(|f| f[0]).collect();
    assert_eq!(tags, b"12TEZ", "{reply:?}");
    assert_eq!(sqlstate_of(&reply).as_deref(), Some("0A000"));

    // Restore a text-representable value and confirm text scatter still works.
    *cluster.value.lock().unwrap() = Some((1700, "12.5"));

    let text = client.query("SELECT v FROM accounts").await;
    assert_eq!(sqlstate_of(&text), None, "{text:?}");
    let rows = text.iter().filter(|f| f[0] == b'D');
    assert_eq!(rows.filter(|row| row.ends_with(b"12.5")).count(), 2);
}

/// Connections the proxy opens to several shards for one statement follow
/// `[tls]` like the session's own.
#[tokio::test]
async fn connections_across_shards_follow_the_tls_settings() {
    let cluster = Cluster::start(2).await;
    let mut config = cluster.config(None);
    config.tls = Some(crate::config::TlsConfig {
        backend_tls_mode: crate::config::BackendTlsMode::Require,
        ..Default::default()
    });
    let server = ProxyServer::new(config.clone()).unwrap();
    let sharding = server.state.sharding.as_ref().unwrap();
    let logins =
        ProxyServer::shard_logins(&[0, 1], "app", None, None, sharding, &server.state, &config);
    assert_eq!(logins.len(), 2);
    for (_, login) in logins.values() {
        assert_eq!(login.tls_mode, TlsMode::Require);
    }
}

/// With transaction pooling an idle session holds no backend connection:
/// after a read of every shard all of them go back to the pool.
#[cfg(feature = "pool-modes")]
#[tokio::test]
async fn an_idle_session_holds_no_shard_connection() {
    let cluster = Cluster::start(3).await;
    let mut config = cluster.config(None);
    config.pool_mode.mode = crate::config::PoolingMode::Transaction;
    config.pool_mode.reset_on_owner_change = false;
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut client = PgClient::connect(&server, &config).await;
    let answer = client.query("SELECT region FROM accounts").await;
    assert_eq!(ready_status(&answer), b'I', "{answer:?}");
    // The resets follow the answer.
    let released = |shard| cluster.ran(shard, "DISCARD ALL");
    tokio::time::timeout(Duration::from_secs(10), async {
        while !(0..3).all(released) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("every shard's connection is released");
    let answer = client.query("SELECT region FROM accounts").await;
    assert_eq!(ready_status(&answer), b'I', "{answer:?}");
}

/// Parse, Bind, Execute and Sync of an unnamed statement without parameters.
fn unnamed_cycle(sql: &str) -> Vec<u8> {
    [
        wire(b'P', format!("\0{sql}\0\0\0").as_bytes()),
        wire(b'B', &[0; 8]),
        wire(b'E', &[0; 5]),
        wire(b'S', b""),
    ]
    .concat()
}

/// A savepoint holds on every shard of the transaction, also on one that
/// joins after it: rolling back to it undoes the later writes everywhere.
#[tokio::test]
async fn a_savepoint_holds_on_every_shard() {
    for extended in [false, true] {
        let mut tx = Begun::with_writes(|tx| vec![tx.a]).await;
        let saved = tx.client.query("SAVEPOINT s").await;
        assert_eq!(tag_of(&saved).as_deref(), Some("SAVEPOINT"), "{saved:?}");
        for shard in [tx.a, tx.b] {
            tx.write(shard).await;
        }
        assert!(tx.cluster.ran(tx.b, "SAVEPOINT s"), "it joined later");
        // An error is undone with the rest.
        tx.cluster.fault(tx.b, "INSERT", Fault::Refuse("23505"));
        assert_eq!(ready_status(&tx.write(tx.b).await), b'E');
        let back = if extended {
            tx.client.send_raw(&unnamed_cycle("ROLLBACK TO s")).await;
            tx.client.reply().await
        } else {
            tx.client.query("ROLLBACK TO s").await
        };
        assert_eq!(tag_of(&back).as_deref(), Some("ROLLBACK"), "{back:?}");
        assert_eq!(ready_status(&back), b'T');
        let end = tx.client.query("COMMIT").await;
        assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
        assert_eq!(tx.cluster.stored(), [tx.a], "the write before it");
        tx.assert_usable().await;
    }
}

/// A shard that joins later begins with the modes of the client's BEGIN.
#[tokio::test]
async fn a_shard_begins_with_the_modes_of_the_transaction() {
    let mut tx = Begun::new().await;
    tx.client.query("ROLLBACK").await;
    tx.client.query("BEGIN ISOLATION LEVEL SERIALIZABLE").await;
    for shard in [tx.a, tx.b] {
        tx.write(shard).await;
    }
    for shard in [tx.a, tx.b] {
        assert!(tx.cluster.ran(shard, "BEGIN ISOLATION LEVEL SERIALIZABLE"));
    }
    let end = tx.client.query("COMMIT").await;
    assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
}

/// A COMMIT inside a string of statements would end the transaction on one
/// shard only. It is refused, and the transaction goes on.
#[tokio::test]
async fn a_commit_among_other_statements_is_refused_on_several_shards() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    let sql = format!(
        "INSERT INTO accounts (region, v) VALUES ('r{}', 9); COMMIT",
        tx.a
    );
    for sql in [
        sql.as_str(),
        "COMMIT; SELECT 1",
        "COMMIT AND CHAIN",
        "ROLLBACK AND CHAIN",
        "PREPARE TRANSACTION 'x'",
    ] {
        let refused = tx.client.query(sql).await;
        assert_eq!(sqlstate_of(&refused).as_deref(), Some("0A000"), "{sql}");
        assert_eq!(ready_status(&refused), b'T', "{sql}");
    }
    assert!(tx.cluster.stored().is_empty());
    let end = tx.client.query("COMMIT AND NO CHAIN").await;
    assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
    assert_eq!(tx.cluster.stored().len(), 2);
    tx.assert_usable().await;
}

/// After a read of every shard has lost one of them, a statement for that
/// shard does not run on a new connection, where it would commit at once.
#[tokio::test]
async fn nothing_runs_after_a_shard_was_lost() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    tx.cluster.fault(tx.a, "SELECT", Fault::CloseBefore);
    let lost = tx.client.query("SELECT region FROM accounts").await;
    assert!(sqlstate_of(&lost).is_some(), "{lost:?}");
    assert_eq!(ready_status(&lost), b'E', "{lost:?}");
    for shard in [tx.a, tx.b] {
        let next = tx.write(shard).await;
        assert!(sqlstate_of(&next).is_some(), "{next:?}");
        assert_eq!(ready_status(&next), b'E', "{next:?}");
    }
    tx.client.query("ROLLBACK").await;
    assert!(tx.cluster.stored().is_empty());
    tx.assert_usable().await;
}

/// A failed read of every shard aborts the transaction for the client. The
/// other shards do not know: no statement runs there and nothing commits.
#[tokio::test]
async fn a_failed_read_of_every_shard_aborts_the_transaction() {
    for (extended, end) in [(false, "COMMIT"), (true, "COMMIT"), (false, "ROLLBACK")] {
        let mut tx = Begun::with_writes(|tx| vec![tx.a]).await;
        tx.cluster.fault(tx.b, "SELECT", Fault::Refuse("22012"));
        let read = "SELECT region FROM accounts";
        let failed = if extended {
            tx.client.send_raw(&unnamed_cycle(read)).await;
            tx.client.reply().await
        } else {
            tx.client.query(read).await
        };
        assert!(sqlstate_of(&failed).is_some(), "{failed:?}");
        assert_eq!(ready_status(&failed), b'E', "{failed:?}");
        for sql in ["INSERT INTO notes VALUES (1)", "SAVEPOINT s", read] {
            let next = tx.client.query(sql).await;
            assert_eq!(sqlstate_of(&next).as_deref(), Some("25P02"), "{sql}");
            assert_eq!(ready_status(&next), b'E', "{sql}");
        }
        assert!(!tx.cluster.ran(tx.home, "notes"));
        let ended = tx.client.query(end).await;
        assert_eq!(tag_of(&ended).as_deref(), Some("ROLLBACK"), "{ended:?}");
        assert!(tx.cluster.stored().is_empty());
        tx.assert_usable().await;
    }
}

/// A shard that does not know the part it prepared has lost it: that is no
/// confirmation of the commit.
#[tokio::test]
async fn a_lost_part_is_not_reported_as_committed() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    for _ in 0..2 {
        tx.cluster
            .fault(tx.b, "COMMIT PREPARED", Fault::Refuse("42704"));
    }
    let end = tx.client.query("COMMIT").await;
    assert_eq!(sqlstate_of(&end).as_deref(), Some("08007"), "{end:?}");
}

/// A PREPARE without an answer may still take effect later. Recovery goes on
/// looking for that part when its shard does not know it yet.
#[tokio::test]
async fn recovery_waits_for_a_late_prepare() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a, tx.b]).await;
    tx.cluster.fault(tx.b, "PREPARE", Fault::CloseBefore);
    let end = tx.client.query("COMMIT").await;
    assert_eq!(sqlstate_of(&end).as_deref(), Some("40001"), "{end:?}");
    let early = tx.coordinator().recover_in_doubt(&[]).await;
    assert!(early.unwrap_err().contains("may still prepare it"));
    assert!(tx.coordinator().recovery_pending());
    let gid = {
        let log = tx.cluster.log.lock().unwrap();
        let prepare = |(at, sql): &&(usize, String)| *at == tx.b && sql.starts_with("PREPARE");
        let (_, sql) = log.iter().find(prepare).unwrap();
        sql.split('\'').nth(1).unwrap().to_string()
    };
    let late = (tx.b, gid);
    tx.cluster.prepared.lock().unwrap().insert(late, vec![]);
    assert_eq!(tx.coordinator().recover_in_doubt(&[]).await, Ok(1));
    assert!(tx.cluster.prepared_on().is_empty());
    assert!(!tx.coordinator().recovery_pending());
}

/// The proxy's own simple Queries on a shard destroy the unnamed statement
/// there: the same statement is parsed again in the next transaction.
#[tokio::test]
async fn an_unnamed_statement_is_parsed_again_in_the_next_transaction() {
    let mut tx = Begun::new().await;
    tx.client.query("ROLLBACK").await;
    let update = |shard| format!("UPDATE accounts SET v = 2 WHERE region = 'r{shard}'");
    for _ in 0..2 {
        tx.client.query("BEGIN").await;
        for shard in [tx.a, tx.b] {
            tx.client.send_raw(&unnamed_cycle(&update(shard))).await;
            let done = tx.client.reply().await;
            assert_eq!(tag_of(&done).as_deref(), Some("UPDATE 1"), "{done:?}");
        }
        let end = tx.client.query("COMMIT").await;
        assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
    }
    assert_eq!(tx.cluster.stored().len(), 4);
}

/// Every shard gets the Parse of an unnamed statement that all of them run,
/// however often the client repeats it.
#[tokio::test]
async fn a_broadcast_carries_its_parse_to_every_shard() {
    let mut tx = Begun::new().await;
    tx.client.query("ROLLBACK").await;
    let ddl = "ALTER TABLE accounts ADD COLUMN note text";
    for round in 1..=2 {
        tx.client.send_raw(&unnamed_cycle(ddl)).await;
        let done = tx.client.reply().await;
        let tags: Vec<u8> = done.iter().map(|f| f[0]).collect();
        assert!(tags.starts_with(b"12"), "{done:?}");
        assert_eq!(sqlstate_of(&done), None, "{done:?}");
        let log = tx.cluster.log.lock().unwrap();
        for shard in 0..3 {
            let ran = log.iter().filter(|(at, sql)| *at == shard && sql == ddl);
            assert_eq!(ran.count(), round, "shard {shard}");
        }
    }
}

/// Two writers without two-phase commit: the refused statement fails the
/// transaction, so its COMMIT does not store the other part alone.
#[tokio::test]
async fn a_refused_second_writer_fails_the_transaction() {
    for extended in [false, true] {
        let mut tx = Begun::configured(|config| {
            config.sharding.two_phase_commit_mode = Some(TwoPhaseCommitMode::Off);
        })
        .await;
        tx.write(tx.a).await;
        let refused = if extended {
            tx.send(&[step(&insert(tx.b)), sync()]).await
        } else {
            tx.write(tx.b).await
        };
        assert_eq!(sqlstate_of(&refused).as_deref(), Some("0A000"));
        assert_eq!(ready_status(&refused), b'E', "{refused:?}");
        let end = tx.client.query("COMMIT").await;
        assert_eq!(tag_of(&end).as_deref(), Some("ROLLBACK"), "{end:?}");
        assert!(tx.cluster.stored().is_empty());
    }
}

/// A driver prepares with a Flush and sends the values afterwards (asyncpg
/// does so for every statement): each execution runs on the shard of its own
/// values, and the client gets exactly the answers it asked for.
#[tokio::test]
async fn a_statement_prepared_with_a_flush_runs_on_the_shard_of_its_values() {
    let sql = "INSERT INTO accounts (region, v) VALUES ($1, 1)";
    for pooled in [false, cfg!(feature = "pool-modes")] {
        for (name, in_tx) in [("ins", false), ("", false), ("ins", true), ("", true)] {
            let mut tx = Begun::configured(|config| pool_transactions(config, pooled)).await;
            if !in_tx {
                tx.client.query("ROLLBACK").await;
            }
            let values = [format!("r{}", tx.a), format!("r{}", tx.b)];
            let run = |value: &str| [bind(name, &[value]), execute(), sync()].concat();
            let first = [parse(name, sql), describe(name), flush(), run(&values[0])];
            let done = tx.send(&first).await;
            assert_eq!(types(&done), "1tn2CZ", "{done:?}");
            assert_eq!(ready_status(&done), if in_tx { b'T' } else { b'I' });
            let done = tx.send(&[run(&values[1])]).await;
            assert_eq!(types(&done), "2CZ", "{done:?}");
            if in_tx {
                let end = tx.client.query("COMMIT").await;
                assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
            }
            let mut both = [tx.a, tx.b];
            both.sort_unstable();
            assert_eq!(tx.cluster.stored(), both, "{name:?} {in_tx} {pooled}");
        }
    }
}

fn pool_transactions(config: &mut ProxyConfig, pooled: bool) {
    #[cfg(feature = "pool-modes")]
    if pooled {
        config.pool_mode.mode = crate::config::PoolingMode::Transaction;
    }
    let _ = (config, pooled);
}

/// The Parse of such a prepare fails: the client gets that error once, and
/// what it sent up to its Sync is skipped.
#[tokio::test]
async fn a_failed_prepare_with_a_flush_skips_to_the_sync() {
    for in_tx in [false, true] {
        let mut tx = Begun::new().await;
        if !in_tx {
            tx.client.query("ROLLBACK").await;
        }
        let write = insert(tx.a);
        let batch = [parse("p", "nonsense"), describe("p"), flush(), step(&write)];
        let failed = tx.send(&[batch.concat(), sync()]).await;
        assert_eq!(types(&failed), "EZ", "{failed:?}");
        assert_eq!(sqlstate_of(&failed).as_deref(), Some("42601"));
        assert_eq!(ready_status(&failed), if in_tx { b'E' } else { b'I' });
        if in_tx {
            tx.client.query("ROLLBACK").await;
        }
        assert!(tx.cluster.stored().is_empty());
        tx.assert_usable().await;
    }
}

/// A Flush after an Execute leaves its cycle open on one shard. What follows
/// runs there when it belongs there; else the session ends, and nothing of
/// the cycle is stored.
#[tokio::test]
async fn an_open_pipeline_does_not_cross_shards() {
    let cluster = Cluster::start(2).await;
    let config = cluster.config(None);
    let server = ProxyServer::new(config.clone()).unwrap();
    let query = |sql: String| wire(b'Q', format!("{sql}\0").as_bytes());
    for (next, stays) in [
        ([step(&insert(0)), sync()].concat(), true),
        ([step(&insert(1)), sync()].concat(), false),
        ([step("SELECT v FROM accounts"), sync()].concat(), false),
        (query(insert(1)), false),
    ] {
        let mut client = RawClient::connect(&server, &config).await;
        let open = [step(&insert(0)), flush()].concat();
        let first = client.ask(&open, b'C').await;
        assert_eq!(types(&first), "12C", "{first:?}");
        let rest = client.ask(&next, b'Z').await;
        let stored = std::mem::take(&mut *cluster.stored.lock().unwrap());
        if stays {
            assert_eq!(types(&rest), "12CZ", "{rest:?}");
            assert_eq!(stored, [0, 0]);
        } else {
            assert_eq!(types(&rest), "E", "closed after it: {rest:?}");
            assert_eq!(sqlstate_of(&rest).as_deref(), Some("0A000"));
            assert!(stored.is_empty(), "{stored:?}");
        }
    }
}

/// The unnamed statement belongs to the session. Bound again without a Parse
/// it goes to the shard of its new values, which may still hold an older one;
/// once closed it is gone on every shard.
#[tokio::test]
async fn the_unnamed_statement_follows_its_values_to_another_shard() {
    let mut tx = Begun::new().await;
    tx.client.query("ROLLBACK").await;
    let (a, b) = (format!("r{}", tx.a), format!("r{}", tx.b));
    let update = "UPDATE accounts SET v = 2 WHERE region = $1";
    let run = |name: &str, value: &str| [bind(name, &[value]), execute(), sync()].concat();

    let older = parse("", "INSERT INTO accounts (region, v) VALUES ($1, 1)");
    let done = tx.send(&[older, run("", &b)]).await;
    assert_eq!(tag_of(&done).as_deref(), Some("INSERT 0 1"), "{done:?}");
    let done = tx.send(&[parse("", update), run("", &a)]).await;
    assert_eq!(tag_of(&done).as_deref(), Some("UPDATE 1"), "{done:?}");
    for value in [&b, &a, &b] {
        let done = tx.send(&[run("", value)]).await;
        assert_eq!(tag_of(&done).as_deref(), Some("UPDATE 1"), "{done:?}");
        assert_eq!(types(&done), "2CZ", "{done:?}");
    }
    let described = tx.send(&[describe(""), sync()]).await;
    assert_eq!(types(&described), "tnZ", "{described:?}");
    assert_eq!(tx.cluster.stored().len(), 5);

    let closed = tx.send(&[wire(b'C', b"S\0"), sync()]).await;
    assert_eq!(types(&closed), "3Z", "{closed:?}");
    let named = tx.send(&[parse("up", update), run("up", &a)]).await;
    assert_eq!(tag_of(&named).as_deref(), Some("UPDATE 1"), "{named:?}");
    let gone = tx.send(&[run("", &a)]).await;
    assert_eq!(sqlstate_of(&gone).as_deref(), Some("26000"), "{gone:?}");
    assert_eq!(tx.cluster.stored().len(), 6);
}

/// A transaction that is open on one shard ends there, also when that shard
/// counts as unhealthy by then: on any other its COMMIT would confirm nothing.
#[tokio::test]
async fn a_transaction_ends_on_the_shard_it_is_open_on() {
    for end in ["COMMIT", "END"] {
        for extended in [false, true] {
            let mut tx = Begun::with_writes(|tx| vec![tx.home]).await;
            let addr = tx.cluster.addrs[tx.home].clone();
            let state = &tx.server.state;
            ProxyServer::note_backend_failure(state, &addr, "Backend closed mid-response");
            assert!(!state.health.load().get(&addr).unwrap().healthy);
            let ended = if extended {
                tx.send(&[step(end), sync()]).await
            } else {
                tx.client.query(end).await
            };
            assert_eq!(tag_of(&ended).as_deref(), Some("COMMIT"), "{ended:?}");
            assert_eq!(ready_status(&ended), b'I');
            assert_eq!(tx.cluster.stored(), [tx.home]);
        }
    }
}

/// Its shards do not know that a transaction failed on another one. A Parse or
/// a bare Sync is not answered by them, or the client would see it open again.
#[tokio::test]
async fn a_failed_transaction_stays_failed_until_it_ends() {
    for fault in [Fault::Refuse("22012"), Fault::CloseBefore] {
        let mut tx = Begun::with_writes(|tx| vec![tx.a]).await;
        tx.cluster.fault(tx.b, "SELECT", fault);
        let failed = tx.client.query("SELECT region FROM accounts").await;
        assert_eq!(ready_status(&failed), b'E', "{failed:?}");

        let prepared = [parse("p", "SELECT 1"), describe("p"), sync()];
        let next = tx.send(&prepared).await;
        let code = sqlstate_of(&next);
        assert!(
            matches!(code.as_deref(), Some("25P02" | "40001")),
            "{next:?}"
        );
        assert_eq!(ready_status(&next), b'E', "{next:?}");
        let bare = tx.send(&[sync()]).await;
        assert_eq!((types(&bare).as_str(), ready_status(&bare)), ("Z", b'E'));
        assert_eq!(ready_status(&tx.write(tx.a).await), b'E');

        // Its end may be prepared, as on PostgreSQL.
        let end = [parse("end", "ROLLBACK"), describe("end"), sync()];
        let ready = tx.send(&end).await;
        assert_eq!(types(&ready), "1tnZ", "{ready:?}");
        assert_eq!(ready_status(&ready), b'E');
        let ended = tx.send(&[bind("end", &[]), execute(), sync()]).await;
        assert_eq!(tag_of(&ended).as_deref(), Some("ROLLBACK"), "{ended:?}");
        assert_eq!(ready_status(&ended), b'I');
        assert!(tx.cluster.stored().is_empty());
        tx.assert_usable().await;
    }
}

/// The transaction is open on one shard; a message brings a write for another
/// one together with the COMMIT, which that one would run alone.
#[tokio::test]
async fn a_commit_next_to_a_write_for_another_shard_is_refused() {
    let mut tx = Begun::new().await;
    let write = insert(tx.a);
    let pipeline = [step(&write), step("COMMIT"), sync()];
    for refused in [
        tx.client.query(&format!("{write}; COMMIT")).await,
        tx.send(&pipeline).await,
    ] {
        let code = sqlstate_of(&refused);
        assert_eq!(code.as_deref(), Some("0A000"), "{refused:?}");
        assert_eq!(ready_status(&refused), b'T', "{refused:?}");
    }
    assert!(!tx.cluster.ran(tx.a, "INSERT"));
    tx.write(tx.a).await;
    let end = tx.client.query("COMMIT").await;
    assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
    assert_eq!(tx.cluster.stored(), [tx.a]);
}

/// A Bind without its Execute leaves a portal behind, which no shard can hold
/// for a read of all of them. The transaction fails, and ends on every shard.
#[tokio::test]
async fn a_portal_over_several_shards_is_refused_in_a_transaction() {
    let mut tx = Begun::with_writes(|tx| vec![tx.a]).await;
    let read = "SELECT region FROM accounts";
    let refused = tx.send(&[parse("", read), bind("", &[]), sync()]).await;
    assert_eq!(sqlstate_of(&refused).as_deref(), Some("0A000"));
    assert_eq!(ready_status(&refused), b'E', "{refused:?}");
    let end = tx.client.query("ROLLBACK").await;
    assert_eq!(tag_of(&end).as_deref(), Some("ROLLBACK"), "{end:?}");
    for shard in [tx.home, tx.a] {
        assert!(tx.cluster.ran(shard, "ROLLBACK"), "shard {shard}");
    }
    assert!(tx.cluster.stored().is_empty());
    tx.assert_usable().await;
}

/// The same when it is the first statement after BEGIN: the shard that has the
/// transaction open does not know that it failed, and COMMIT rolls it back.
#[tokio::test]
async fn a_commit_after_a_refused_first_portal_is_a_rollback() {
    let read = "SELECT region FROM accounts";
    for extended in [false, true] {
        let mut tx = Begun::new().await;
        let refused = tx.send(&[parse("", read), bind("", &[]), sync()]).await;
        assert_eq!(sqlstate_of(&refused).as_deref(), Some("0A000"));
        assert_eq!(ready_status(&refused), b'E', "{refused:?}");
        let end = if extended {
            let commit = [parse("", "COMMIT"), bind("", &[]), execute(), sync()];
            tx.send(&commit).await
        } else {
            tx.client.query("COMMIT").await
        };
        assert_eq!(tag_of(&end).as_deref(), Some("ROLLBACK"), "{end:?}");
        assert_eq!(ready_status(&end), b'I', "{end:?}");
        assert!(tx.cluster.ran(tx.home, "ROLLBACK"));
        tx.assert_usable().await;
    }
}

/// `SET helios.shard = 'all'` places a transaction's statements, not its BEGIN
/// and its end: the client is in one transaction that covers every shard.
#[tokio::test]
async fn a_shard_setting_leaves_the_transaction_whole() {
    for pooled in [false, cfg!(feature = "pool-modes")] {
        let mut tx = Begun::configured(|config| pool_transactions(config, pooled)).await;
        tx.client.query("ROLLBACK").await;
        let set = tx.client.query("SET helios.shard = 'all'").await;
        assert_eq!(sqlstate_of(&set), None, "{set:?}");
        for (end, stored) in [("ROLLBACK", vec![]), ("COMMIT", vec![0, 1, 2])] {
            let begun = tx.client.query("BEGIN").await;
            assert_eq!(tag_of(&begun).as_deref(), Some("BEGIN"), "{begun:?}");
            assert_eq!(ready_status(&begun), b'T', "{begun:?}");
            let written = tx.write(0).await;
            assert_eq!(sqlstate_of(&written), None, "{written:?}");
            assert_eq!(ready_status(&written), b'T', "{written:?}");
            let ended = tx.client.query(end).await;
            assert_eq!(tag_of(&ended).as_deref(), Some(end), "{ended:?}");
            assert_eq!(ready_status(&ended), b'I');
            assert_eq!(tx.cluster.stored(), stored);
        }
    }
}

/// A `WITH` query that deletes is a write: its shard prepares with the others,
/// and without two-phase commit it cannot share a transaction with them.
#[tokio::test]
async fn a_with_query_that_writes_takes_part_in_the_commit() {
    for mode in [TwoPhaseCommitMode::On, TwoPhaseCommitMode::Off] {
        let mut tx = Begun::configured(|config| {
            config.sharding.two_phase_commit_mode = Some(mode);
        })
        .await;
        let sql = format!(
            "WITH d AS (DELETE FROM accounts WHERE region = 'r{}' RETURNING v) SELECT * FROM d",
            tx.a
        );
        let moved = tx.client.query(&sql).await;
        assert_eq!(sqlstate_of(&moved), None, "{moved:?}");
        let written = tx.write(tx.b).await;
        if mode == TwoPhaseCommitMode::Off {
            assert_eq!(sqlstate_of(&written).as_deref(), Some("0A000"));
            continue;
        }
        let end = tx.client.query("COMMIT").await;
        assert_eq!(tag_of(&end).as_deref(), Some("COMMIT"), "{end:?}");
        for shard in [tx.a, tx.b] {
            assert!(tx.cluster.ran(shard, "PREPARE TRANSACTION"), "{shard}");
        }
        assert_eq!(tx.cluster.stored().len(), 2);
    }
}

/// Without two-phase commit, split `INSERT` runs behind a `BEGIN ... COMMIT/ROLLBACK`
/// barrier: a failure or disconnect during `INSERT` rolls back the other shard and
/// returns `22001` / `08006` with nothing stored, while a lost answer to `COMMIT`
/// returns `08007` naming the shard that stored its part. `COPY` commits each shard
/// on `CopyDone`, returning the shard's SQLSTATE or `08007` naming shard `s0`.
#[tokio::test]
async fn a_split_write_names_the_error_of_its_shard() {
    let cluster = Cluster::start(2).await;
    let mut config = cluster.config(None);
    config.sharding.two_phase_commit_mode = Some(TwoPhaseCommitMode::Off);
    let server = ProxyServer::new(config.clone()).unwrap();
    let insert = b"INSERT INTO accounts (region, v) VALUES ('r0', 1), ('r1', 2)\0";
    let copy = b"COPY accounts (region, v) FROM STDIN\0";
    let rows = [wire(b'd', b"r0\t1\nr1\t2\n"), wire(b'c', b"")].concat();
    for (is_copy, statement, fault, code, stored, names_s0) in [
        (false, "INSERT", Fault::CloseAfter, "08006", vec![], false),
        (
            false,
            "INSERT",
            Fault::Refuse("22001"),
            "22001",
            vec![],
            false,
        ),
        (
            false,
            "COMMIT",
            Fault::CloseAfter,
            "08007",
            vec![0, 1],
            true,
        ),
        (
            true,
            "COPY DONE",
            Fault::CloseAfter,
            "08007",
            vec![0, 1],
            true,
        ),
        (
            true,
            "COPY DONE",
            Fault::Refuse("23P01"),
            "23P01",
            vec![0],
            true,
        ),
    ] {
        let mut client = RawClient::connect(&server, &config).await;
        cluster.fault(1, statement, fault);
        let failed = if !is_copy {
            client.ask(&wire(b'Q', insert), b'Z').await
        } else {
            let ready = client.ask(&wire(b'Q', copy), b'G').await;
            assert_eq!(types(&ready), "G", "{ready:?}");
            client.ask(&rows, b'Z').await
        };
        assert_eq!(sqlstate_of(&failed).as_deref(), Some(code), "{failed:?}");
        let text = String::from_utf8_lossy(&failed[0]).into_owned();
        assert_eq!(
            text.contains("shard s0 has stored its part"),
            names_s0,
            "{text}"
        );
        assert_eq!(cluster.stored(), stored);
        cluster.stored.lock().unwrap().clear();
    }
}

/// Regression test for live PG 18.4 `sharding_battery` Seeds 4/5/6/8/9:
/// when a shard connection is parked with a pending owner-change reset (here
/// from an unnamed extended statement under the v4.0.0 default
/// `reset_on_owner_change = true`), joining that shard for a sharded
/// transaction must flush `DISCARD ALL` BEFORE `BEGIN` instead of letting
/// `relay_extended_batch` pipeline `DISCARD ALL` inside the open transaction.
#[cfg(feature = "pool-modes")]
#[tokio::test]
async fn sharded_tx_flushes_pending_owner_reset_before_begin() {
    let cluster = Cluster::start(2).await;
    let mut config = cluster.config(None);
    config.pool_mode.mode = crate::config::PoolingMode::Transaction;
    assert!(config.pool_mode.reset_on_owner_change);
    let server = ProxyServer::new(config.clone()).unwrap();

    // Client 1 runs an unnamed extended statement on shard 1 and parks it.
    let mut c1 = RawClient::connect(&server, &config).await;
    let ext_s1_read = [
        parse("", "SELECT region FROM accounts WHERE region = 'r1'"),
        bind("", &[]),
        execute(),
        sync(),
    ]
    .concat();
    let r1 = c1.ask(&ext_s1_read, b'Z').await;
    assert!(sqlstate_of(&r1).is_none(), "warmup failed: {r1:?}");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while server.state.backend_pool.as_ref().unwrap().idle_count() == 0 {
        assert!(tokio::time::Instant::now() < deadline, "c1 never parked");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Client 2 starts a sharded transaction via simple BEGIN, then runs an
    // extended write on shard 1 (`join_sharded_tx` -> `ensure_conn` -> `open_conn`).
    let mut c2 = RawClient::connect(&server, &config).await;
    let begin_reply = c2.ask(&wire(b'Q', b"BEGIN\0"), b'Z').await;
    assert!(
        sqlstate_of(&begin_reply).is_none(),
        "BEGIN failed: {begin_reply:?}"
    );
    let ext_s1_write = [parse("", &insert(1)), bind("", &[]), execute(), sync()].concat();
    let write_reply = c2.ask(&ext_s1_write, b'Z').await;
    assert!(
        sqlstate_of(&write_reply).is_none(),
        "extended write inside sharded tx must not hit 25001/57P01: {write_reply:?}"
    );
    let commit_reply = c2.ask(&wire(b'Q', b"COMMIT\0"), b'Z').await;
    assert!(
        sqlstate_of(&commit_reply).is_none(),
        "COMMIT failed: {commit_reply:?}"
    );

    let s1_log: Vec<String> = cluster
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|(sh, _)| *sh == 1)
        .map(|(_, sql)| sql.clone())
        .collect();
    let discard_pos = s1_log
        .iter()
        .position(|s| s.starts_with("DISCARD ALL"))
        .expect("DISCARD ALL must run on shard 1 before BEGIN");
    let begin_pos = s1_log
        .iter()
        .position(|s| s.starts_with("BEGIN"))
        .expect("BEGIN must run on shard 1");
    assert!(
        discard_pos < begin_pos,
        "DISCARD ALL ({discard_pos}) must precede BEGIN ({begin_pos}): {s1_log:?}"
    );
}
