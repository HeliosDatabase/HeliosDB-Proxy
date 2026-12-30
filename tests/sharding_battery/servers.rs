//! The programs of a run: the PostgreSQL servers (one reference and the
//! shards), the proxy in front of the shards, and where a key belongs.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use heliosdb_proxy::config::KeyFamily;
use heliosdb_proxy::sharding::hash::{
    hdb_slot_v1, parse_datum_for_family_with_mode, KeyDatum, ShardHashMode,
};

use crate::common_tmp;
use crate::wire::{Login, Reply, Session};
use crate::Settings;

/// Slots of `hdb_slot_v1`.
const SLOTS: usize = 16_384;
/// The only PostgreSQL version the battery is written for.
const PG_MAJOR: &str = "18";
/// Ports of the private servers and of the proxy: below the range Linux hands
/// out for outgoing connections (from 32768), above that of the other tests.
const FIRST_PORT: u32 = 31_000;
const PORTS: u32 = 1_700;
/// Distance between the first ports of two runs with neighbouring process
/// ids, more than a run usually needs, so that runs side by side do not meet.
const PORTS_PER_RUN: u32 = 50;
/// How long a PostgreSQL server may take to answer its first login, crash
/// recovery included.
const SERVER_START: Duration = Duration::from_secs(60);
/// How long a proxy may take until a statement on every shard works.
const PROXY_START: Duration = Duration::from_secs(20);
/// How long a PostgreSQL server may take to stop before it is killed.
const SERVER_STOP: Duration = Duration::from_secs(10);
/// Pause between two looks at a program that starts or stops.
const LOOK_AGAIN: Duration = Duration::from_millis(20);
/// Lines of a program's output printed when it fails.
const LOG_LINES: usize = 30;
/// User and first database of a private server.
const OWNER: &str = "postgres";

/// Settings of a private server. Durability is off: the battery stops the
/// program, never the machine, and a stopped program loses nothing it wrote.
const PG_SETTINGS: &[&str] = &[
    "listen_addresses=127.0.0.1",
    "unix_socket_directories=",
    "max_prepared_transactions=64",
    "max_connections=100",
    "shared_buffers=32MB",
    "fsync=off",
    "full_page_writes=off",
    "autovacuum=off",
    "jit=off",
    "timezone=UTC",
];

/// `settings` and `ids` are on purpose not in the proxy's configuration.
const SCHEMA: &str = "\
CREATE TABLE items (id int PRIMARY KEY, grp int, amt int, big bigint, price numeric(10,2), \
 ratio float8, name text, note text, flag bool, day date);
CREATE TABLE item_tags (item_id int, tag text, qty int, \
 UNIQUE (item_id, tag) DEFERRABLE INITIALLY DEFERRED);
CREATE TABLE people (k text, n int, note text);
CREATE TABLE kinds (id int PRIMARY KEY, label text);
CREATE TABLE settings (k text PRIMARY KEY, v text);
CREATE TABLE autos (id uuid, v int);
CREATE TABLE accounts (id int PRIMARY KEY, bal bigint NOT NULL);
CREATE TABLE moves (account int, tx bigint, delta bigint);
CREATE SEQUENCE ids";

/// Everything a script or a known case can have written.
const EMPTY: &str = "TRUNCATE items, item_tags, people, kinds, settings, autos; \
                     ALTER SEQUENCE ids RESTART";

/// The tables of `[[sharding.tables]]`.
const PROXY_TABLES: &str = r#"
[[sharding.tables]]
name = "items"
class = "sharded"
colocation_group = "g"
key_columns = [{ name = "id", family = "integer" }]

[[sharding.tables]]
name = "item_tags"
class = "sharded"
colocation_group = "g"
key_columns = [{ name = "item_id", family = "integer" }]

[[sharding.tables]]
name = "people"
class = "sharded"
key_columns = [{ name = "k", family = "text" }]

[[sharding.tables]]
name = "autos"
class = "sharded"
key_columns = [{ name = "id", family = "auto" }]

[[sharding.tables]]
name = "accounts"
class = "sharded"
colocation_group = "bank"
key_columns = [{ name = "id", family = "integer" }]

[[sharding.tables]]
name = "moves"
class = "sharded"
colocation_group = "bank"
key_columns = [{ name = "account", family = "integer" }]

[[sharding.tables]]
name = "kinds"
class = "reference"
"#;

/// Where keys belong: the slots are split evenly between the shards, in
/// order.
#[derive(Clone, Debug)]
pub struct Keys {
    ranges: Vec<(usize, usize)>,
}

impl Keys {
    pub fn new(shards: usize) -> Self {
        let bound = |i: usize| i * SLOTS / shards;
        Self {
            ranges: (0..shards).map(|i| (bound(i), bound(i + 1) - 1)).collect(),
        }
    }

    pub fn shards(&self) -> usize {
        self.ranges.len()
    }

    fn shard_of_datum(&self, key: KeyDatum) -> usize {
        let (_, slot) = hdb_slot_v1(&[key]).expect("a key of the battery can be hashed");
        let slot = usize::from(slot);
        self.ranges
            .iter()
            .position(|&(first, last)| (first..=last).contains(&slot))
            .expect("every slot belongs to a shard")
    }

    pub fn shard_of_int(&self, key: i32) -> usize {
        self.shard_of_datum(KeyDatum::Int8(i64::from(key)))
    }

    /// The shard of a text key exactly as it is; `None` is `NULL`.
    pub fn shard_of_text(&self, key: Option<&str>) -> usize {
        self.shard_of_datum(key.map_or(KeyDatum::Null, |key| KeyDatum::Text {
            value: key.to_string(),
            char_trimmed: false,
        }))
    }

    /// The first integer above `after` that belongs to `shard`.
    pub fn int_after(&self, shard: usize, after: i32) -> i32 {
        (after + 1..)
            .find(|&key| self.shard_of_int(key) == shard)
            .expect("every shard has keys")
    }

    /// A text key of `shard`; another one for every `n`.
    pub fn text_on(&self, shard: usize, n: usize) -> String {
        (0..)
            .map(|i| format!("p{i}"))
            .filter(|key| self.shard_of_text(Some(key)) == shard)
            .nth(n)
            .expect("every shard has keys")
    }

    /// A `uuid` that belongs to different shards as text and in binary form
    /// under `family = "auto"`.
    pub fn uuid_split(&self) -> uuid::Uuid {
        (1u128..)
            .map(uuid::Uuid::from_u128)
            .find(|id| {
                let text = parse_datum_for_family_with_mode(
                    KeyFamily::Auto,
                    &id.to_string(),
                    ShardHashMode::LegacyV1,
                )
                .expect("a uuid is a key of the family auto");
                self.shard_of_datum(text) != self.shard_of_datum(KeyDatum::Uuid(*id.as_bytes()))
            })
            .expect("text and binary form are hashed differently")
    }
}

/// The last lines a program has written.
fn tail(log: &Path) -> String {
    let text = fs::read(log).unwrap_or_default();
    let text = String::from_utf8_lossy(&text);
    let lines: Vec<&str> = text.lines().collect();
    let from = lines.len().saturating_sub(LOG_LINES);
    let last: Vec<String> = lines[from..].iter().map(|l| format!("    {l}")).collect();
    last.join("\n")
}

/// A port nobody listens on. No port is handed out twice in one run.
pub fn free_port() -> Result<u16, String> {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let first = std::process::id() % PORTS * PORTS_PER_RUN;
    for _ in 0..PORTS {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = (FIRST_PORT + (first + n) % PORTS) as u16;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return Ok(port);
        }
    }
    Err(format!(
        "no free port from {FIRST_PORT} to {}",
        FIRST_PORT + PORTS - 1
    ))
}

fn append_to(log: &Path) -> Result<File, String> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)
        .map_err(|e| format!("cannot write {}: {e}", log.display()))
}

/// Try `ready` until it works, the program ends or the time is over.
fn wait_for<T>(
    child: &mut Child,
    limit: Duration,
    mut ready: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    let start = Instant::now();
    loop {
        let why = match ready() {
            Ok(value) => return Ok(value),
            Err(why) => why,
        };
        if let Ok(Some(status)) = child.try_wait() {
            return Err(format!("it ended with {status}"));
        }
        if start.elapsed() > limit {
            return Err(format!("not ready after {} s: {why}", limit.as_secs()));
        }
        std::thread::sleep(LOOK_AGAIN);
    }
}

/// A PostgreSQL server started by the battery.
struct Cluster {
    bin: PathBuf,
    dir: PathBuf,
    log: PathBuf,
    port: u16,
    child: Option<Child>,
}

impl Cluster {
    fn initdb(&self) -> Result<(), String> {
        let log = append_to(&self.log)?;
        let program = self.bin.join("initdb");
        let status = Command::new(&program)
            .arg("-D")
            .arg(&self.dir)
            .args(["-U", OWNER, "--auth=trust", "--locale=C"])
            .args(["--encoding=UTF8", "--no-sync"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .status()
            .map_err(|e| format!("cannot run {}: {e}", program.display()))?;
        if status.success() {
            return Ok(());
        }
        Err(format!(
            "{} ended with {status}:\n{}",
            program.display(),
            tail(&self.log)
        ))
    }

    /// Start the program. [`Self::wait_ready`] has to follow.
    fn launch(&mut self) -> Result<(), String> {
        let log = append_to(&self.log)?;
        let program = self.bin.join("postgres");
        let mut command = Command::new(&program);
        command.arg("-D").arg(&self.dir);
        command.args(["-p", &self.port.to_string()]);
        for setting in PG_SETTINGS {
            command.arg("-c").arg(setting);
        }
        let child = command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .map_err(|e| format!("cannot run {}: {e}", program.display()))?;
        self.child = Some(child);
        Ok(())
    }

    fn wait_ready(&mut self) -> Result<(), String> {
        let login = self.login();
        let child = self.child.as_mut().ok_or("the server was not started")?;
        // Another program may have taken the port since it was free.
        let is_own = || {
            let reply = Session::connect(&login)?.simple("SHOW data_directory")?;
            let answer = reply.texts().into_iter().flatten().next().flatten();
            let theirs = fs::canonicalize(answer.unwrap_or_default());
            match (theirs, fs::canonicalize(&self.dir)) {
                (Ok(theirs), Ok(own)) if theirs == own => Ok(()),
                _ => Err("another server answers on this port".to_string()),
            }
        };
        wait_for(child, SERVER_START, is_own).map_err(|why| {
            format!(
                "the PostgreSQL server on port {} did not start, {why}\n{}",
                self.port,
                tail(&self.log)
            )
        })
    }

    fn login(&self) -> Login {
        Login {
            host: "127.0.0.1".to_string(),
            port: self.port,
            user: OWNER.to_string(),
            database: OWNER.to_string(),
        }
    }

    /// Stop at once, without a checkpoint: the next start has to recover.
    fn crash(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let asked = Command::new("kill")
            .args(["-QUIT", &child.id().to_string()])
            .status()
            .is_ok_and(|status| status.success());
        let start = Instant::now();
        while asked && start.elapsed() < SERVER_STOP {
            if !matches!(child.try_wait(), Ok(None)) {
                return;
            }
            std::thread::sleep(LOOK_AGAIN);
        }
        let _ = child.kill();
        let _ = child.wait();
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.crash();
    }
}

struct Server {
    login: Login,
    /// `None` if the server was running before the battery.
    cluster: Option<Cluster>,
}

/// The number of the reference among the servers. Shard `s` is number
/// `s + 1`.
pub const REFERENCE: usize = 0;

/// The reference and the shards, each with the tables of the battery.
pub struct Servers {
    /// Stopped before `dir` is removed: fields are dropped in this order.
    all: Vec<Server>,
    /// A session past the proxy to each server.
    direct: Vec<Option<Session>>,
    pub keys: Keys,
    dir: tempfile::TempDir,
}

impl Servers {
    pub fn start(settings: &Settings) -> Result<Self, String> {
        let dir = common_tmp::tempdir();
        let all = match (&settings.pg_bin, &settings.pg_urls) {
            (Some(bin), _) => private_servers(bin, dir.path(), settings.shards + 1)?,
            (None, Some(urls)) => given_servers(urls)?,
            (None, None) => return Err("no PostgreSQL servers are configured".to_string()),
        };
        let database = format!("hdb_battery_{:08x}", rand::random::<u32>());
        let mut servers = Self {
            direct: all.iter().map(|_| None).collect(),
            keys: Keys::new(all.len() - 1),
            all: Vec::with_capacity(all.len()),
            dir,
        };
        for mut server in all {
            let number = servers.all.len();
            let made = prepare(&server.login, &database, number != REFERENCE);
            made.map_err(|e| format!("{}: {e}", name_of(number)))?;
            server.login.database.clone_from(&database);
            // From here on the database is dropped at the end.
            servers.all.push(server);
            servers.on(number, SCHEMA)?;
        }
        Ok(servers)
    }

    pub fn count(&self) -> usize {
        self.all.len()
    }

    /// Whether the battery can stop a shard: it stops only its own programs.
    pub fn can_crash(&self) -> bool {
        self.all.iter().all(|server| server.cluster.is_some())
    }

    pub fn shard_addrs(&self) -> Vec<String> {
        self.all[1..]
            .iter()
            .map(|s| format!("{}:{}", s.login.host, s.login.port))
            .collect()
    }

    pub fn reference_session(&self) -> Result<Session, String> {
        Session::connect(&self.all[REFERENCE].login)
    }

    /// Run `sql` directly on one server; it has to succeed.
    pub fn on(&mut self, number: usize, sql: &str) -> Result<Reply, String> {
        let named = |e: String| format!("{}: {e}", name_of(number));
        let mut session = match self.direct[number].take() {
            Some(session) => session,
            None => {
                let mut session = Session::connect(&self.all[number].login).map_err(named)?;
                // Shorter than the wait for an answer, so that a lock left
                // behind is reported as one.
                session.simple("SET lock_timeout = '10s'").map_err(named)?;
                session
            }
        };
        // After an error the session is dropped, and the next call opens one.
        let reply = session.simple(sql).map_err(named)?;
        self.direct[number] = Some(session);
        Ok(reply)
    }

    pub fn everywhere(&mut self, sql: &str) -> Result<(), String> {
        (0..self.count()).try_for_each(|number| self.on(number, sql).map(drop))
    }

    /// Store rows of one shard: on it and on the reference.
    pub fn load(&mut self, shard: usize, sql: &str) -> Result<(), String> {
        self.on(REFERENCE, sql)?;
        self.on(shard + 1, sql).map(drop)
    }

    /// Empty the tables of the scripts and the known cases.
    pub fn empty(&mut self) -> Result<(), String> {
        self.everywhere(EMPTY)
    }

    /// Stop a shard as a crash would.
    pub fn crash_shard(&mut self, shard: usize) {
        self.direct[shard + 1] = None;
        if let Some(cluster) = &mut self.all[shard + 1].cluster {
            cluster.crash();
        }
    }

    /// Start a crashed shard again, with the same port and data.
    pub fn restart_shard(&mut self, shard: usize) -> Result<(), String> {
        let Some(cluster) = &mut self.all[shard + 1].cluster else {
            return Err("only a server started by the battery can be started again".to_string());
        };
        cluster.launch()?;
        cluster.wait_ready()
    }
}

impl Drop for Servers {
    /// A server that was running before keeps nothing of the battery.
    fn drop(&mut self) {
        self.direct.clear();
        for (number, server) in self.all.iter().enumerate() {
            if server.cluster.is_some() {
                continue;
            }
            let database = &server.login.database;
            let login = Login {
                database: OWNER.to_string(),
                ..server.login.clone()
            };
            let dropped = Session::connect(&login).and_then(|mut session| {
                session.simple(&format!("DROP DATABASE {database} WITH (FORCE)"))
            });
            if let Err(e) = dropped {
                eprintln!(
                    "{}: the database {database} is still there: {e}",
                    name_of(number)
                );
            }
        }
    }
}

pub fn name_of(number: usize) -> String {
    match number.checked_sub(1) {
        None => "the reference".to_string(),
        Some(shard) => format!("shard s{shard}"),
    }
}

/// Check the server's version and settings, and create the database.
fn prepare(login: &Login, database: &str, is_shard: bool) -> Result<(), String> {
    let mut session = Session::connect(login)?;
    let mut show = |name: &str| -> Result<String, String> {
        let reply = session.simple(&format!("SHOW {name}"))?;
        let value = reply.texts().into_iter().flatten().next().flatten();
        value.ok_or_else(|| format!("SHOW {name} returned nothing"))
    };
    let version = show("server_version_num")?;
    // 180004 is version 18.4.
    if version.len() != 6 || !version.starts_with(PG_MAJOR) {
        return Err(format!(
            "the battery needs PostgreSQL {PG_MAJOR}, this is version {version}"
        ));
    }
    if is_shard && show("max_prepared_transactions")? == "0" {
        return Err("a shard needs max_prepared_transactions above 0".to_string());
    }
    session
        .simple(&format!(
            "CREATE DATABASE {database} TEMPLATE template0 ENCODING 'UTF8' \
             LOCALE_PROVIDER libc LOCALE 'C'"
        ))
        .map(drop)
}

fn private_servers(bin: &Path, dir: &Path, count: usize) -> Result<Vec<Server>, String> {
    let mut clusters = Vec::with_capacity(count);
    for number in 0..count {
        clusters.push(Cluster {
            bin: bin.to_path_buf(),
            dir: dir.join(format!("pg-{number}")),
            log: dir.join(format!("pg-{number}.log")),
            port: free_port()?,
            child: None,
        });
    }
    std::thread::scope(|scope| {
        let running: Vec<_> = clusters
            .iter()
            .map(|cluster| scope.spawn(move || cluster.initdb()))
            .collect();
        running.into_iter().try_for_each(|one| {
            one.join()
                .unwrap_or_else(|_| Err("the thread of an initdb panicked".to_string()))
        })
    })?;
    for cluster in &mut clusters {
        cluster.launch()?;
    }
    for cluster in &mut clusters {
        cluster.wait_ready()?;
    }
    Ok(clusters
        .into_iter()
        .map(|cluster| Server {
            login: cluster.login(),
            cluster: Some(cluster),
        })
        .collect())
}

/// The servers of `HELIOS_SHARD_PG_URLS`, the reference first.
fn given_servers(urls: &str) -> Result<Vec<Server>, String> {
    let logins = urls
        .split(',')
        .map(|url| parse_url(url.trim()))
        .collect::<Result<Vec<_>, _>>()?;
    if logins.len() < 3 {
        return Err("HELIOS_SHARD_PG_URLS needs the reference and at least two shards".to_string());
    }
    for (i, login) in logins.iter().enumerate() {
        if login.user != logins[0].user {
            return Err(
                "HELIOS_SHARD_PG_URLS: the proxy logs in to every shard as the user of its \
                 client, so all URLs need the same user"
                    .to_string(),
            );
        }
        let same = |other: &Login| (&other.host, other.port) == (&login.host, login.port);
        if logins[..i].iter().any(same) {
            return Err(format!(
                "HELIOS_SHARD_PG_URLS: {}:{} is there twice",
                login.host, login.port
            ));
        }
    }
    Ok(logins
        .into_iter()
        .map(|login| Server {
            login,
            cluster: None,
        })
        .collect())
}

fn parse_url(url: &str) -> Result<Login, String> {
    let rest = url
        .strip_prefix("postgres://")
        .or_else(|| url.strip_prefix("postgresql://"));
    let parts = rest.and_then(|rest| {
        let (user, at) = rest.trim_end_matches('/').split_once('@')?;
        let (host, port) = at.rsplit_once(':')?;
        Some((user, host, port.parse::<u16>().ok()?))
    });
    // The URL itself is not printed: it can hold a password.
    let Some((user, host, port)) = parts else {
        return Err(
            "HELIOS_SHARD_PG_URLS: each URL has the form postgres://user@host:port".to_string(),
        );
    };
    if user.contains(':') {
        return Err(
            "HELIOS_SHARD_PG_URLS: a URL has a password. The proxy hands the login of its client \
             on, and that works for one server only: let the servers trust the user"
                .to_string(),
        );
    }
    Ok(Login {
        host: host.to_string(),
        port,
        user: user.to_string(),
        database: OWNER.to_string(),
    })
}

/// How a proxy is configured.
pub struct DaemonOptions {
    /// Where the proxy finds the shards.
    pub shard_addrs: Vec<String>,
    pub two_phase: bool,
    pub pool_mode: &'static str,
}

/// A running `heliosdb-proxy`.
pub struct Daemon {
    child: Option<Child>,
    config: PathBuf,
    log: PathBuf,
    login: Login,
    /// A failure that can come from its end is already reported.
    loss_reported: bool,
}

impl Daemon {
    pub fn start(servers: &Servers, options: &DaemonOptions) -> Result<Self, String> {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = servers.dir.path();
        let journal = dir.join(format!("2pc-{n}"));
        let config = dir.join(format!("proxy-{n}.toml"));
        let login = Login {
            host: "127.0.0.1".to_string(),
            port: free_port()?,
            ..servers.all[REFERENCE].login.clone()
        };
        let text = config_text(&login, &servers.keys, options, &journal);
        let write = || -> io::Result<()> {
            fs::create_dir_all(&journal)?;
            fs::write(&config, text)
        };
        write().map_err(|e| format!("cannot write {}: {e}", config.display()))?;
        let mut daemon = Self {
            child: None,
            config,
            log: dir.join(format!("proxy-{n}.log")),
            login,
            loss_reported: false,
        };
        daemon.launch()?;
        Ok(daemon)
    }

    /// Start the program, again after [`Self::kill`], and wait until a
    /// statement on every shard works.
    pub fn launch(&mut self) -> Result<(), String> {
        let log = append_to(&self.log)?;
        let errors = log
            .try_clone()
            .map_err(|e| format!("cannot write {}: {e}", self.log.display()))?;
        let child = Command::new(env!("CARGO_BIN_EXE_heliosdb-proxy"))
            .arg("--config")
            .arg(&self.config)
            .args(["--log-level", "warn"])
            .env_remove("RUST_LOG")
            .stdin(Stdio::null())
            .stdout(log)
            .stderr(errors)
            .spawn()
            .map_err(|e| format!("cannot run heliosdb-proxy: {e}"))?;
        let child = self.child.insert(child);
        let login = &self.login;
        wait_for(child, PROXY_START, || {
            Session::connect(login)?.simple("SELECT count(*) FROM items")
        })
        .map(drop)
        .map_err(|why| format!("the proxy did not start, {why}\n{}", tail(&self.log)))
    }

    /// Stop it at once, as a crash would.
    pub fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// Start the program again if it has ended by itself. That is an error,
    /// unless a script has already failed with it.
    pub fn keep_running(&mut self) -> Result<(), String> {
        let reported = std::mem::take(&mut self.loss_reported);
        if matches!(self.child.as_mut().map(Child::try_wait), Some(Ok(None))) {
            return Ok(());
        }
        let last = self.log_tail();
        self.launch()?;
        if reported {
            return Ok(());
        }
        Err(format!(
            "the proxy ended by itself after the script before this one:\n{last}"
        ))
    }

    /// Note that a lost connection to it is reported as a failure.
    pub fn report_loss(&mut self) {
        self.loss_reported = true;
    }

    pub fn session(&self) -> Result<Session, String> {
        Session::connect(&self.login)
    }

    /// The last lines of its output, for a failure that has to do with it.
    pub fn log_tail(&self) -> String {
        tail(&self.log)
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.kill();
    }
}

fn config_text(login: &Login, keys: &Keys, options: &DaemonOptions, journal: &Path) -> String {
    let DaemonOptions {
        shard_addrs,
        two_phase,
        pool_mode,
    } = options;
    let mode = if *two_phase { "on" } else { "off" };
    let runtime_section = match std::env::var("HELIOS_SHARD_RUNTIME_MODE").ok().as_deref() {
        Some(m) if !m.trim().is_empty() => format!("[runtime]\nmode = \"{}\"\n\n", m.trim()),
        _ => String::new(),
    };
    let mut text = format!(
        r#"listen_address = "127.0.0.1:{port}"
admin_address = "127.0.0.1:0"
tr_mode = "none"
strict_config = true

{runtime_section}[pool_mode]
mode = "{pool_mode}"
max_pool_size = 16

[health]
check_interval_secs = 1
user = {user:?}
database = {database:?}

[sharding]
enabled = true
default_function = "hdb_slot_v1"
keyless_write = "refuse"
two_phase_commit = {two_phase}
two_phase_commit_mode = "{mode}"
two_phase_journal_dir = {journal:?}
"#,
        port = login.port,
        user = login.user,
        database = login.database,
        journal = journal.display().to_string(),
    );
    for (shard, (addr, (first, last))) in shard_addrs.iter().zip(&keys.ranges).enumerate() {
        let (host, port) = addr.rsplit_once(':').expect("an address has a port");
        text.push_str(&format!(
            r#"
[[nodes]]
host = {host:?}
port = {port}
role = "primary"

[[sharding.shards]]
id = "s{shard}"
primary = {addr:?}
slot_ranges = [[{first}, {last}]]
"#
        ));
    }
    text + PROXY_TABLES
}
