//! Sharding with real servers: the proxy binary in front of several
//! PostgreSQL 18 servers, compared with one PostgreSQL 18 server that holds
//! all rows.
//!
//! ```bash
//! HELIOS_SHARD_PG_BIN=/usr/lib/postgresql/18/bin cargo test --test sharding_battery
//! ```
//!
//! # Cases
//!
//! - `offline::*` test the battery itself. They need no server.
//! - `differential` runs generated scripts through the proxy and directly on
//!   the reference. Rows, their order where `ORDER BY` fixes it, types,
//!   command tags, SQLSTATE classes and the transaction status have to agree,
//!   or the proxy has to refuse the statement as `docs/sharding.md` says.
//!   After each script every row has to be on the shard of its key, once.
//!   The case also fails if every statement of a shape that is meant to work
//!   was refused, or failed on both sides.
//! - `known::*` are defects of the current version, each with a small script
//!   that shows it. A defect that no longer shows fails its case: mark it as
//!   repaired in `known.rs`, and the generator covers it from then on.
//! - `crash` stops the proxy or a shard, or cuts the connections between
//!   them, at every step of a two-phase commit. After the recovery no money
//!   may be missing and no prepared transaction may be left.
//!
//! # Servers
//!
//! Without servers the last three are ignored, with a message, and never pass
//! silently. With `HELIOS_SHARD_PG_BIN` the battery starts servers of its own
//! on free ports from 31000 to 32699 and stops them at the end. With
//! `HELIOS_SHARD_PG_URLS` it uses running ones: it creates one database on
//! each and drops it at the end. It never stops these, so `crash` cuts the
//! connections instead of stopping a shard. The user has to be a superuser
//! that logs in without a password.
//!
//! # Settings
//!
//! An empty variable counts as not set. A value that cannot be read is an
//! error.
//!
//! | Variable | Default | Meaning |
//! |---|---|---|
//! | `HELIOS_SHARD_PG_BIN` | | directory with `initdb` and `postgres` of PostgreSQL 18 |
//! | `HELIOS_SHARD_PG_URLS` | | `postgres://user@host:port,...`: the reference, then two or more shards with `max_prepared_transactions` above 0 |
//! | `HELIOS_SHARD_REQUIRED` | `0` | `1`: missing servers are a failure |
//! | `HELIOS_SHARD_COUNT` | `3` | shards to start, 2 or more; only with `HELIOS_SHARD_PG_BIN` |
//! | `HELIOS_SHARD_SEED` | `1` | seed of the first script and of the first crash; the next ones count up |
//! | `HELIOS_SHARD_STATEMENTS` | `2000` | statements to compare; a full run takes `1000000`. A script is always finished, so `1` is one script |
//! | `HELIOS_SHARD_CRASHES` | `30` | crashes, `30` being every step with every victim once; a full run takes `10000` |
//! | `HELIOS_SHARD_MAX_REFUSED_PERCENT` | `10` | share of refused statements above which `differential` fails |
//! | `HELIOS_SHARD_MAX_FAILURES` | `5` | failing scripts, and failing crashes, after which that case stops |
//! | `HELIOS_SHARD_POOL_MODE` | `transaction` | `[pool_mode] mode` for `differential` and `crash`, also `session`; `known::*` always run with `transaction` |
//! | `HELIOS_SHARD_OPEN_SHAPES` | `0` | `1`: also generate statements that a known defect gets wrong |
//!
//! A failure prints its seed, the statements that are needed for it and the
//! command that runs it again. The arguments are those of any Rust test:
//! names to select, `--exact`, `--skip`, `--list`, `--ignored` and
//! `--include-ignored`. The last two fail without servers.
//!
//! This is a program of its own (`harness = false`): the cases share the
//! servers and run one after the other, whether they are ignored is known at
//! run time only, and the servers have to be stopped at the end.

#![forbid(unsafe_code)]

#[path = "../common_tmp.rs"]
mod common_tmp;
mod compare;
mod crash;
mod generate;
mod known;
mod servers;
mod wire;

use std::collections::btree_map::{BTreeMap, Entry};
use std::io::Write as _;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use compare::Pair;
use servers::{Daemon, DaemonOptions, Servers};

/// Exit code of a Rust test program with failures.
const FAILED: u8 = 101;
const NO_SERVERS: &str = "set HELIOS_SHARD_PG_BIN or HELIOS_SHARD_PG_URLS";
/// `[pool_mode] mode` unless `HELIOS_SHARD_POOL_MODE` says otherwise.
pub const TRANSACTION: &str = "transaction";
/// Shards unless `HELIOS_SHARD_COUNT` says otherwise.
pub const DEFAULT_SHARDS: usize = 3;

/// What the environment variables say.
#[derive(Clone)]
pub struct Settings {
    pub pg_bin: Option<PathBuf>,
    pub pg_urls: Option<String>,
    required: bool,
    pub shards: usize,
    pub seed: u64,
    pub statements: u64,
    pub crashes: u64,
    pub max_refused_percent: u64,
    pub max_failures: usize,
    pub pool_mode: &'static str,
    pub open_shapes: bool,
}

impl Settings {
    fn read() -> Result<Self, String> {
        let settings = Self {
            pg_bin: variable("HELIOS_SHARD_PG_BIN")?.map(PathBuf::from),
            pg_urls: variable("HELIOS_SHARD_PG_URLS")?,
            required: switch("HELIOS_SHARD_REQUIRED")?,
            shards: number("HELIOS_SHARD_COUNT", DEFAULT_SHARDS as u64, 2)? as usize,
            seed: number("HELIOS_SHARD_SEED", 1, 0)?,
            statements: number("HELIOS_SHARD_STATEMENTS", 2_000, 1)?,
            crashes: number("HELIOS_SHARD_CRASHES", crash::KINDS, 1)?,
            max_refused_percent: number("HELIOS_SHARD_MAX_REFUSED_PERCENT", 10, 0)?,
            max_failures: number("HELIOS_SHARD_MAX_FAILURES", 5, 1)? as usize,
            pool_mode: match variable("HELIOS_SHARD_POOL_MODE")?.as_deref() {
                None | Some(TRANSACTION) => TRANSACTION,
                Some("session") => "session",
                Some(_) => {
                    return Err("HELIOS_SHARD_POOL_MODE is transaction or session".to_string())
                }
            },
            open_shapes: switch("HELIOS_SHARD_OPEN_SHAPES")?,
        };
        if settings.pg_bin.is_some() && settings.pg_urls.is_some() {
            return Err(
                "HELIOS_SHARD_PG_BIN and HELIOS_SHARD_PG_URLS are both set; set one of them"
                    .to_string(),
            );
        }
        Ok(settings)
    }

    fn has_servers(&self) -> bool {
        self.pg_bin.is_some() || self.pg_urls.is_some()
    }

    /// The command that runs one script or one crash again. `count` limits
    /// the run to it.
    pub fn again(&self, seed: u64, count: &str, case: &str) -> String {
        let mut command = format!("HELIOS_SHARD_SEED={seed} {count} ");
        if self.shards != DEFAULT_SHARDS {
            command += &format!("HELIOS_SHARD_COUNT={} ", self.shards);
        }
        if self.pool_mode != TRANSACTION {
            command += &format!("HELIOS_SHARD_POOL_MODE={} ", self.pool_mode);
        }
        if self.open_shapes {
            command += "HELIOS_SHARD_OPEN_SHAPES=1 ";
        }
        command + "cargo test --test sharding_battery -- " + case
    }
}

fn variable(name: &str) -> Result<Option<String>, String> {
    match std::env::var(name) {
        Ok(value) if value.is_empty() => Ok(None),
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(e) => Err(format!("{name}: {e}")),
    }
}

fn number(name: &str, default: u64, least: u64) -> Result<u64, String> {
    let Some(value) = variable(name)? else {
        return Ok(default);
    };
    match value.parse() {
        Ok(number) if number >= least => Ok(number),
        _ => Err(format!("{name} is a number from {least}, not {value:?}")),
    }
}

fn switch(name: &str) -> Result<bool, String> {
    match variable(name)?.as_deref() {
        None | Some("0") => Ok(false),
        Some("1") => Ok(true),
        Some(value) => Err(format!("{name} is 0 or 1, not {value:?}")),
    }
}

/// How a case ended that has not failed.
pub enum Outcome {
    Passed,
    /// With the reason.
    Ignored(String),
}

/// A case that needs no server.
pub type Offline = (&'static str, fn() -> Result<Outcome, String>);

type Run = Box<dyn Fn(&mut Env) -> Result<Outcome, String>>;

struct Case {
    name: String,
    needs_servers: bool,
    run: Run,
}

fn cases() -> Vec<Case> {
    let offline = [
        compare::OFFLINE,
        generate::OFFLINE,
        known::OFFLINE,
        crash::OFFLINE,
    ];
    let mut cases: Vec<Case> = offline
        .into_iter()
        .flatten()
        .map(|&(name, check)| Case {
            name: format!("offline::{name}"),
            needs_servers: false,
            run: Box::new(move |_| check()),
        })
        .collect();
    cases.push(Case {
        name: "differential".to_string(),
        needs_servers: true,
        run: Box::new(compare::differential),
    });
    cases.extend(known::KNOWN.iter().map(|known| Case {
        name: format!("known::{}", known.name),
        needs_servers: true,
        run: Box::new(move |env| known::check(known, env)),
    }));
    // The last one: it stops servers that the others use.
    cases.push(Case {
        name: "crash".to_string(),
        needs_servers: true,
        run: Box::new(crash::crash),
    });
    cases
}

/// What the cases share. Everything is started when the first case needs it.
pub struct Env {
    pub settings: Settings,
    /// Printed after the cases.
    pub report: Vec<String>,
    /// By two-phase commit and pool mode. Stopped before the servers.
    daemons: BTreeMap<(bool, &'static str), Daemon>,
    servers: Option<Servers>,
    /// Why the servers cannot be started; every case fails with it.
    unusable: Option<String>,
}

impl Env {
    fn new(settings: Settings) -> Self {
        Self {
            settings,
            report: Vec::new(),
            daemons: BTreeMap::new(),
            servers: None,
            unusable: None,
        }
    }

    pub fn servers(&mut self) -> Result<&mut Servers, String> {
        if let Some(why) = &self.unusable {
            return Err(why.clone());
        }
        if self.servers.is_none() {
            match Servers::start(&self.settings) {
                Ok(servers) => self.servers = Some(servers),
                Err(why) => {
                    self.unusable = Some(why.clone());
                    return Err(why);
                }
            }
        }
        self.servers.as_mut().ok_or_else(|| NO_SERVERS.to_string())
    }

    /// The reference next to a proxy with these settings.
    pub fn pair(&mut self, two_phase: bool, pool_mode: &'static str) -> Result<Pair<'_>, String> {
        self.servers()?;
        let Some(servers) = self.servers.as_mut() else {
            return Err(NO_SERVERS.to_string());
        };
        let daemon = match self.daemons.entry((two_phase, pool_mode)) {
            Entry::Occupied(running) => running.into_mut(),
            Entry::Vacant(missing) => {
                let options = DaemonOptions {
                    shard_addrs: servers.shard_addrs(),
                    two_phase,
                    pool_mode,
                };
                missing.insert(Daemon::start(servers, &options)?)
            }
        };
        Ok(Pair::new(servers, daemon))
    }

    /// Stop the proxies of the other cases.
    pub fn stop_daemons(&mut self) {
        self.daemons.clear();
    }
}

/// The arguments of a Rust test program.
#[derive(Default)]
struct Options {
    filters: Vec<String>,
    skip: Vec<String>,
    exact: bool,
    list: bool,
    terse: bool,
    /// Only cases that are ignored otherwise.
    ignored: bool,
    include_ignored: bool,
}

impl Options {
    fn parse(arguments: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut options = Self::default();
        // `--name=value` counts as `--name value`.
        let mut arguments = arguments.flat_map(|argument| match argument.split_once('=') {
            Some((name, value)) if name.starts_with("--") => {
                vec![name.to_string(), value.to_string()]
            }
            _ => vec![argument],
        });
        while let Some(argument) = arguments.next() {
            let mut value = || {
                let value = arguments.next();
                value.ok_or_else(|| format!("{argument} needs a value"))
            };
            match argument.as_str() {
                "--exact" => options.exact = true,
                "--list" => options.list = true,
                "--ignored" => options.ignored = true,
                "--include-ignored" => options.include_ignored = true,
                "--skip" => options.skip.push(value()?),
                "--format" => options.terse = value()? == "terse",
                "--quiet" | "-q" => options.terse = true,
                // The cases always run one after the other and print all.
                "--nocapture" | "--no-capture" | "--show-output" | "--test" => {}
                "--test-threads" | "--color" => drop(value()?),
                name if name.starts_with('-') => {
                    return Err(format!("unknown argument {name}"));
                }
                _ => options.filters.push(argument),
            }
        }
        Ok(options)
    }

    fn selects(&self, name: &str) -> bool {
        let named = |by: &String| {
            if self.exact {
                name == by
            } else {
                name.contains(by.as_str())
            }
        };
        (self.filters.is_empty() || self.filters.iter().any(named)) && !self.skip.iter().any(named)
    }

    /// Whether missing servers are a failure.
    fn insists(&self, settings: &Settings) -> bool {
        settings.required || self.ignored || self.include_ignored
    }
}

fn main() -> ExitCode {
    let read = Options::parse(std::env::args().skip(1))
        .and_then(|options| Ok((options, Settings::read()?)));
    let (options, settings) = match read {
        Ok(read) => read,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(FAILED);
        }
    };
    let ignored = |case: &Case| case.needs_servers && !settings.has_servers();
    let mut chosen = cases();
    chosen.retain(|case| options.selects(&case.name));
    if options.ignored {
        chosen.retain(|case| case.needs_servers && (!options.list || ignored(case)));
    }
    if options.list {
        for case in &chosen {
            println!("{}: test", case.name);
        }
        if !options.terse {
            println!("\n{} tests, 0 benchmarks", chosen.len());
        }
        return ExitCode::SUCCESS;
    }

    println!("\nrunning {} tests", chosen.len());
    let start = Instant::now();
    let (mut passed, mut skipped) = (0, 0);
    let mut failures = Vec::new();
    let mut env = Env::new(settings.clone());
    for case in &chosen {
        // The name comes first: a case can take a while.
        print!("test {} ... ", case.name);
        let _ = std::io::stdout().flush();
        let ended = if ignored(case) {
            if options.insists(&settings) {
                Err(format!("no servers: {NO_SERVERS}"))
            } else {
                Ok(Outcome::Ignored(NO_SERVERS.to_string()))
            }
        } else {
            catch_unwind(AssertUnwindSafe(|| (case.run)(&mut env)))
                .unwrap_or_else(|_| Err("the case panicked, see above".to_string()))
        };
        match ended {
            Ok(Outcome::Passed) => {
                passed += 1;
                println!("ok");
            }
            Ok(Outcome::Ignored(why)) => {
                skipped += 1;
                println!("ignored, {why}");
            }
            Err(why) => {
                println!("FAILED");
                failures.push((&case.name, why));
            }
        }
    }
    let report = std::mem::take(&mut env.report);
    // Stops every program that was started.
    drop(env);

    if !failures.is_empty() {
        println!("\nfailures:");
        for (name, why) in &failures {
            println!("\n---- {name} ----\n{why}");
        }
        println!("\nfailures:");
        for (name, _) in &failures {
            println!("    {name}");
        }
    }
    if !report.is_empty() {
        println!("\n{}", report.join("\n"));
    }
    println!(
        "\ntest result: {}. {passed} passed; {} failed; {skipped} ignored; 0 measured; \
         {} filtered out; finished in {:.2}s\n",
        if failures.is_empty() { "ok" } else { "FAILED" },
        failures.len(),
        cases().len() - chosen.len(),
        start.elapsed().as_secs_f64()
    );
    if failures.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(FAILED)
    }
}
