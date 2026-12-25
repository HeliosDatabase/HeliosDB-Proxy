//! Crashes in the middle of a two-phase commit.
//!
//! The proxy reaches each shard through a breaker, which reads the messages
//! of every connection. At a chosen message it holds all connections. Then
//! the proxy or a shard is killed, or the connections to a shard are cut, the
//! held messages are delivered or dropped, and what was stopped starts again.
//!
//! A crash moves an amount between two accounts on two shards. After it both
//! parts are stored or none, as the client was told, and no prepared
//! transaction is left.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::servers::{free_port, name_of, Daemon, DaemonOptions, Servers};
use crate::wire::{query_text, Frames, Session, Stmt};
use crate::{Env, Offline, Outcome};

/// How long a transfer may take to reach the chosen message.
const HIT_WAIT: Duration = Duration::from_secs(10);
/// How long the connections of something that was stopped may take to end.
const CLOSE_WAIT: Duration = Duration::from_secs(10);
/// How long the recovery may take. The proxy looks every second
/// (`[health] check_interval_secs`), but it first has to see the shard work.
const RECOVERY_WAIT: Duration = Duration::from_secs(30);
/// Pause between two looks at the shards.
const LOOK_AGAIN: Duration = Duration::from_millis(50);
/// Longest time from the last `PREPARE TRANSACTION` to the crash at the step
/// that holds nothing, in microseconds. The proxy writes its decision and
/// starts to commit in this time.
const AFTER_PREPARE_US: u64 = 3_000;
/// Longest time the connections to a shard stay cut, in milliseconds.
const LINK_DOWN_MS: u64 = 300;
/// Accounts on each shard, and what is in them at the start.
const ACCOUNTS: usize = 4;
const START_BALANCE: i64 = 1_000;

/// A kind of statement the proxy sends to a shard.
#[derive(Clone, Copy, Debug, PartialEq)]
enum What {
    Write,
    Prepare,
    CommitPrepared,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Side {
    /// Before the shard gets the statement.
    Request,
    /// After the shard has run it, before the proxy gets the answer.
    Reply,
}

/// The message at which something is stopped.
#[derive(Clone, Copy, Debug)]
struct Trigger {
    what: What,
    /// Counted over all shards, from 1.
    nth: u32,
    side: Side,
    /// `false`: no connection is held, so that the proxy goes on.
    hold: bool,
}

struct Point {
    name: &'static str,
    trigger: Trigger,
}

const fn point(name: &'static str, what: What, nth: u32, side: Side) -> Point {
    Point {
        name,
        trigger: Trigger {
            what,
            nth,
            side,
            hold: true,
        },
    }
}

const POINT_COUNT: usize = 10;

static POINTS: [Point; POINT_COUNT] = [
    point("before the 2nd write", What::Write, 2, Side::Request),
    point("before the 1st PREPARE", What::Prepare, 1, Side::Request),
    point("after the 1st PREPARE", What::Prepare, 1, Side::Reply),
    point("before the 2nd PREPARE", What::Prepare, 2, Side::Request),
    point("after the 2nd PREPARE", What::Prepare, 2, Side::Reply),
    Point {
        name: "shortly after the 2nd PREPARE",
        trigger: Trigger {
            what: What::Prepare,
            nth: 2,
            side: Side::Reply,
            hold: false,
        },
    },
    point(
        "before the 1st COMMIT PREPARED",
        What::CommitPrepared,
        1,
        Side::Request,
    ),
    point(
        "after the 1st COMMIT PREPARED",
        What::CommitPrepared,
        1,
        Side::Reply,
    ),
    point(
        "before the 2nd COMMIT PREPARED",
        What::CommitPrepared,
        2,
        Side::Request,
    ),
    point(
        "after the 2nd COMMIT PREPARED",
        What::CommitPrepared,
        2,
        Side::Reply,
    ),
];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Victim {
    Proxy,
    Shard,
    /// The connections between the proxy and one shard.
    Link,
}

const VICTIMS: [Victim; 3] = [Victim::Proxy, Victim::Shard, Victim::Link];

/// Every step with every victim. A run of this many crashes has each once.
pub const KINDS: u64 = (POINT_COUNT * VICTIMS.len()) as u64;

/// What becomes of the messages the breaker holds for connections that are
/// cut.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Held {
    /// The shard still gets the requests, late, and nobody hears its answer.
    Delivered,
    Dropped,
}

/// Counts the statements a trigger waits for.
#[derive(Default)]
struct Counter {
    seen: u32,
    /// The names of the transactions prepared since the trigger was set.
    /// The recovery can still end older ones; these do not count.
    prepared: BTreeSet<String>,
}

#[derive(Debug, PartialEq)]
enum Seen {
    /// Another statement, or one before the wanted one.
    Other,
    Wanted,
    /// Of the wanted kind, after the wanted one.
    Later,
}

impl Counter {
    fn count(&mut self, trigger: Trigger, text: &str) -> Seen {
        let prepares = transaction_name("PREPARE TRANSACTION", text);
        if let Some(name) = prepares {
            self.prepared.insert(name.to_string());
        }
        let counts = match trigger.what {
            What::Write => ["UPDATE accounts", "INSERT INTO moves", "COPY moves"]
                .iter()
                .any(|write| text.contains(write)),
            What::Prepare => prepares.is_some(),
            What::CommitPrepared => transaction_name("COMMIT PREPARED", text)
                .is_some_and(|name| self.prepared.contains(name)),
        };
        if !counts {
            return Seen::Other;
        }
        if self.seen == trigger.nth {
            return Seen::Later;
        }
        self.seen += 1;
        if self.seen == trigger.nth {
            Seen::Wanted
        } else {
            Seen::Other
        }
    }
}

/// The name in `PREPARE TRANSACTION 'name'` or `COMMIT PREPARED 'name'`.
fn transaction_name<'a>(statement: &str, text: &'a str) -> Option<&'a str> {
    let (_, rest) = text.split_once(statement)?;
    rest.trim_start().strip_prefix('\'')?.split('\'').next()
}

/// One connection of the proxy to a shard.
struct Link {
    shard: usize,
    proxy: TcpStream,
    server: TcpStream,
    /// Directions still open.
    open: u8,
    /// Messages that are held for it are dropped.
    dropped: bool,
}

#[derive(Default)]
struct State {
    trigger: Option<Trigger>,
    counter: Counter,
    /// The link whose next answer is the wanted one.
    awaited: Option<u64>,
    /// The shard of the wanted message, once it has come.
    hit: Option<usize>,
    holding: bool,
    links: BTreeMap<u64, Link>,
    last_link: u64,
    /// Shards the proxy cannot connect to.
    cut_off: BTreeSet<usize>,
    closing: bool,
}

impl State {
    fn strike(&mut self, trigger: Trigger, link: u64) {
        self.hit = self.links.get(&link).map(|link| link.shard);
        self.holding = trigger.hold;
    }

    fn delivers(&self, link: u64) -> bool {
        self.links.get(&link).is_some_and(|link| !link.dropped)
    }
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Condvar,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait_while<'a>(
        &self,
        state: MutexGuard<'a, State>,
        waits: impl FnMut(&mut State) -> bool,
    ) -> MutexGuard<'a, State> {
        self.changed
            .wait_while(state, waits)
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Hold a message for a shard as long as needed; whether it is delivered.
    fn passes_request(&self, link: u64, message: &[u8]) -> bool {
        let mut state = self.lock();
        if let (Some(trigger), Some(text)) = (state.trigger, query_text(message)) {
            match state.counter.count(trigger, text) {
                Seen::Other => {}
                Seen::Wanted if trigger.side == Side::Reply => state.awaited = Some(link),
                Seen::Wanted => {
                    state.strike(trigger, link);
                    self.changed.notify_all();
                }
                // `COMMIT PREPARED` goes to all shards at once: the next one
                // waits until the wanted one is through.
                Seen::Later => state = self.wait_while(state, |s| s.trigger.is_some()),
            }
        }
        self.wait_while(state, |s| s.holding).delivers(link)
    }

    /// The same for a message to the proxy.
    fn passes_answer(&self, link: u64) -> bool {
        let mut state = self.lock();
        if state.awaited == Some(link) {
            state.awaited = None;
            if let Some(trigger) = state.trigger {
                state.strike(trigger, link);
                self.changed.notify_all();
            }
        }
        self.wait_while(state, |s| s.holding).delivers(link)
    }

    fn carry_requests(&self, link: u64, proxy: TcpStream, mut server: TcpStream) {
        const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];
        let Ok(mut reply) = proxy.try_clone() else {
            let _ = server.shutdown(Shutdown::Write);
            self.ended(link);
            return;
        };
        let mut messages = Frames::new(proxy);
        let mut open = loop {
            match messages.startup() {
                Ok(Some(first)) if first == SSL_REQUEST => {
                    // Health probes use TlsMode::Prefer by default; reply 'N'
                    // here because carry_answers parses only framed PG packets.
                    if reply.write_all(b"N").is_err() {
                        break false;
                    }
                }
                Ok(Some(first)) => break server.write_all(&first).is_ok(),
                _ => break false,
            }
        };
        while open {
            open = match messages.message() {
                Ok(Some(message)) => {
                    self.passes_request(link, &message) && server.write_all(&message).is_ok()
                }
                _ => false,
            };
        }
        // The server runs what it has got and then closes the connection.
        let _ = server.shutdown(Shutdown::Write);
        self.ended(link);
    }

    fn carry_answers(&self, link: u64, server: TcpStream, mut proxy: TcpStream) {
        let mut messages = Frames::new(server);
        let mut heard = true;
        // Read to the end even if nobody listens: only then has the server
        // finished what it was sent.
        while let Ok(Some(message)) = messages.message() {
            heard = heard && self.passes_answer(link) && proxy.write_all(&message).is_ok();
        }
        let _ = proxy.shutdown(Shutdown::Both);
        self.ended(link);
    }

    fn ended(&self, link: u64) {
        let mut state = self.lock();
        if let Some(one) = state.links.get_mut(&link) {
            one.open -= 1;
            if one.open == 0 {
                state.links.remove(&link);
            }
        }
        self.changed.notify_all();
    }
}

/// Connect one connection of the proxy with its shard. Without success it is
/// closed, as it would be without a server.
fn connect(shared: &Arc<Shared>, proxy: TcpStream, shard: usize, server: &str) -> io::Result<()> {
    if shared.lock().cut_off.contains(&shard) {
        return Ok(());
    }
    let server = TcpStream::connect(server)?;
    proxy.set_nodelay(true)?;
    server.set_nodelay(true)?;
    let (to_proxy, to_server) = (proxy.try_clone()?, server.try_clone()?);
    let link = Link {
        shard,
        proxy: proxy.try_clone()?,
        server: server.try_clone()?,
        open: 2,
        dropped: false,
    };
    let number = {
        let mut state = shared.lock();
        if state.closing || state.cut_off.contains(&shard) {
            return Ok(());
        }
        state.last_link += 1;
        let number = state.last_link;
        state.links.insert(number, link);
        number
    };
    let requests = Arc::clone(shared);
    std::thread::spawn(move || requests.carry_requests(number, proxy, to_server));
    let answers = Arc::clone(shared);
    std::thread::spawn(move || answers.carry_answers(number, server, to_proxy));
    Ok(())
}

/// Stands between the proxy and the shards.
struct Breaker {
    shared: Arc<Shared>,
    /// Where the proxy finds the shards.
    addrs: Vec<String>,
}

impl Breaker {
    fn start(shards: &[String]) -> Result<Self, String> {
        let shared = Arc::new(Shared::default());
        let mut breaker = Self {
            shared: Arc::clone(&shared),
            addrs: Vec::with_capacity(shards.len()),
        };
        for (shard, server) in shards.iter().enumerate() {
            let addr = format!("127.0.0.1:{}", free_port()?);
            let listener = TcpListener::bind(&addr)
                .map_err(|e| format!("cannot listen on {addr} for the breaker: {e}"))?;
            breaker.addrs.push(addr);
            let (shared, server) = (Arc::clone(&shared), server.clone());
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    if shared.lock().closing {
                        return;
                    }
                    let _ = stream.and_then(|proxy| connect(&shared, proxy, shard, &server));
                }
            });
        }
        Ok(breaker)
    }

    fn arm(&self, trigger: Trigger) {
        let mut state = self.shared.lock();
        state.trigger = Some(trigger);
        state.counter = Counter::default();
        state.awaited = None;
        state.hit = None;
    }

    /// The shard of the wanted message, once it has come.
    fn wait_hit(&self) -> Option<usize> {
        let state = self.shared.lock();
        let waited = self
            .shared
            .changed
            .wait_timeout_while(state, HIT_WAIT, |s| s.hit.is_none());
        waited.unwrap_or_else(PoisonError::into_inner).0.hit
    }

    /// Let everything through again.
    fn release(&self) {
        let mut state = self.shared.lock();
        state.trigger = None;
        state.awaited = None;
        state.holding = false;
        self.shared.changed.notify_all();
    }

    /// Cut the connections to one shard, or to all. The proxy cannot open new
    /// ones to that shard until [`Self::restore`].
    fn cut(&self, shard: Option<usize>, held: Held) {
        let mut state = self.shared.lock();
        state.cut_off.extend(shard);
        for link in state.links.values_mut() {
            if shard.is_some_and(|shard| shard != link.shard) {
                continue;
            }
            let _ = link.proxy.shutdown(Shutdown::Both);
            if held == Held::Dropped {
                link.dropped = true;
                let _ = link.server.shutdown(Shutdown::Write);
            }
        }
    }

    fn restore(&self, shard: usize) {
        self.shared.lock().cut_off.remove(&shard);
    }

    /// Wait until the connections to one shard, or to all, have ended. From
    /// then on the shard has run every request it was sent.
    fn wait_closed(&self, shard: Option<usize>) -> Result<(), String> {
        let open = |state: &mut State| {
            let mut links = state.links.values();
            links.any(|link| shard.is_none_or(|shard| shard == link.shard))
        };
        let state = self.shared.lock();
        let waited = self
            .shared
            .changed
            .wait_timeout_while(state, CLOSE_WAIT, open);
        if waited.unwrap_or_else(PoisonError::into_inner).1.timed_out() {
            return Err("a shard did not end the connections that were cut".to_string());
        }
        Ok(())
    }
}

impl Drop for Breaker {
    fn drop(&mut self) {
        self.shared.lock().closing = true;
        self.cut(None, Held::Dropped);
        self.release();
        for addr in &self.addrs {
            // Wakes the thread that accepts connections.
            let _ = TcpStream::connect(addr);
        }
    }
}

/// How a transfer is written. The number of a transfer says its form:
/// `number % FORMS.len()` is the place in this list.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Form {
    /// A transaction that changes both balances and notes both moves.
    Transaction,
    /// One `INSERT` with both moves.
    Rows,
    /// One `COPY` with both moves.
    Copy,
}

const FORMS: [Form; 3] = [Form::Transaction, Form::Rows, Form::Copy];

struct Transfer {
    number: i64,
    form: Form,
    from: i32,
    to: i32,
    amount: i64,
}

impl Transfer {
    fn statements(&self) -> Vec<Stmt> {
        let Self {
            number,
            from,
            to,
            amount,
            ..
        } = self;
        let into = "INSERT INTO moves (account, tx, delta) VALUES";
        match self.form {
            Form::Transaction => [
                "BEGIN".to_string(),
                format!("UPDATE accounts SET bal = bal - {amount} WHERE id = {from}"),
                format!("UPDATE accounts SET bal = bal + {amount} WHERE id = {to}"),
                format!("{into} ({from}, {number}, -{amount})"),
                format!("{into} ({to}, {number}, {amount})"),
                "COMMIT".to_string(),
            ]
            .into_iter()
            .map(Stmt::simple)
            .collect(),
            Form::Rows => vec![Stmt::simple(format!(
                "{into} ({from}, {number}, -{amount}), ({to}, {number}, {amount})"
            ))],
            Form::Copy => vec![Stmt::copy(
                "COPY moves (account, tx, delta) FROM STDIN",
                format!("{from}\t{number}\t-{amount}\n{to}\t{number}\t{amount}\n"),
            )],
        }
    }

    /// Run it as a client that gives up at the first error.
    fn run(&self, mut session: Session) -> Told {
        let mut tag = String::new();
        for stmt in self.statements() {
            let reply = match session.run(&stmt) {
                Ok(reply) => reply,
                Err(e) => return Told::Nothing(e),
            };
            if let Some((code, message)) = reply.error {
                return Told::Failed { code, message };
            }
            tag = reply
                .results
                .last()
                .map(|result| result.tag.clone())
                .unwrap_or_default();
        }
        if self.form == Form::Transaction && tag != "COMMIT" {
            return Told::Failed {
                code: String::new(),
                message: format!("COMMIT was answered with {tag:?}"),
            };
        }
        Told::Stored
    }
}

/// What a client has heard about its transfer.
enum Told {
    Stored,
    Failed {
        code: String,
        message: String,
    },
    /// The connection broke before the answer.
    Nothing(String),
}

/// SQLSTATE of a commit whose outcome the proxy does not know.
const UNKNOWN_OUTCOME: &str = "08007";

impl Told {
    fn show(&self) -> String {
        match self {
            Self::Stored => "stored".to_string(),
            Self::Failed { code, message } => format!("error {code} {message}"),
            Self::Nothing(why) => format!("nothing, {why}"),
        }
    }

    /// Whether `parts` of the two parts of a transfer can be stored after
    /// this.
    fn allows(&self, parts: i64) -> bool {
        match self {
            Self::Stored => parts == 2,
            Self::Failed { code, .. } if code != UNKNOWN_OUTCOME => parts == 0,
            _ => parts == 0 || parts == 2,
        }
    }
}

/// The proxy behind the breaker, and accounts on every shard.
struct Bank {
    /// Stopped before the breaker.
    daemon: Daemon,
    breaker: Breaker,
    /// By shard.
    accounts: Vec<Vec<i32>>,
    transfers: i64,
}

impl Bank {
    /// Start from nothing, whatever an earlier crash has left.
    fn open(servers: &mut Servers, pool_mode: &'static str) -> Result<Self, String> {
        let breaker = Breaker::start(&servers.shard_addrs())?;
        for number in 1..servers.count() {
            let left = "SELECT gid FROM pg_prepared_xacts WHERE database = current_database()";
            for name in servers.on(number, left)?.texts().concat().iter().flatten() {
                servers.on(number, &format!("ROLLBACK PREPARED '{name}'"))?;
            }
            servers.on(number, "TRUNCATE accounts, moves")?;
        }
        let mut accounts = Vec::new();
        for shard in 0..servers.keys.shards() {
            let mut last = 0;
            let mut some = Vec::with_capacity(ACCOUNTS);
            for _ in 0..ACCOUNTS {
                last = servers.keys.int_after(shard, last);
                servers.on(
                    shard + 1,
                    &format!("INSERT INTO accounts (id, bal) VALUES ({last}, {START_BALANCE})"),
                )?;
                some.push(last);
            }
            accounts.push(some);
        }
        let options = DaemonOptions {
            shard_addrs: breaker.addrs.clone(),
            two_phase: true,
            pool_mode,
        };
        Ok(Self {
            daemon: Daemon::start(servers, &options)?,
            breaker,
            accounts,
            transfers: 0,
        })
    }

    fn transfer(&mut self, rng: &mut StdRng, shards: [usize; 2], form: Form) -> Transfer {
        self.transfers += 1;
        let place = FORMS.iter().position(|&f| f == form).unwrap_or(0);
        let mut account = |shard: usize| self.accounts[shard][rng.gen_range(0..ACCOUNTS)];
        let (from, to) = (account(shards[0]), account(shards[1]));
        Transfer {
            number: self.transfers * FORMS.len() as i64 + place as i64,
            form,
            from,
            to,
            amount: rng.gen_range(1..100),
        }
    }
}

/// One crash, chosen by its seed.
struct Crash {
    point: &'static Point,
    victim: Victim,
    held: Held,
    /// Stop the other shard of the transfer, not the one with the wanted
    /// message.
    other_shard: bool,
    shards: [usize; 2],
    transfer: Transfer,
}

impl Crash {
    fn show(&self, target: usize) -> String {
        let Transfer {
            form,
            from,
            to,
            amount,
            ..
        } = &self.transfer;
        let victim = match self.victim {
            Victim::Proxy => "the proxy killed".to_string(),
            Victim::Shard => format!("{} killed", name_of(target + 1)),
            Victim::Link => format!("the connections to {} cut", name_of(target + 1)),
        };
        format!(
            "{victim} {}, held messages {:?}, {amount} from account {from} on {} to {to} on {} \
             as {form:?}",
            self.point.name,
            self.held,
            name_of(self.shards[0] + 1),
            name_of(self.shards[1] + 1),
        )
    }
}

/// What all crashes have done.
#[derive(Default)]
struct Counts {
    /// By place in [`POINTS`] and in [`VICTIMS`].
    hits: BTreeMap<(usize, usize), u64>,
    stored: u64,
    failed: u64,
    nothing: u64,
}

/// The case `crash`.
pub fn crash(env: &mut Env) -> Result<Outcome, String> {
    // Their idle connections would only be in the way.
    env.stop_daemons();
    let settings = env.settings.clone();
    let servers = env.servers()?;
    let can_crash = servers.can_crash();
    let mut bank = Bank::open(servers, settings.pool_mode)?;
    let mut counts = Counts::default();
    let mut failures = Vec::new();
    let mut run = 0;
    while run < settings.crashes && failures.len() < settings.max_failures {
        let seed = settings.seed.wrapping_add(run);
        run += 1;
        if let Err(e) = one_crash(&mut bank, servers, seed, &mut counts) {
            let again = settings.again(seed, "HELIOS_SHARD_CRASHES=1", "crash");
            failures.push(format!(
                "seed {seed}: {e}\n    the proxy's output:\n{}\n    again: {again}",
                bank.daemon.log_tail()
            ));
            bank.daemon.kill();
            bank = Bank::open(servers, settings.pool_mode)
                .map_err(|e| format!("{}\n\ncannot go on: {e}", failures.join("\n\n")))?;
        }
    }
    if let Err(e) = every_transfer(servers) {
        failures.push(format!("after the last crash: {e}"));
    }
    drop(bank);
    report(&counts, run, can_crash, &mut env.report);
    if failures.is_empty() {
        Ok(Outcome::Passed)
    } else {
        Err(failures.join("\n\n"))
    }
}

fn one_crash(
    bank: &mut Bank,
    servers: &mut Servers,
    seed: u64,
    counts: &mut Counts,
) -> Result<(), String> {
    let kind = (seed % KINDS) as usize;
    let (at_point, at_victim) = (kind % POINTS.len(), kind / POINTS.len());
    let mut rng = StdRng::seed_from_u64(seed);
    let all = servers.keys.shards();
    let first = rng.gen_range(0..all);
    let shards = [first, (first + rng.gen_range(1..all)) % all];
    let form = FORMS[rng.gen_range(0..FORMS.len())];
    let crash = Crash {
        point: &POINTS[at_point],
        victim: match VICTIMS[at_victim] {
            Victim::Shard if !servers.can_crash() => Victim::Link,
            victim => victim,
        },
        held: if rng.gen_bool(0.5) {
            Held::Delivered
        } else {
            Held::Dropped
        },
        other_shard: rng.gen_bool(0.5),
        shards,
        transfer: bank.transfer(&mut rng, shards, form),
    };
    let after_prepare = Duration::from_micros(rng.gen_range(0..=AFTER_PREPARE_US));
    let link_down = Duration::from_millis(rng.gen_range(0..=LINK_DOWN_MS));

    let session = bank.daemon.session()?;
    bank.breaker.arm(crash.point.trigger);
    let (hit, told) = std::thread::scope(|scope| {
        let client = scope.spawn(|| crash.transfer.run(session));
        let hit = bank.breaker.wait_hit();
        let stopped = match hit {
            None => Err("the transfer has not reached this point".to_string()),
            Some(hit) => {
                if !crash.point.trigger.hold {
                    std::thread::sleep(after_prepare);
                }
                let target = target(&crash, hit);
                stop_and_start(
                    &crash,
                    target,
                    link_down,
                    &mut bank.daemon,
                    &bank.breaker,
                    servers,
                )
                .map(|()| target)
            }
        };
        // Whatever has happened, the client is not left waiting.
        bank.breaker.release();
        let told = client
            .join()
            .unwrap_or_else(|_| Told::Nothing("the client panicked".to_string()));
        (stopped, told)
    });
    let shown = |target: usize| {
        format!(
            "{}\n    the client was told: {}",
            crash.show(target),
            told.show()
        )
    };
    let target = hit.map_err(|e| format!("{e}: {}", shown(shards[0])))?;
    *counts.hits.entry((at_point, at_victim)).or_default() += 1;
    match &told {
        Told::Stored => counts.stored += 1,
        Told::Failed { .. } => counts.failed += 1,
        Told::Nothing(_) => counts.nothing += 1,
    }

    let explained = |e: String| format!("{e}\n    {}", shown(target));
    if crash.victim != Victim::Proxy && matches!(told, Told::Nothing(_)) {
        return Err(explained(
            "the proxy was running and has not answered its client".to_string(),
        ));
    }
    settle(servers).map_err(explained)?;
    let (parts, sum) = stored_parts(servers, crash.transfer.number).map_err(explained)?;
    if !told.allows(parts) || sum != 0 {
        return Err(explained(format!(
            "{parts} of the 2 parts of the transfer are stored, their sum is {sum}"
        )));
    }
    balances(servers).map_err(explained)?;
    // The proxy has to work again, on the same two shards.
    works_again(bank, &mut rng, shards).map_err(explained)?;
    settle(servers).map_err(explained)?;
    balances(servers).map_err(explained)
}

/// The shard that is stopped.
fn target(crash: &Crash, hit: usize) -> usize {
    let [one, two] = crash.shards;
    match (crash.other_shard, hit == one) {
        (false, _) => hit,
        (true, true) => two,
        (true, false) => one,
    }
}

/// Stop the victim, let the held messages go, and start it again. In this
/// order: the recovery of a new proxy would miss a `PREPARE TRANSACTION` that
/// arrives after it has looked.
fn stop_and_start(
    crash: &Crash,
    target: usize,
    link_down: Duration,
    daemon: &mut Daemon,
    breaker: &Breaker,
    servers: &mut Servers,
) -> Result<(), String> {
    match crash.victim {
        Victim::Proxy => {
            daemon.kill();
            breaker.cut(None, crash.held);
            breaker.release();
            breaker.wait_closed(None)?;
            daemon.launch()
        }
        Victim::Shard => {
            servers.crash_shard(target);
            breaker.release();
            let closed = breaker.wait_closed(Some(target));
            servers.restart_shard(target)?;
            closed
        }
        Victim::Link => {
            breaker.cut(Some(target), crash.held);
            breaker.release();
            std::thread::sleep(link_down);
            let closed = breaker.wait_closed(Some(target));
            breaker.restore(target);
            closed
        }
    }
}

/// Wait until nothing is prepared and no statement or transaction is open on
/// any shard.
fn settle(servers: &mut Servers) -> Result<(), String> {
    const OPEN: &str = "\
        SELECT 'prepared transaction ' || gid FROM pg_prepared_xacts \
        WHERE database = current_database() UNION ALL \
        SELECT state || ': ' || query FROM pg_stat_activity \
        WHERE datname = current_database() AND backend_type = 'client backend' \
        AND pid <> pg_backend_pid() AND state <> 'idle'";
    let start = Instant::now();
    loop {
        let mut open = Vec::new();
        for number in 1..servers.count() {
            let found = servers.on(number, OPEN)?.texts().concat();
            open.extend(
                found
                    .into_iter()
                    .flatten()
                    .map(|what| format!("{what} on {}", name_of(number))),
            );
        }
        if open.is_empty() {
            return Ok(());
        }
        if start.elapsed() > RECOVERY_WAIT {
            return Err(format!(
                "still open after {} s: {}",
                RECOVERY_WAIT.as_secs(),
                open.join(", ")
            ));
        }
        std::thread::sleep(LOOK_AGAIN);
    }
}

/// The numbers of a query on one shard, row by row.
fn numbers(servers: &mut Servers, number: usize, sql: &str) -> Result<Vec<Vec<i64>>, String> {
    let rows = servers.on(number, sql)?.texts();
    rows.into_iter()
        .map(|row| {
            let numbers = row.iter().map(|cell| cell.as_deref()?.parse::<i64>().ok());
            let numbers: Option<Vec<i64>> = numbers.collect();
            numbers.ok_or_else(|| format!("{}: {row:?} are no numbers", name_of(number)))
        })
        .collect()
}

/// How many parts of a transfer are stored on all shards, and their sum.
fn stored_parts(servers: &mut Servers, transfer: i64) -> Result<(i64, i64), String> {
    let sql = format!(
        "SELECT count(*), coalesce(sum(delta), 0)::bigint FROM moves WHERE tx = {transfer}"
    );
    let (mut parts, mut sum) = (0, 0);
    for number in 1..servers.count() {
        for row in numbers(servers, number, &sql)? {
            parts += row[0];
            sum += row[1];
        }
    }
    Ok((parts, sum))
}

/// No money is missing, and every balance is what its moves say. Only
/// transfers of the first form change balances.
fn balances(servers: &mut Servers) -> Result<(), String> {
    let sql = format!(
        "SELECT a.id, a.bal, ({START_BALANCE} + coalesce((SELECT sum(m.delta) FROM moves m \
         WHERE m.account = a.id AND m.tx % {} = 0), 0))::bigint FROM accounts a ORDER BY a.id",
        FORMS.len()
    );
    let (mut accounts, mut sum) = (0, 0);
    for number in 1..servers.count() {
        for row in numbers(servers, number, &sql)? {
            let (account, balance, expected) = (row[0], row[1], row[2]);
            if balance != expected {
                return Err(format!(
                    "account {account} on {} has {balance}, its moves make {expected}",
                    name_of(number)
                ));
            }
            accounts += 1;
            sum += balance;
        }
    }
    if sum != accounts * START_BALANCE {
        return Err(format!(
            "the balances add up to {sum} instead of {}",
            accounts * START_BALANCE
        ));
    }
    Ok(())
}

/// Every transfer of the run has both parts, once, or none.
fn every_transfer(servers: &mut Servers) -> Result<(), String> {
    let mut transfers: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    for number in 1..servers.count() {
        let sql = "SELECT tx, count(*), sum(delta)::bigint FROM moves GROUP BY tx";
        for row in numbers(servers, number, sql)? {
            let (parts, sum) = transfers.entry(row[0]).or_default();
            *parts += row[1];
            *sum += row[2];
        }
    }
    let wrong = transfers.iter().find(|(_, &found)| found != (2, 0));
    match wrong {
        None => Ok(()),
        Some((transfer, (parts, sum))) => Err(format!(
            "transfer {transfer} has {parts} parts with the sum {sum}"
        )),
    }
}

/// A transfer without a crash has to be stored. The proxy may need a moment
/// to see that a shard is back, so it is tried again until the time is over.
fn works_again(bank: &mut Bank, rng: &mut StdRng, shards: [usize; 2]) -> Result<(), String> {
    let start = Instant::now();
    loop {
        let transfer = bank.transfer(rng, shards, Form::Transaction);
        let told = match bank.daemon.session() {
            Ok(session) => transfer.run(session),
            Err(e) => Told::Nothing(e),
        };
        if matches!(told, Told::Stored) {
            return Ok(());
        }
        if start.elapsed() > RECOVERY_WAIT {
            return Err(format!(
                "no transfer works {} s after the crash, the last one: {}",
                RECOVERY_WAIT.as_secs(),
                told.show()
            ));
        }
        std::thread::sleep(LOOK_AGAIN);
    }
}

fn report(counts: &Counts, run: u64, can_crash: bool, report: &mut Vec<String>) {
    report.push(format!(
        "crash: {run} crashes; the client was told of {} transfers that they are stored, of {} \
         that they failed, and of {} nothing",
        counts.stored, counts.failed, counts.nothing
    ));
    if !can_crash {
        report.push(
            "  the shards were running before: their connections were cut instead of a crash"
                .to_string(),
        );
    }
    for (at_point, point) in POINTS.iter().enumerate() {
        let hits: Vec<String> = VICTIMS
            .iter()
            .enumerate()
            .map(|(at_victim, victim)| {
                let hits = counts.hits.get(&(at_point, at_victim)).unwrap_or(&0);
                format!("{victim:?} {hits}").to_lowercase()
            })
            .collect();
        report.push(format!("  {}: {}", point.name, hits.join(", ")));
    }
}

pub static OFFLINE: &[Offline] = &[
    ("messages-are-cut-right", || {
        crate::wire::check_frames().map(|()| Outcome::Passed)
    }),
    ("triggers-count-right", check_triggers),
    ("client-is-told-the-truth", check_told),
];

/// The statements of one transfer, with a late `COMMIT PREPARED` of an
/// earlier one between them.
fn check_triggers() -> Result<Outcome, String> {
    let texts = [
        "BEGIN",
        "UPDATE accounts SET bal = bal - 1 WHERE id = 1",
        "BEGIN",
        "UPDATE accounts SET bal = bal + 1 WHERE id = 2",
        "INSERT INTO moves (account, tx, delta) VALUES (1, 3, -1)",
        "INSERT INTO moves (account, tx, delta) VALUES (2, 3, 1)",
        "PREPARE TRANSACTION 'hdb2pc_2_new_0'",
        "PREPARE TRANSACTION 'hdb2pc_2_new_1'",
        "COMMIT PREPARED 'hdb2pc_1_old_1'",
        "COMMIT PREPARED 'hdb2pc_2_new_0'",
        "COMMIT PREPARED 'hdb2pc_2_new_1'",
    ];
    let expected = [
        (What::Write, 2, 3),
        (What::Prepare, 1, 6),
        (What::Prepare, 2, 7),
        (What::CommitPrepared, 1, 9),
        (What::CommitPrepared, 2, 10),
    ];
    for (what, nth, at) in expected {
        let trigger = Trigger {
            what,
            nth,
            side: Side::Request,
            hold: true,
        };
        let mut counter = Counter::default();
        let seen: Vec<Seen> = texts.iter().map(|t| counter.count(trigger, t)).collect();
        let found = seen.iter().position(|seen| *seen == Seen::Wanted);
        if found != Some(at) || seen[..at].contains(&Seen::Later) {
            return Err(format!(
                "{what:?} number {nth} is found at {found:?}: {seen:?}"
            ));
        }
    }
    Ok(Outcome::Passed)
}

fn check_told() -> Result<Outcome, String> {
    let failed = |code: &str| Told::Failed {
        code: code.to_string(),
        message: String::new(),
    };
    let allowed = [
        (Told::Stored, vec![2]),
        (failed("40001"), vec![0]),
        (failed(UNKNOWN_OUTCOME), vec![0, 2]),
        (Told::Nothing(String::new()), vec![0, 2]),
    ];
    for (told, expected) in &allowed {
        let found: Vec<i64> = (0..5).filter(|&parts| told.allows(parts)).collect();
        if found != *expected {
            return Err(format!("{} allows {found:?}", told.show()));
        }
    }
    Ok(Outcome::Passed)
}
