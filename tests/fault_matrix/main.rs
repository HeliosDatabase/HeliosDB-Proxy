//! Fault matrix: the real proxy program between a scripted client and a
//! primary with a standby, with a fault at every message boundary.
//!
//! The servers are a model inside this test (`model.rs`), so a run needs
//! neither PostgreSQL nor Docker, and a fault strikes exactly between two
//! messages. The client (`client.rs`) keeps account of what it was told. At
//! the end of every run its account is compared with the ledger:
//!
//! - an acknowledged write exists exactly once, any other at most once;
//! - an outcome reported as unknown is never one that no fault explains;
//! - the session is in the transaction state the client was told;
//! - a new write succeeds after the fault, and a drained proxy exits with 0.
//!
//! # Tests
//!
//! - `fault_free`: every script of `scripts.rs` with every profile of
//!   `daemon.rs`, without a fault.
//! - `single_faults`: one fault at every event of every script.
//! - `a_replayed_transaction_hides_a_crash`: the promises above also hold for a
//!   proxy that gives up at every fault, so this one asks for the replay.
//! - `random_faults`: several scripts in one session with up to three faults,
//!   planned from a seed.
//!
//! # Settings
//!
//! All are environment variables.
//!
//! | Name | Default | Meaning |
//! |---|---|---|
//! | `FAULT_MATRIX_RUNS` | 300 | Runs of `random_faults`. A long run uses 100000. |
//! | `FAULT_MATRIX_SEED` | 1 | Seed of the first random run. Each further run adds 1. |
//! | `FAULT_MATRIX_FULL` | 0 | 1: `single_faults` runs every kind of fault with every profile. Otherwise each event gets a crash and one other kind, in turn, and the profiles take turns. |
//! | `FAULT_MATRIX_CASE` | none | Run only this case: `script/event/kind/profile`, for example `tx-insert/applied:COMMIT@1/crash/0`. An event is a label with its count, or `#` and its number in the trace. |
//! | `FAULT_MATRIX_REPEAT` | 1 | How often to run that case. |
//! | `FAULT_MATRIX_JOBS` | 4 per CPU, at most 32 | Runs at the same time. A run mostly waits. |
//! | `FAULT_MATRIX_PROXY` | the program cargo built | The proxy program to test. |
//!
//! A failure prints the broken promise, the command that repeats the run, the
//! order of all messages, and the end of the proxy's log. A seed repeats the
//! plan of a run, not the timing of the operating system.
//!
//! `scripts/regress/fault-matrix-mutants.sh` proves that the matrix can fail:
//! it plants ten defects in a copy of the source, and each must be caught.

#![forbid(unsafe_code)]
#![cfg(unix)]

#[path = "../common_tmp.rs"]
mod common_tmp;

mod client;
mod daemon;
mod model;
mod scripts;
mod wire;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::str::FromStr;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use client::{Client, Violation};
use daemon::{available_profiles, replays_writes, Daemon};
use model::{Cluster, Event, Fault, Kind, Point};
use scripts::{position, Ids, SCRIPTS};

/// A proxy that was told to stop exits this soon after its last client left.
const EXIT_LIMIT: Duration = Duration::from_secs(10);
/// The server connections end this soon after the proxy did.
const CLOSE_LIMIT: Duration = Duration::from_secs(10);
/// A test stops after this many failed runs: more of them say little new.
const MAX_FAILURES: usize = 10;
/// Log lines of the proxy in a failure report.
const REPORTED_LOG_LINES: usize = 40;

/// Random runs: most scripts in one session, and most faults.
const MAX_SCRIPTS: usize = 3;
const MAX_FAULTS: usize = 3;
/// Random runs: most events between two faults. One script has 8 to 30.
const MAX_GAP: usize = 40;
/// Random runs: share of the faults that close with a reset.
const RESET_SHARE: f64 = 0.25;
/// From this many random runs on, at least half must see a fault.
const RUNS_TO_JUDGE_BY: usize = 100;

// ---- settings --------------------------------------------------------------

/// Reads a setting. A value that cannot be read is an error, not the default.
fn setting<T: FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(text) => text
            .parse()
            .unwrap_or_else(|_| panic!("{name} has an unusable value: {text:?}")),
        Err(_) => default,
    }
}

/// A number of runs. None at all would pass without a test.
fn runs_setting(name: &str, default: usize) -> usize {
    let runs = setting(name, default);
    assert!(runs > 0, "{name} must be at least 1");
    runs
}

fn jobs() -> usize {
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    setting("FAULT_MATRIX_JOBS", (4 * cpus).min(32)).max(1)
}

fn chosen_case() -> Option<Case> {
    let text = std::env::var("FAULT_MATRIX_CASE").ok()?;
    let case = Case::parse(&text);
    Some(case.unwrap_or_else(|| panic!("FAULT_MATRIX_CASE names no case: {text:?}")))
}

/// Whether a test leaves the field to the one case that was asked for.
fn is_left_out(test: &str) -> bool {
    let chosen = chosen_case().is_some();
    if chosen {
        println!("{test}: left out, FAULT_MATRIX_CASE is set");
    }
    chosen
}

// ---- one run ---------------------------------------------------------------

/// The plan of a run.
#[derive(Clone)]
struct Case {
    /// Positions in [`SCRIPTS`], run one after the other in one session.
    scripts: Vec<usize>,
    faults: Vec<Fault>,
    profile: usize,
    /// Set for a random run.
    seed: Option<u64>,
}

impl Case {
    fn fault_free(script: usize, profile: usize) -> Case {
        Case {
            scripts: vec![script],
            faults: Vec::new(),
            profile,
            seed: None,
        }
    }

    fn single(script: usize, point: Point, kind: Kind, profile: usize) -> Case {
        let reset = false;
        Case {
            faults: vec![Fault { point, kind, reset }],
            ..Case::fault_free(script, profile)
        }
    }

    fn random(seed: u64, profiles: &[usize]) -> Case {
        let mut dice = StdRng::seed_from_u64(seed);
        let scripts = (0..dice.gen_range(1..=MAX_SCRIPTS))
            .map(|_| dice.gen_range(0..SCRIPTS.len()))
            .collect();
        let mut faults = Vec::new();
        for _ in 0..dice.gen_range(1..=MAX_FAULTS) {
            let kind = Kind::ALL[dice.gen_range(0..Kind::ALL.len())];
            faults.push(Fault {
                point: Point::After(dice.gen_range(0..=MAX_GAP)),
                kind,
                reset: dice.gen_bool(RESET_SHARE),
            });
            // The proxy that got a signal is about to end.
            if kind.is_signal() {
                break;
            }
        }
        Case {
            scripts,
            faults,
            profile: profiles[dice.gen_range(0..profiles.len())],
            seed: Some(seed),
        }
    }

    /// Reads `script/event/kind/profile`.
    fn parse(text: &str) -> Option<Case> {
        let parts: Vec<&str> = text.split('/').collect();
        let [script, point, kind, profile] = parts.as_slice() else {
            return None;
        };
        let profile: usize = profile.parse().ok()?;
        available_profiles().contains(&profile).then_some(())?;
        Some(Case::single(
            position(script)?,
            Point::parse(point)?,
            Kind::named(kind)?,
            profile,
        ))
    }

    /// The name of the case. That of a single fault can be read back.
    fn name(&self) -> String {
        let scripts: Vec<&str> = self.scripts.iter().map(|&at| SCRIPTS[at].name).collect();
        let scripts = scripts.join("+");
        let profile = self.profile;
        let points: Vec<String> = self.faults.iter().map(|f| f.point.to_string()).collect();
        let kinds: Vec<&str> = self.faults.iter().map(|f| f.kind.name()).collect();
        if points.is_empty() {
            return format!("{scripts}/-/-/{profile}");
        }
        format!(
            "{scripts}/{}/{}/{profile}",
            points.join(","),
            kinds.join(",")
        )
    }

    /// The command that repeats the run.
    fn replay(&self) -> String {
        let (settings, test) = match self.seed {
            Some(seed) => (
                format!("FAULT_MATRIX_SEED={seed} FAULT_MATRIX_RUNS=1 "),
                "random_faults",
            ),
            None if self.faults.is_empty() => (String::new(), "fault_free"),
            None => (
                format!("FAULT_MATRIX_CASE='{}' ", self.name()),
                "single_faults",
            ),
        };
        format!("{settings}cargo test --test fault_matrix {test} -- --nocapture")
    }
}

/// What a run showed.
struct Outcome {
    case: Case,
    violations: Vec<Violation>,
    /// Failures of the test itself. They never count as a finding.
    harness_errors: Vec<String>,
    fired: Vec<Kind>,
    /// The client saw no error and lost no session.
    is_smooth: bool,
    /// The events up to the end of the scripts.
    events: Vec<Event>,
    trace: Vec<String>,
    log: Vec<String>,
}

impl Outcome {
    fn has_failed(&self) -> bool {
        !self.violations.is_empty() || !self.harness_errors.is_empty()
    }

    fn report(&self) -> String {
        let name = self.case.name();
        let seed = self
            .case
            .seed
            .map_or_else(|| "-".to_string(), |seed| seed.to_string());
        let mut text = String::new();
        // Writing to a String cannot fail.
        for violation in &self.violations {
            let _ = writeln!(
                text,
                "FAULT-MATRIX violation={} case={name} seed={seed}\n  {}",
                violation.name, violation.text
            );
        }
        for error in &self.harness_errors {
            let _ = writeln!(
                text,
                "FAULT-MATRIX harness-error case={name} seed={seed}\n  {error}"
            );
        }
        let _ = writeln!(text, "  replay: {}", self.case.replay());
        for (title, lines) in [("trace", &self.trace), ("proxy log", &self.log)] {
            let _ = writeln!(text, "  {title}:");
            for line in lines {
                let _ = writeln!(text, "    {line}");
            }
        }
        text
    }
}

/// Limits the runs of all tests together: cargo starts the tests at once.
fn slots() -> &'static Semaphore {
    static SLOTS: OnceLock<Semaphore> = OnceLock::new();
    SLOTS.get_or_init(|| Semaphore::new(jobs()))
}

async fn run(case: Case) -> Outcome {
    let _slot = slots().acquire().await;
    let mut outcome = Outcome {
        case,
        violations: Vec::new(),
        harness_errors: Vec::new(),
        fired: Vec::new(),
        is_smooth: false,
        events: Vec::new(),
        trace: Vec::new(),
        log: Vec::new(),
    };
    let cluster = match Cluster::start(outcome.case.faults.clone()) {
        Ok(cluster) => cluster,
        Err(e) => {
            outcome.harness_errors.push(format!("no cluster: {e}"));
            return outcome;
        }
    };
    let mut proxies = Vec::new();
    if let Err(e) = play(&mut outcome, &cluster, &mut proxies).await {
        outcome.harness_errors.push(e);
    }
    outcome.harness_errors.extend(cluster.harness_errors());
    outcome.fired = cluster.fired();
    outcome.trace = cluster.trace();
    for proxy in &proxies {
        outcome.log.extend(proxy.log_tail(REPORTED_LOG_LINES));
    }
    outcome
}

/// Plays the scripts through the proxy, then compares accounts.
async fn play(
    outcome: &mut Outcome,
    cluster: &Cluster,
    proxies: &mut Vec<Daemon>,
) -> Result<(), String> {
    let case = outcome.case.clone();
    let proxy = Daemon::start(cluster.ports(), case.profile, None).await?;
    let port = proxy.port();
    cluster.attach(proxy.signaller());
    proxies.push(proxy);
    let mut client = Client::new(cluster, port);
    client.connect().await?;
    if case.faults.iter().any(|fault| fault.kind == Kind::Usr2) {
        // The session is with the first proxy, so its signal hits it. The
        // second one listens on the same port and takes over.
        let successor = Daemon::start(cluster.ports(), case.profile, Some(port)).await?;
        proxies.push(successor);
    }

    let mut ids = Ids::default();
    run_scripts(&case.scripts, &mut client, &mut ids).await;
    if case.faults.is_empty() {
        cluster.settle().await;
    }
    outcome.events = cluster.events();
    client.wind_up(&mut ids).await;
    client.hang_up().await;

    if case.faults.iter().any(|fault| fault.kind.is_signal()) {
        // The proxy still cleans the connection up, and that can be the event
        // that the signal waits for. It must not come while the proxy is killed.
        cluster.settle().await;
        cluster.withdraw_signals();
    }
    if cluster.fired().iter().any(|kind| kind.is_signal()) {
        if let Err(e) = proxies[0].wait_exit(EXIT_LIMIT).await {
            client.belief.violate("bad-exit", e);
        }
    }
    for proxy in proxies.iter_mut() {
        proxy.kill().await;
    }
    // A stalled server now carries out what it has received, so the ledger is
    // only final after that.
    if !cluster.finish(CLOSE_LIMIT).await {
        outcome.violations = client.belief.violations().to_vec();
        return Err("a server connection outlived the proxy".to_string());
    }
    let fired = cluster.fired();
    client.belief.verify(&cluster.ledger(), &fired);
    outcome.violations = client.belief.violations().to_vec();
    outcome.is_smooth = client.belief.is_smooth();
    if case.seed.is_none() && fired.len() < case.faults.len() {
        return Err("the planned event did not come".to_string());
    }
    Ok(())
}

/// Stops where the session ends or a promise is broken.
async fn run_scripts(scripts: &[usize], client: &mut Client<'_>, ids: &mut Ids) {
    for &at in scripts {
        for step in (SCRIPTS[at].steps)(ids) {
            if !client.is_fit() {
                return;
            }
            if !step.copy_only || client.belief.is_copying() {
                client.step(&step).await;
            }
        }
    }
}

// ---- many runs -------------------------------------------------------------

/// Counts the runs of one test and collects the failed ones.
struct Summary {
    test: &'static str,
    began: Instant,
    runs: usize,
    /// Runs in which at least one fault struck.
    disturbed: usize,
    fired: BTreeMap<&'static str, usize>,
    failures: Vec<String>,
}

impl Summary {
    fn new(test: &'static str) -> Summary {
        Summary {
            test,
            began: Instant::now(),
            runs: 0,
            disturbed: 0,
            fired: BTreeMap::new(),
            failures: Vec::new(),
        }
    }

    fn add(&mut self, outcome: &Outcome) {
        self.runs += 1;
        self.disturbed += usize::from(!outcome.fired.is_empty());
        for kind in &outcome.fired {
            *self.fired.entry(kind.name()).or_default() += 1;
        }
        if outcome.has_failed() {
            self.failures.push(outcome.report());
        }
    }

    /// Runs all cases, a limited number at a time, and hands every outcome to
    /// `each`. Starts no further run after [`MAX_FAILURES`] failures.
    async fn run_all(
        &mut self,
        cases: impl IntoIterator<Item = Case>,
        mut each: impl FnMut(&Outcome),
    ) {
        let mut cases = cases.into_iter();
        let mut running = JoinSet::new();
        let jobs = jobs();
        loop {
            while running.len() < jobs && self.failures.len() < MAX_FAILURES {
                let Some(case) = cases.next() else {
                    break;
                };
                running.spawn(run(case));
            }
            match running.join_next().await {
                Some(Ok(outcome)) => {
                    self.add(&outcome);
                    each(&outcome);
                }
                Some(Err(e)) => panic!("{}: a run ended early: {e}", self.test),
                None => return,
            }
        }
    }

    /// Prints the counts and fails the test if a run failed.
    fn conclude(self) {
        println!(
            "{}: {} runs in {:.1} s, {} without a fault, faults {:?}",
            self.test,
            self.runs,
            self.began.elapsed().as_secs_f64(),
            self.runs - self.disturbed,
            self.fired
        );
        if self.failures.is_empty() {
            return;
        }
        for failure in &self.failures {
            println!("{failure}");
        }
        let (test, failed, runs) = (self.test, self.failures.len(), self.runs);
        panic!("{test}: {failed} of {runs} runs failed, see the reports above");
    }
}

/// Every script with every available profile.
fn fault_free_cases() -> Vec<Case> {
    let profiles = available_profiles();
    (0..SCRIPTS.len())
        .flat_map(|script| {
            profiles
                .iter()
                .map(move |&profile| Case::fault_free(script, profile))
        })
        .collect()
}

/// The events of each script with each profile, by script and profile.
type Events = HashMap<(usize, usize), Vec<Event>>;

/// One fault at every event. `is_full` takes all kinds and profiles.
fn single_fault_cases(events: &Events, is_full: bool) -> Vec<Case> {
    let profiles = available_profiles();
    let mut cases = Vec::new();
    let mut add = |script: usize, event: &Event, kind: Kind, profile: usize| {
        let point = Point::Label(event.label.clone(), event.nth);
        cases.push(Case::single(script, point, kind, profile));
    };
    for script in 0..SCRIPTS.len() {
        if is_full {
            for &profile in &profiles {
                for event in &events[&(script, profile)] {
                    for kind in Kind::ALL {
                        add(script, event, kind, profile);
                    }
                }
            }
            continue;
        }
        // The first profile is always available and defines the events. The
        // others share almost all of them.
        for (at, event) in events[&(script, profiles[0])].iter().enumerate() {
            let turn = at + script;
            let others = &Kind::ALL[1..];
            let kinds = [Kind::ALL[0], others[turn % others.len()]];
            for (shift, kind) in kinds.into_iter().enumerate() {
                let profile = profiles[(turn + shift) % profiles.len()];
                let has_event = events[&(script, profile)].contains(event);
                add(
                    script,
                    event,
                    kind,
                    if has_event { profile } else { profiles[0] },
                );
            }
        }
    }
    cases
}

#[tokio::test(flavor = "multi_thread")]
async fn fault_free() {
    if is_left_out("fault_free") {
        return;
    }
    let mut summary = Summary::new("fault_free");
    summary.run_all(fault_free_cases(), |_| {}).await;
    summary.conclude();
}

#[tokio::test(flavor = "multi_thread")]
async fn single_faults() {
    let mut summary = Summary::new("single_faults");
    let cases = match chosen_case() {
        Some(case) => vec![case; runs_setting("FAULT_MATRIX_REPEAT", 1)],
        None => {
            let mut events = Events::new();
            let mut plain = Summary::new("single_faults, looking for events");
            let keep = |outcome: &Outcome| {
                let case = &outcome.case;
                events.insert((case.scripts[0], case.profile), outcome.events.clone());
            };
            plain.run_all(fault_free_cases(), keep).await;
            plain.conclude();
            single_fault_cases(&events, setting("FAULT_MATRIX_FULL", 0u8) == 1)
        }
    };
    summary.run_all(cases, |_| {}).await;
    summary.conclude();
}

/// The account accepts an error or a lost session after any fault. With
/// `tr_mode = "transaction"` the client must see neither when the primary dies
/// inside a transaction.
#[tokio::test(flavor = "multi_thread")]
async fn a_replayed_transaction_hides_a_crash() {
    let test = "a_replayed_transaction_hides_a_crash";
    if is_left_out(test) {
        return;
    }
    let mut cases = Vec::new();
    for profile in available_profiles() {
        if !replays_writes(profile) {
            continue;
        }
        for event in [
            "tx-insert/recv:Q:INSERT@1",
            "tx-insert/recv:Q:INSERT@2",
            "savepoint/recv:Q:INSERT@3",
        ] {
            let name = format!("{event}/crash/{profile}");
            cases.push(Case::parse(&name).unwrap_or_else(|| panic!("no case {name}")));
        }
    }
    let mut noticed = Vec::new();
    let mut summary = Summary::new(test);
    let keep = |outcome: &Outcome| {
        if !outcome.is_smooth {
            noticed.push(outcome.report());
        }
    };
    summary.run_all(cases, keep).await;
    summary.conclude();
    assert!(
        noticed.is_empty(),
        "the client noticed a crash that a replay hides:\n{}",
        noticed.join("\n")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn random_faults() {
    if is_left_out("random_faults") {
        return;
    }
    let first: u64 = setting("FAULT_MATRIX_SEED", 1);
    let runs = runs_setting("FAULT_MATRIX_RUNS", 300);
    let profiles = available_profiles();
    let cases = (0..runs as u64).map(|run| Case::random(first.wrapping_add(run), &profiles));
    let mut summary = Summary::new("random_faults");
    summary.run_all(cases, |_| {}).await;
    let (runs, disturbed) = (summary.runs, summary.disturbed);
    summary.conclude();
    assert!(
        runs < RUNS_TO_JUDGE_BY || 2 * disturbed >= runs,
        "only {disturbed} of {runs} random runs saw a fault: the plans no longer fit the scripts"
    );
}

// ---- the parts without a proxy ---------------------------------------------

/// The scripts, the servers and the account agree when nothing is between
/// them. A failure here is one of the test, not of the proxy.
#[tokio::test]
async fn scripts_and_servers_agree_without_a_proxy() {
    for (at, script) in SCRIPTS.iter().enumerate() {
        let cluster = Cluster::start(Vec::new()).expect("cluster");
        let mut client = Client::new(&cluster, cluster.ports()[0]);
        let mut ids = Ids::default();
        client.connect().await.expect("login");
        run_scripts(&[at], &mut client, &mut ids).await;
        client.wind_up(&mut ids).await;
        client.hang_up().await;
        assert!(cluster.finish(CLOSE_LIMIT).await, "{}", script.name);
        client.belief.verify(&cluster.ledger(), &cluster.fired());
        let trace = cluster.trace().join("\n");
        let found = client.belief.violations();
        assert!(found.is_empty(), "{}: {found:?}\n{trace}", script.name);
        let errors = cluster.harness_errors();
        assert!(errors.is_empty(), "{}: {errors:?}\n{trace}", script.name);
    }
}

/// A crash right after the commit: the row is there, the answer is not, and
/// the peer is the primary.
#[tokio::test]
async fn a_fault_strikes_at_its_event() {
    let point = Point::parse("applied:INSERT@2").expect("point");
    let fault = Fault {
        point,
        kind: Kind::Crash,
        reset: true,
    };
    let cluster = Cluster::start(vec![fault]).expect("cluster");
    let [first, second] = cluster.ports();
    let mut client = Client::new(&cluster, first);
    let mut ids = Ids::default();
    client.connect().await.expect("login");
    let script = position("auto-insert").expect("script");
    run_scripts(&[script], &mut client, &mut ids).await;
    assert!(!client.is_fit(), "the session must be over");
    assert_eq!(cluster.fired(), [Kind::Crash]);
    assert!(client.connect().await.is_err(), "the node must be down");

    let mut client = Client::new(&cluster, second);
    client.connect().await.expect("login at the peer");
    client.wind_up(&mut ids).await;
    client.hang_up().await;
    assert!(cluster.finish(CLOSE_LIMIT).await);
    assert_eq!(cluster.ledger()[model::SEED_ROWS.len()..], [1, 2, 3]);
}

#[test]
fn a_case_can_be_read_back_from_its_name() {
    let name = "tx-insert/applied:COMMIT@1/crash-late/0";
    let case = Case::parse(name).expect("case");
    assert_eq!(case.name(), name);
    assert!(case.replay().contains(name));
    for wrong in [
        "tx-insert/applied:COMMIT@1/crash",
        "nothing/applied:COMMIT@1/crash/0",
        "tx-insert/applied:COMMIT/crash/0",
        "tx-insert/applied:COMMIT@1/boom/0",
        "tx-insert/applied:COMMIT@1/crash/9",
    ] {
        assert!(Case::parse(wrong).is_none(), "{wrong}");
    }
}

#[test]
fn a_seed_gives_the_same_plan_and_a_signal_comes_last() {
    let profiles = available_profiles();
    for seed in 0..1000 {
        let case = Case::random(seed, &profiles);
        assert_eq!(case.name(), Case::random(seed, &profiles).name());
        let before_last = &case.faults[..case.faults.len() - 1];
        assert!(before_last.iter().all(|fault| !fault.kind.is_signal()));
    }
}
