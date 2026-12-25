//! The servers behind the proxy: a primary and a standby that share one
//! committed ledger and speak as much of the PostgreSQL protocol as the
//! scripts use.
//!
//! The ledger has no unique constraint, so an insert that runs twice leaves
//! its id there twice. Both nodes read the same ledger: replication is
//! synchronous, and nothing acknowledged is lost by a failover itself.
//!
//! Every message received, every commit and every message sent is an event.
//! An event is a message boundary, and a planned fault strikes at one.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use socket2::{Domain, SockRef, Socket, Type};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::daemon::Signaller;
use crate::wire::{self, first_word, Block, Fields};

/// Rows every ledger starts with.
pub const SEED_ROWS: [u32; 3] = [1001, 1002, 1003];

/// Connections a node keeps waiting for its accept task.
const BACKLOG: i32 = 64;
/// How long a closing server waits for the proxy to close its side, so that
/// unread requests do not turn the orderly close into a reset.
const CLOSE_LIMIT: Duration = Duration::from_secs(1);
/// Without an event for this long, the cluster has nothing left to do for the
/// messages the client sent so far.
const QUIET: Duration = Duration::from_millis(50);

/// Untagged login messages that are answered with "not supported".
const SSL_REQUEST: u32 = 80_877_103;
const GSS_REQUEST: u32 = 80_877_104;

// ---- faults ----------------------------------------------------------------

/// What happens to the node, the connection or the proxy at an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The node dies with all its connections, its peer is primary at once.
    Crash,
    /// The same, but the peer reports itself a standby to one more login.
    CrashLate,
    /// The same, but the peer refuses one login (`57P03`, starting up).
    CrashRefuse,
    /// Only this connection is lost.
    Drop,
    /// This connection answers nothing until the run is over. What it has
    /// received is then carried out, as by a server that was only slow.
    Stall,
    /// The node turns read-only, its peer becomes primary, connections stay.
    Demote,
    /// The proxy gets SIGTERM.
    Term,
    /// The proxy gets SIGUSR2, with its successor already listening.
    Usr2,
}

impl Kind {
    pub const ALL: [Kind; 8] = [
        Kind::Crash,
        Kind::CrashLate,
        Kind::CrashRefuse,
        Kind::Drop,
        Kind::Stall,
        Kind::Demote,
        Kind::Term,
        Kind::Usr2,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Kind::Crash => "crash",
            Kind::CrashLate => "crash-late",
            Kind::CrashRefuse => "crash-refuse",
            Kind::Drop => "drop",
            Kind::Stall => "stall",
            Kind::Demote => "demote",
            Kind::Term => "term",
            Kind::Usr2 => "usr2",
        }
    }

    pub fn named(name: &str) -> Option<Kind> {
        Kind::ALL.into_iter().find(|kind| kind.name() == name)
    }

    /// Whether the fault hits the proxy and leaves the servers alone.
    pub fn is_signal(self) -> bool {
        matches!(self, Kind::Term | Kind::Usr2)
    }
}

/// The event a fault waits for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Point {
    /// The event with this number, the first one being 0.
    Index(usize),
    /// The nth event with this label, the first one being 1.
    Label(String, usize),
    /// The event that has this many others between it and the fault before it
    /// (for the first fault: and the start of the run).
    After(usize),
}

impl Point {
    /// Reads `#17` or `applied:COMMIT@1`.
    pub fn parse(text: &str) -> Option<Point> {
        if let Some(index) = text.strip_prefix('#') {
            return index.parse().ok().map(Point::Index);
        }
        let (label, nth) = text.rsplit_once('@')?;
        Some(Point::Label(label.to_string(), nth.parse().ok()?))
    }

    fn is_met(&self, index: usize, event: &Event, since_fault: usize) -> bool {
        match self {
            Point::Index(wanted) => *wanted == index,
            Point::Label(label, nth) => *label == event.label && *nth == event.nth,
            Point::After(events) => *events == since_fault,
        }
    }
}

impl fmt::Display for Point {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Point::Index(index) => write!(out, "#{index}"),
            Point::Label(label, nth) => write!(out, "{label}@{nth}"),
            Point::After(events) => write!(out, "+{events}"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Fault {
    pub point: Point,
    pub kind: Kind,
    /// Close with a reset in place of an orderly end.
    pub reset: bool,
}

/// One message boundary: `recv:Q:INSERT`, `applied:COMMIT`, `sent:Z:COMMIT`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub label: String,
    /// Which one with this label it is, the first one being 1.
    pub nth: usize,
}

impl fmt::Display for Event {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "{}@{}", self.label, self.nth)
    }
}

// ---- the cluster -----------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Primary,
    Standby,
    /// Still a standby for the next login, primary after it.
    Promoting,
}

struct Node {
    address: SocketAddr,
    /// Bound but never listening: keeps the port while the node is down, so
    /// that a connect is refused and no other program can take the port.
    _port: Socket,
    /// Counts the crashes. A connection of an earlier count is dead.
    crashes: watch::Sender<u64>,
}

struct State {
    roles: [Role; 2],
    refuse_logins: [u32; 2],
    /// The accept task of each node that is up.
    accepting: [Option<JoinHandle<()>>; 2],
    ledger: Vec<u32>,
    events: Vec<Event>,
    planned: VecDeque<Fault>,
    since_fault: usize,
    fired: Vec<Kind>,
    logins: u32,
    trace: Vec<String>,
    harness_errors: Vec<String>,
}

struct Shared {
    nodes: [Node; 2],
    state: Mutex<State>,
    /// Set when the run is over: stalled connections go on.
    released: watch::Sender<bool>,
    connections: watch::Sender<usize>,
    signaller: OnceLock<Signaller>,
}

/// What became of a transaction at its commit.
enum Commit {
    Applied,
    ReadOnly,
    NodeDown,
}

/// The handle the test holds. The nodes stop accepting when it is dropped.
pub struct Cluster(Arc<Shared>);

impl Cluster {
    /// Starts both nodes, the first one as the primary.
    pub fn start(planned: Vec<Fault>) -> io::Result<Cluster> {
        let shared = Arc::new(Shared {
            nodes: [Node::reserve()?, Node::reserve()?],
            state: Mutex::new(State {
                roles: [Role::Primary, Role::Standby],
                refuse_logins: [0; 2],
                accepting: [None, None],
                ledger: SEED_ROWS.to_vec(),
                events: Vec::new(),
                planned: planned.into(),
                since_fault: 0,
                fired: Vec::new(),
                logins: 0,
                trace: Vec::new(),
                harness_errors: Vec::new(),
            }),
            released: watch::Sender::new(false),
            connections: watch::Sender::new(0),
            signaller: OnceLock::new(),
        });
        start_node(&shared, 0)?;
        start_node(&shared, 1)?;
        Ok(Cluster(shared))
    }

    pub fn ports(&self) -> [u16; 2] {
        [
            self.0.nodes[0].address.port(),
            self.0.nodes[1].address.port(),
        ]
    }

    /// Names the proxy that `Term` and `Usr2` are sent to.
    pub fn attach(&self, signaller: Signaller) {
        if self.0.signaller.set(signaller).is_err() {
            self.harness_error("a second proxy was attached".to_string());
        }
    }

    /// Adds a line to the trace, in order with the events.
    pub fn note(&self, line: String) {
        self.0.lock().trace.push(line);
    }

    /// Reports a failure of the test itself, which is never a finding.
    pub fn harness_error(&self, text: String) {
        self.0.lock().harness_errors.push(text);
    }

    pub fn events(&self) -> Vec<Event> {
        self.0.lock().events.clone()
    }

    pub fn fired(&self) -> Vec<Kind> {
        self.0.lock().fired.clone()
    }

    pub fn ledger(&self) -> Vec<u32> {
        self.0.lock().ledger.clone()
    }

    pub fn trace(&self) -> Vec<String> {
        self.0.lock().trace.clone()
    }

    pub fn harness_errors(&self) -> Vec<String> {
        self.0.lock().harness_errors.clone()
    }

    /// Waits until the client's messages so far cause no further event.
    pub async fn settle(&self) {
        let mut seen = self.0.lock().events.len();
        loop {
            tokio::time::sleep(QUIET).await;
            let now = self.0.lock().events.len();
            if now == seen {
                return;
            }
            seen = now;
        }
    }

    /// Withdraws the signals that have not struck yet. After this, `fired`
    /// tells for good whether the proxy was told to stop.
    pub fn withdraw_signals(&self) {
        self.0
            .lock()
            .planned
            .retain(|fault| !fault.kind.is_signal());
    }

    /// Ends the run: no fault strikes any more, and stalled connections carry
    /// out what they have received. False if a connection outlives `limit`.
    pub async fn finish(&self, limit: Duration) -> bool {
        self.0.lock().planned.clear();
        self.0.released.send_replace(true);
        let mut connections = self.0.connections.subscribe();
        timeout(limit, until(&mut connections, |open| *open == 0))
            .await
            .is_ok()
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.0.released.send_replace(true);
        let mut state = self.0.lock();
        for task in state.accepting.iter_mut().filter_map(Option::take) {
            task.abort();
        }
    }
}

impl Node {
    fn reserve() -> io::Result<Node> {
        let port = reusable_socket(SocketAddr::from(([127, 0, 0, 1], 0)))?;
        let address = port
            .local_addr()?
            .as_socket()
            .ok_or_else(|| io::Error::other("no TCP address"))?;
        Ok(Node {
            address,
            _port: port,
            crashes: watch::Sender::new(0),
        })
    }
}

/// A socket bound to `address`, which others of its kind may share.
fn reusable_socket(address: SocketAddr) -> io::Result<Socket> {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None)?;
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    Ok(socket)
}

/// Lets `node` accept connections, unless it does already.
fn start_node(shared: &Arc<Shared>, node: usize) -> io::Result<()> {
    let mut state = shared.lock();
    if state.accepting[node].is_some() {
        return Ok(());
    }
    let socket = reusable_socket(shared.nodes[node].address)?;
    socket.listen(BACKLOG)?;
    let listener = TcpListener::from_std(socket.into())?;
    let born = *shared.nodes[node].crashes.borrow();
    let task = tokio::spawn(accept(Arc::clone(shared), node, born, listener));
    state.accepting[node] = Some(task);
    Ok(())
}

async fn accept(shared: Arc<Shared>, node: usize, born: u64, listener: TcpListener) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => spawn_connection(&shared, node, born, stream),
            Err(e) => {
                let text = format!("node {} cannot accept: {e}", node_name(node));
                shared.lock().harness_errors.push(text);
                return;
            }
        }
    }
}

fn spawn_connection(shared: &Arc<Shared>, node: usize, born: u64, stream: TcpStream) {
    shared.connections.send_modify(|open| *open += 1);
    let registered = Registered(Arc::clone(shared));
    let connection = Connection {
        shared: Arc::clone(shared),
        node,
        born,
        crashes: shared.nodes[node].crashes.subscribe(),
        stream,
        name: String::new(),
        work: Work::default(),
        statements: HashMap::new(),
        unsent: Vec::new(),
        skipping: false,
    };
    tokio::spawn(async move {
        connection.serve().await;
        drop(registered);
    });
}

/// Counts a connection as long as its task lives.
struct Registered(Arc<Shared>);

impl Drop for Registered {
    fn drop(&mut self) {
        self.0.connections.send_modify(|open| *open -= 1);
    }
}

fn node_name(node: usize) -> char {
    if node == 0 {
        'A'
    } else {
        'B'
    }
}

/// Waits until the watched value is as wanted (or can no longer change).
async fn until<T>(watched: &mut watch::Receiver<T>, wanted: impl FnMut(&T) -> bool) {
    let _ = watched.wait_for(wanted).await;
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_dead(&self, node: usize, born: u64) -> bool {
        *self.nodes[node].crashes.borrow() != born
    }

    /// Records an event and returns the fault that waits for it.
    fn record(&self, connection: &Connection, label: String) -> Result<Option<Fault>, End> {
        let mut guard = self.lock();
        let state = &mut *guard;
        if self.is_dead(connection.node, connection.born) {
            return Err(End::Fault { reset: false });
        }
        let nth = 1 + state.events.iter().filter(|e| e.label == label).count();
        let index = state.events.len();
        let event = Event { label, nth };
        state
            .trace
            .push(format!("{:<8} #{index} {event}", connection.name));
        let since_fault = state.since_fault;
        state.since_fault += 1;
        let due = state
            .planned
            .front()
            .is_some_and(|fault| fault.point.is_met(index, &event, since_fault));
        state.events.push(event);
        if !due {
            return Ok(None);
        }
        let fault = state.planned.pop_front();
        if let Some(fault) = &fault {
            state.since_fault = 0;
            state.fired.push(fault.kind);
            let how = if fault.reset { " with a reset" } else { "" };
            let name = fault.kind.name();
            state
                .trace
                .push(format!("fault    {name}{how} after #{index}"));
        }
        Ok(fault)
    }

    /// Makes the ids of a transaction durable, all or none.
    fn apply(&self, node: usize, born: u64, ids: &[u32]) -> Commit {
        let mut state = self.lock();
        if self.is_dead(node, born) {
            Commit::NodeDown
        } else if state.roles[node] == Role::Primary {
            state.ledger.extend_from_slice(ids);
            Commit::Applied
        } else {
            Commit::ReadOnly
        }
    }
}

/// Kills `node` with all its connections. Its peer is up before that.
async fn crash(shared: &Arc<Shared>, node: usize, kind: Kind) -> io::Result<()> {
    let peer = 1 - node;
    let accepting = {
        let mut state = shared.lock();
        if state.roles[peer] != Role::Primary {
            state.roles[peer] = match kind {
                Kind::CrashLate => Role::Promoting,
                _ => Role::Primary,
            };
        }
        if kind == Kind::CrashRefuse {
            state.refuse_logins[peer] = 1;
        }
        state.roles[node] = Role::Standby;
        state.accepting[node].take()
    };
    start_node(shared, peer)?;
    // Nothing may be accepted once the crash is visible to a connection.
    if let Some(task) = accepting {
        task.abort();
        let _ = task.await;
    }
    let _state = shared.lock();
    shared.nodes[node].crashes.send_modify(|count| *count += 1);
    Ok(())
}

// ---- one server connection -------------------------------------------------

/// Why a connection ends.
enum End {
    /// The proxy closed it.
    Peer,
    /// A fault, or the death of the node.
    Fault { reset: bool },
}

/// Why a statement did not complete.
enum Stop {
    /// It is answered with an ErrorResponse.
    Refused(&'static str, &'static str),
    /// The connection is over.
    End(End),
}

impl From<End> for Stop {
    fn from(end: End) -> Stop {
        Stop::End(end)
    }
}

const ABORTED: Stop = Stop::Refused("25P02", "current transaction is aborted");
const NO_TRANSACTION: Stop = Stop::Refused("25P01", "no transaction is in progress");
const READ_ONLY: Stop = Stop::Refused("25006", "cannot write in a read-only transaction");
const NO_SAVEPOINT: Stop = Stop::Refused("3B001", "savepoint does not exist");
const NO_CURSOR: Stop = Stop::Refused("34000", "cursor does not exist");
const NO_STATEMENT: Stop = Stop::Refused("26000", "prepared statement does not exist");
const MALFORMED: Stop = Stop::Refused("08P01", "malformed message");

#[derive(Clone, Debug, PartialEq, Eq)]
enum Statement {
    Begin,
    Commit,
    Rollback,
    Savepoint(String),
    RollbackTo(String),
    Release(String),
    Insert(Vec<u32>),
    InsertParameter,
    Select,
    DivideByZero,
    Declare(String),
    Fetch(usize, String),
    CloseCursor(String),
    CopyIn,
    CopyOut,
    /// `SET`, `RESET`, `DISCARD ALL` or `DEALLOCATE ALL`, by its tag.
    Setting(&'static str),
}

impl Statement {
    /// `None` for a text outside the subset.
    fn parse(sql: &str) -> Option<Statement> {
        let words: Vec<&str> = sql.split_whitespace().collect();
        Some(match words.as_slice() {
            ["BEGIN"] => Statement::Begin,
            ["COMMIT"] => Statement::Commit,
            ["ROLLBACK"] => Statement::Rollback,
            ["SAVEPOINT", name] => Statement::Savepoint(name.to_string()),
            ["ROLLBACK", "TO", name] => Statement::RollbackTo(name.to_string()),
            ["RELEASE", name] => Statement::Release(name.to_string()),
            ["INSERT", "INTO", "ledger", "VALUES", "($1)"] => Statement::InsertParameter,
            ["INSERT", "INTO", "ledger", "VALUES", rows @ ..] if !rows.is_empty() => {
                let ids = rows
                    .iter()
                    .map(|row| row.trim_matches(['(', ')', ',']).parse().ok())
                    .collect::<Option<Vec<u32>>>()?;
                Statement::Insert(ids)
            }
            ["SELECT", "id", "FROM", "ledger"] => Statement::Select,
            ["SELECT", "1/0"] => Statement::DivideByZero,
            ["DECLARE", name, "CURSOR", "FOR", "SELECT", "id", "FROM", "ledger"] => {
                Statement::Declare(name.to_string())
            }
            ["FETCH", count, "FROM", name] => {
                Statement::Fetch(count.parse().ok()?, name.to_string())
            }
            ["CLOSE", name] => Statement::CloseCursor(name.to_string()),
            ["COPY", "ledger", "FROM", "STDIN"] => Statement::CopyIn,
            ["COPY", "ledger", "TO", "STDOUT"] => Statement::CopyOut,
            ["SET", ..] => Statement::Setting("SET"),
            ["RESET", ..] => Statement::Setting("RESET"),
            ["DISCARD", "ALL"] => Statement::Setting("DISCARD ALL"),
            ["DEALLOCATE", "ALL"] => Statement::Setting("DEALLOCATE ALL"),
            _ => return None,
        })
    }

    /// Whether a failed transaction still accepts it.
    fn ends_failure(&self) -> bool {
        matches!(
            self,
            Statement::Commit | Statement::Rollback | Statement::RollbackTo(_)
        )
    }

    fn returns_rows(&self) -> bool {
        matches!(self, Statement::Select | Statement::Fetch(..))
    }
}

struct Portal {
    statement: Statement,
    params: Vec<u32>,
    /// The rows not sent yet, once it has run.
    rows: Option<VecDeque<u32>>,
}

/// Everything that ends with the transaction.
#[derive(Default)]
struct Work {
    block: Block,
    /// Written, not committed.
    pending: Vec<u32>,
    /// Each savepoint with the number of ids written before it.
    savepoints: Vec<(String, usize)>,
    cursors: HashMap<String, VecDeque<u32>>,
    portals: HashMap<String, Portal>,
}

struct Answer {
    rows: Option<Vec<u32>>,
    tag: String,
}

struct Connection {
    shared: Arc<Shared>,
    node: usize,
    born: u64,
    crashes: watch::Receiver<u64>,
    stream: TcpStream,
    /// Node and login number, for the trace.
    name: String,
    work: Work,
    statements: HashMap<String, Statement>,
    /// Extended-protocol replies held back until a Sync, Flush or error,
    /// each with its event label.
    unsent: Vec<(Vec<u8>, String)>,
    /// After an error in an extended cycle: everything is ignored up to Sync.
    skipping: bool,
}

impl Connection {
    async fn serve(mut self) {
        let end = match self.log_in().await {
            Ok(()) => self.answer_requests().await,
            Err(end) => end,
        };
        match end {
            End::Peer => {}
            End::Fault { reset: true } => {
                // Dropping the socket now sends a reset.
                let _ = SockRef::from(&self.stream).set_linger(Some(Duration::ZERO));
            }
            End::Fault { reset: false } => {
                let _ = self.stream.shutdown().await;
                let mut ignored = [0u8; 4096];
                let to_the_end =
                    async { while matches!(self.stream.read(&mut ignored).await, Ok(1..)) {} };
                let _ = timeout(CLOSE_LIMIT, to_the_end).await;
            }
        }
    }

    // ---- login: not an event, a health probe looks the same ----

    async fn log_in(&mut self) -> Result<(), End> {
        let _ = self.stream.set_nodelay(true);
        loop {
            let born = self.born;
            let startup = tokio::select! {
                biased;
                () = until(&mut self.crashes, |now| *now != born) => {
                    return Err(End::Fault { reset: false });
                }
                startup = wire::read_startup(&mut self.stream) => startup,
            };
            match startup {
                Ok(Some((SSL_REQUEST | GSS_REQUEST, _))) => self.write(b"N").await,
                // A stalled statement goes on, as one that is past its last
                // check for a cancel does.
                Ok(Some((wire::CANCEL_REQUEST, _))) | Ok(None) | Err(_) => return Err(End::Peer),
                Ok(Some(_)) => break,
            }
        }
        let Some((standby, login)) = self.admit() else {
            let refusal = wire::error("FATAL", "57P03", "the database system is starting up");
            self.write(&refusal).await;
            return Err(End::Fault { reset: false });
        };
        let mut greeting = wire::auth_ok();
        greeting.extend(wire::parameter_status("server_version", "16.0"));
        greeting.extend(wire::parameter_status("client_encoding", "UTF8"));
        let standby = if standby { "on" } else { "off" };
        greeting.extend(wire::parameter_status("in_hot_standby", standby));
        greeting.extend(wire::key_data(login, login));
        greeting.extend(wire::ready(Block::Idle.status()));
        self.write(&greeting).await;
        Ok(())
    }

    /// Whether the node is a standby at this login, and the login's number.
    /// `None` when the node refuses it.
    fn admit(&mut self) -> Option<(bool, u32)> {
        let mut guard = self.shared.lock();
        let state = &mut *guard;
        let node = node_name(self.node);
        if state.refuse_logins[self.node] > 0 {
            state.refuse_logins[self.node] -= 1;
            state.trace.push(format!("{node:<8} refuses a login"));
            return None;
        }
        state.logins += 1;
        self.name = format!("{node}/{}", state.logins);
        let role = state.roles[self.node];
        if role == Role::Promoting {
            state.roles[self.node] = Role::Primary;
        }
        let standby = role != Role::Primary;
        let mode = if standby { "standby" } else { "primary" };
        state
            .trace
            .push(format!("{:<8} logs in, reports {mode}", self.name));
        Some((standby, state.logins))
    }

    // ---- events ----

    /// Records an event and lets the fault planned for it happen.
    async fn event(&mut self, label: String) -> Result<(), End> {
        let shared = Arc::clone(&self.shared);
        let Some(fault) = shared.record(self, label)? else {
            return Ok(());
        };
        let done = match fault.kind {
            Kind::Crash | Kind::CrashLate | Kind::CrashRefuse => {
                if let Err(e) = crash(&shared, self.node, fault.kind).await {
                    let text = format!("the peer cannot start: {e}");
                    shared.lock().harness_errors.push(text);
                }
                return Err(End::Fault { reset: fault.reset });
            }
            Kind::Drop => return Err(End::Fault { reset: fault.reset }),
            Kind::Stall => return self.stall().await,
            Kind::Demote => {
                {
                    let mut state = shared.lock();
                    state.roles[self.node] = Role::Standby;
                    state.roles[1 - self.node] = Role::Primary;
                }
                start_node(&shared, 1 - self.node).map_err(|e| e.to_string())
            }
            Kind::Term | Kind::Usr2 => match shared.signaller.get() {
                Some(signaller) => signaller.send(fault.kind).await,
                None => Err("there is no proxy to signal".to_string()),
            },
        };
        if let Err(e) = done {
            let text = format!("{} failed: {e}", fault.kind.name());
            shared.lock().harness_errors.push(text);
        }
        Ok(())
    }

    async fn stall(&mut self) -> Result<(), End> {
        let mut released = self.shared.released.subscribe();
        let born = self.born;
        tokio::select! {
            () = until(&mut released, |released| *released) => Ok(()),
            () = until(&mut self.crashes, |now| *now != born) => {
                Err(End::Fault { reset: false })
            }
        }
    }

    // ---- input and output ----

    async fn receive(&mut self) -> Result<(u8, Vec<u8>), End> {
        let born = self.born;
        tokio::select! {
            biased;
            () = until(&mut self.crashes, |now| *now != born) => {
                Err(End::Fault { reset: false })
            }
            frame = wire::read_frame(&mut self.stream) => match frame {
                Ok(Some(frame)) => Ok(frame),
                Ok(None) | Err(_) => Err(End::Peer),
            },
        }
    }

    /// Like a server process, a connection carries out what it has received
    /// even when nobody reads its answer any more. The next read ends it.
    async fn write(&mut self, bytes: &[u8]) {
        let _ = self.stream.write_all(bytes).await;
    }

    async fn send(&mut self, frame: Vec<u8>, label: String) -> Result<(), End> {
        self.write(&frame).await;
        self.event(format!("sent:{label}")).await
    }

    async fn send_held(&mut self) -> Result<(), End> {
        for (frame, label) in std::mem::take(&mut self.unsent) {
            self.send(frame, label).await?;
        }
        Ok(())
    }

    fn hold(&mut self, frame: Vec<u8>, label: impl Into<String>) {
        self.unsent.push((frame, label.into()));
    }

    /// Answers with an ErrorResponse, which also fails the transaction.
    async fn refuse(&mut self, stop: Stop, word: &str) -> Result<(), End> {
        let (code, message) = match stop {
            Stop::Refused(code, message) => (code, message),
            Stop::End(end) => return Err(end),
        };
        match self.work.block {
            Block::Idle => self.work = Work::default(),
            Block::Open | Block::Failed => self.work.block = Block::Failed,
        }
        self.send_held().await?;
        let frame = wire::error("ERROR", code, message);
        self.send(frame, format!("E:{word}")).await
    }

    fn understand(&self, sql: &str) -> Result<Statement, Stop> {
        Statement::parse(sql).ok_or_else(|| {
            let text = format!("the model does not know this statement: {sql}");
            self.shared.lock().harness_errors.push(text);
            Stop::Refused("42601", "syntax error")
        })
    }

    // ---- requests ----

    /// Returns only when the connection is over.
    async fn answer_requests(&mut self) -> End {
        loop {
            let answered = match self.receive().await {
                Err(end) => Err(end),
                Ok((b'X', _)) => Err(End::Peer),
                Ok((b'Q', body)) => {
                    let sql = Fields(&body).text().unwrap_or("");
                    self.simple_query(sql).await
                }
                Ok((tag, body)) => self.extended_message(tag, &body).await,
            };
            if let Err(end) = answered {
                return end;
            }
        }
    }

    async fn simple_query(&mut self, sql: &str) -> Result<(), End> {
        let mut word = first_word(sql).to_string();
        self.event(format!("recv:Q:{word}")).await?;
        if self.skipping {
            return Ok(());
        }
        let statements: Vec<&str> = sql
            .split(';')
            .map(str::trim)
            .filter(|statement| !statement.is_empty())
            .collect();
        for (at, statement) in statements.iter().enumerate() {
            word = first_word(statement).to_string();
            let last = at + 1 == statements.len();
            if let Err(stop) = self.simple_statement(statement, last).await {
                self.refuse(stop, &word).await?;
                break;
            }
        }
        let frame = wire::ready(self.work.block.status());
        self.send(frame, format!("Z:{word}")).await
    }

    async fn simple_statement(&mut self, sql: &str, last: bool) -> Result<(), Stop> {
        let word = first_word(sql);
        let statement = self.understand(sql)?;
        let answer = self.run(&statement, &[]).await?;
        if let Some(rows) = answer.rows {
            self.send(wire::row_description(), format!("T:{word}"))
                .await?;
            for id in rows {
                self.send(wire::data_row(id), format!("D:{word}")).await?;
            }
        }
        // PostgreSQL commits the last statement of a query before it reports
        // the statement complete; the ones before it commit with the last.
        if last && self.work.block == Block::Idle {
            self.commit(word).await?;
        }
        let frame = wire::complete(&answer.tag);
        Ok(self.send(frame, format!("C:{word}")).await?)
    }

    async fn extended_message(&mut self, tag: u8, body: &[u8]) -> Result<(), End> {
        let letter = tag as char;
        let mut word = letter.to_string();
        if tag == b'P' {
            let mut fields = Fields(body);
            let text = fields.text().and_then(|_name| fields.text()).unwrap_or("");
            word = first_word(text).to_string();
            self.event(format!("recv:P:{word}")).await?;
        } else {
            self.event(format!("recv:{letter}")).await?;
        }
        match tag {
            b'S' => {
                self.skipping = false;
                if self.work.block == Block::Idle {
                    self.commit("SYNC").await?;
                }
                self.send_held().await?;
                let frame = wire::ready(self.work.block.status());
                return self.send(frame, "Z:SYNC".to_string()).await;
            }
            b'H' => return self.send_held().await,
            // Left over from a COPY that failed: ignored, as by PostgreSQL.
            b'd' | b'c' | b'f' => return Ok(()),
            _ if self.skipping => return Ok(()),
            _ => {}
        }
        if let Err(stop) = self.extended_step(tag, body).await {
            self.refuse(stop, &word).await?;
            self.skipping = true;
        }
        Ok(())
    }

    async fn extended_step(&mut self, tag: u8, body: &[u8]) -> Result<(), Stop> {
        let mut fields = Fields(body);
        match tag {
            b'P' => {
                let name = fields.text().ok_or(MALFORMED)?.to_string();
                let statement = self.understand(fields.text().ok_or(MALFORMED)?)?;
                self.check_not_failed(&statement)?;
                if !name.is_empty() && self.statements.contains_key(&name) {
                    return Err(Stop::Refused("42P05", "prepared statement already exists"));
                }
                self.statements.insert(name, statement);
                self.hold(wire::mark(b'1'), "1");
            }
            b'B' => {
                let portal = fields.text().ok_or(MALFORMED)?.to_string();
                let name = fields.text().ok_or(MALFORMED)?;
                let statement = self.statements.get(name).ok_or(NO_STATEMENT)?.clone();
                self.check_not_failed(&statement)?;
                for _ in 0..fields.int2().ok_or(MALFORMED)? {
                    // Parameter formats: the scripts only send text.
                    fields.int2().ok_or(MALFORMED)?;
                }
                let count = fields.int2().ok_or(MALFORMED)?;
                let params = (0..count)
                    .map(|_| fields.id())
                    .collect::<Option<Vec<u32>>>()
                    .ok_or(MALFORMED)?;
                let bound = Portal {
                    statement,
                    params,
                    rows: None,
                };
                self.work.portals.insert(portal, bound);
                self.hold(wire::mark(b'2'), "2");
            }
            b'D' => {
                if fields.byte() != Some(b'P') {
                    let text = "the model describes portals only".to_string();
                    self.shared.lock().harness_errors.push(text);
                    return Err(MALFORMED);
                }
                let name = fields.text().ok_or(MALFORMED)?;
                let portal = self.work.portals.get(name).ok_or(NO_CURSOR)?;
                if portal.statement.returns_rows() {
                    self.hold(wire::row_description(), "T");
                } else {
                    self.hold(wire::mark(b'n'), "n");
                }
            }
            b'E' => {
                let name = fields.text().ok_or(MALFORMED)?;
                let max_rows = fields.int4().ok_or(MALFORMED)?;
                self.execute(name, max_rows as usize).await?;
            }
            b'C' => {
                let of_statement = fields.byte() == Some(b'S');
                let name = fields.text().ok_or(MALFORMED)?;
                if of_statement {
                    self.statements.remove(name);
                } else {
                    self.work.portals.remove(name);
                }
                self.hold(wire::mark(b'3'), "3");
            }
            other => {
                let text = format!("the model does not know message {:?}", other as char);
                self.shared.lock().harness_errors.push(text);
                return Err(MALFORMED);
            }
        }
        Ok(())
    }

    async fn execute(&mut self, name: &str, max_rows: usize) -> Result<(), Stop> {
        let mut portal = self.work.portals.remove(name).ok_or(NO_CURSOR)?;
        let mut tag = String::new();
        if portal.rows.is_none() {
            let answer = self.run(&portal.statement, &portal.params).await?;
            portal.rows = answer.rows.map(VecDeque::from);
            tag = answer.tag;
        }
        let Some(rows) = &mut portal.rows else {
            let word = first_word(&tag).to_string();
            self.hold(wire::complete(&tag), format!("C:{word}"));
            return Ok(());
        };
        let limit = if max_rows == 0 { rows.len() } else { max_rows };
        let sent = limit.min(rows.len());
        for id in rows.drain(..sent) {
            self.unsent.push((wire::data_row(id), "D".to_string()));
        }
        if max_rows > 0 && sent == max_rows {
            // Whether more rows follow is only known to the next Execute.
            self.hold(wire::mark(b's'), "s");
        } else {
            self.hold(wire::complete(&format!("SELECT {sent}")), "C:SELECT");
        }
        self.work.portals.insert(name.to_string(), portal);
        Ok(())
    }

    // ---- statements ----

    fn check_not_failed(&self, statement: &Statement) -> Result<(), Stop> {
        if self.work.block == Block::Failed && !statement.ends_failure() {
            return Err(ABORTED);
        }
        Ok(())
    }

    /// Runs one statement up to, but not including, its implicit commit.
    async fn run(&mut self, statement: &Statement, params: &[u32]) -> Result<Answer, Stop> {
        self.check_not_failed(statement)?;
        let block = self.work.block;
        let mut rows = None;
        let tag = match statement {
            Statement::Begin => {
                self.work.block = Block::Open;
                "BEGIN".to_string()
            }
            Statement::Commit if block == Block::Failed => {
                self.work = Work::default();
                "ROLLBACK".to_string()
            }
            Statement::Commit => {
                self.commit("COMMIT").await?;
                "COMMIT".to_string()
            }
            Statement::Rollback => {
                self.work = Work::default();
                "ROLLBACK".to_string()
            }
            Statement::Savepoint(name) => {
                if block == Block::Idle {
                    return Err(NO_TRANSACTION);
                }
                let written = self.work.pending.len();
                self.work.savepoints.push((name.clone(), written));
                "SAVEPOINT".to_string()
            }
            Statement::RollbackTo(name) => {
                let at = self.savepoint(name)?;
                let written = self.work.savepoints[at].1;
                self.work.pending.truncate(written);
                self.work.savepoints.truncate(at + 1);
                self.work.block = Block::Open;
                "ROLLBACK".to_string()
            }
            Statement::Release(name) => {
                let at = self.savepoint(name)?;
                self.work.savepoints.truncate(at);
                "RELEASE".to_string()
            }
            Statement::Insert(ids) => {
                self.write_rows(ids)?;
                format!("INSERT 0 {}", ids.len())
            }
            Statement::InsertParameter => {
                self.write_rows(params)?;
                format!("INSERT 0 {}", params.len())
            }
            Statement::Select => {
                let found = self.visible_rows();
                let tag = format!("SELECT {}", found.len());
                rows = Some(found);
                tag
            }
            Statement::DivideByZero => return Err(Stop::Refused("22012", "division by zero")),
            Statement::Declare(name) => {
                if block == Block::Idle {
                    return Err(NO_TRANSACTION);
                }
                let found = self.visible_rows().into();
                self.work.cursors.insert(name.clone(), found);
                "DECLARE CURSOR".to_string()
            }
            Statement::Fetch(count, name) => {
                let cursor = self.work.cursors.get_mut(name).ok_or(NO_CURSOR)?;
                let found: Vec<u32> = cursor.drain(..cursor.len().min(*count)).collect();
                let tag = format!("FETCH {}", found.len());
                rows = Some(found);
                tag
            }
            Statement::CloseCursor(name) => {
                self.work.cursors.remove(name).ok_or(NO_CURSOR)?;
                "CLOSE CURSOR".to_string()
            }
            Statement::CopyIn => {
                self.check_writable()?;
                let ids = self.copy_in().await?;
                self.write_rows(&ids)?;
                format!("COPY {}", ids.len())
            }
            Statement::CopyOut => {
                let found = self.visible_rows();
                self.send(wire::copy_response(b'H'), "H".to_string())
                    .await?;
                for id in &found {
                    self.send(wire::copy_data(&[*id]), "d".to_string()).await?;
                }
                self.send(wire::copy_done(), "c".to_string()).await?;
                format!("COPY {}", found.len())
            }
            Statement::Setting(tag) => {
                if tag.ends_with("ALL") {
                    self.statements.clear();
                }
                tag.to_string()
            }
        };
        Ok(Answer { rows, tag })
    }

    /// The rows of a COPY FROM STDIN, after its CopyDone.
    async fn copy_in(&mut self) -> Result<Vec<u32>, Stop> {
        self.send_held().await?;
        self.send(wire::copy_response(b'G'), "G".to_string())
            .await?;
        let mut ids = Vec::new();
        loop {
            let (tag, body) = self.receive().await?;
            if tag == b'X' {
                return Err(End::Peer.into());
            }
            self.event(format!("recv:{}", tag as char)).await?;
            match tag {
                b'd' => ids.extend(wire::copied_ids(&body).ok_or(MALFORMED)?),
                b'c' => return Ok(ids),
                b'f' => return Err(Stop::Refused("57014", "COPY from stdin failed")),
                // A Sync or Flush inside a COPY is ignored, as by PostgreSQL.
                b'S' | b'H' => {}
                _ => return Err(MALFORMED),
            }
        }
    }

    /// Commits, before anything says so. A server that lost its role to its
    /// peer cannot, and ends the session.
    async fn commit(&mut self, word: &str) -> Result<(), End> {
        let ids = std::mem::take(&mut self.work).pending;
        if ids.is_empty() {
            return Ok(());
        }
        match self.shared.apply(self.node, self.born, &ids) {
            Commit::Applied => self.event(format!("applied:{word}")).await,
            Commit::NodeDown => Err(End::Fault { reset: false }),
            Commit::ReadOnly => {
                self.send_held().await?;
                let text = "terminating connection: no longer the primary";
                let frame = wire::error("FATAL", "57P01", text);
                self.send(frame, format!("E:{word}")).await?;
                Err(End::Fault { reset: false })
            }
        }
    }

    fn check_writable(&self) -> Result<(), Stop> {
        if self.shared.lock().roles[self.node] == Role::Primary {
            return Ok(());
        }
        Err(READ_ONLY)
    }

    fn write_rows(&mut self, ids: &[u32]) -> Result<(), Stop> {
        self.check_writable()?;
        self.work.pending.extend_from_slice(ids);
        Ok(())
    }

    /// Committed rows and the transaction's own.
    fn visible_rows(&self) -> Vec<u32> {
        let mut rows = self.shared.lock().ledger.clone();
        rows.extend_from_slice(&self.work.pending);
        rows
    }

    /// The position of the newest savepoint with this name.
    fn savepoint(&self, name: &str) -> Result<usize, Stop> {
        if self.work.block == Block::Idle {
            return Err(NO_TRANSACTION);
        }
        let mut savepoints = self.work.savepoints.iter();
        savepoints.rposition(|(n, _)| n == name).ok_or(NO_SAVEPOINT)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sql_subset_is_told_from_everything_else() {
        let two = Statement::parse("INSERT INTO ledger VALUES (1), (2)");
        assert_eq!(two, Some(Statement::Insert(vec![1, 2])));
        let bound = Statement::parse("INSERT INTO ledger VALUES ($1)");
        assert_eq!(bound, Some(Statement::InsertParameter));
        let back = Statement::parse("ROLLBACK TO a");
        assert_eq!(back, Some(Statement::RollbackTo("a".to_string())));
        assert_eq!(Statement::parse("INSERT INTO ledger VALUES (x)"), None);
        assert_eq!(Statement::parse("SELECT now()"), None);
    }

    #[test]
    fn a_point_survives_its_own_text_form() {
        for point in [
            Point::Index(17),
            Point::Label("sent:Z:COMMIT".to_string(), 2),
        ] {
            assert_eq!(Point::parse(&point.to_string()), Some(point));
        }
        assert_eq!(Point::parse("applied:COMMIT"), None);
        for kind in Kind::ALL {
            assert_eq!(Kind::named(kind.name()), Some(kind));
        }
    }

    #[test]
    fn a_relative_point_counts_from_the_fault_before_it() {
        let event = Event {
            label: "recv:S".to_string(),
            nth: 1,
        };
        assert!(Point::After(3).is_met(20, &event, 3));
        assert!(!Point::After(3).is_met(3, &event, 0));
    }
}
