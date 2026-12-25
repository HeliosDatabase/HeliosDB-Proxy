//! A blocking PostgreSQL client with the simple and the extended protocol and
//! `COPY`.
//!
//! The battery compares what a client sees, down to the command tag, the type
//! of a column and the transaction status, and a driver hides these. It logs
//! in without a password only: the proxy hands the login of its client on to
//! every shard, so all servers of a run need `trust` for that user.

use std::fmt::Write as _;
use std::io::{self, Read, Write as _};
use std::net::TcpStream;
use std::time::Duration;

/// How long a client waits for the next bytes of an answer. Longer than every
/// wait of the proxy with its default settings (5 s for a shard).
const ANSWER_WAIT: Duration = Duration::from_secs(15);
/// Read size of a connection.
const CHUNK_BYTES: usize = 16 * 1024;
/// Rows of one result printed in a failure.
const SHOWN_ROWS: usize = 20;
/// Version 3.0 of the protocol, in the first packet.
const PROTOCOL: i32 = 196_608;
/// Type of a `text` value.
pub const TEXT: u32 = 25;
/// Type of an `int4` value.
pub const INT4: u32 = 23;
/// Type of an `int8` value.
pub const INT8: u32 = 20;
/// Type of a `uuid` value.
pub const UUID: u32 = 2950;

/// The length of the message at the start of `bytes`, header included, once
/// all of it is there.
pub fn split_frame(bytes: &[u8]) -> Option<usize> {
    let length: [u8; 4] = bytes.get(1..5)?.try_into().ok()?;
    let total = 1 + (u32::from_be_bytes(length) as usize).max(4);
    (bytes.len() >= total).then_some(total)
}

/// [`split_frame`] for the first packet of a client, which has no type byte.
fn split_startup(bytes: &[u8]) -> Option<usize> {
    let length: [u8; 4] = bytes.get(..4)?.try_into().ok()?;
    let total = (u32::from_be_bytes(length) as usize).max(4);
    (bytes.len() >= total).then_some(total)
}

/// Cuts a stream of bytes into protocol messages.
pub struct Frames<R> {
    from: R,
    held: Vec<u8>,
    start: usize,
}

impl<R: Read> Frames<R> {
    pub fn new(from: R) -> Self {
        Self {
            from,
            held: Vec::new(),
            start: 0,
        }
    }

    /// The next message with its header; `None` at the end of the stream.
    pub fn message(&mut self) -> io::Result<Option<Vec<u8>>> {
        self.take(split_frame)
    }

    /// The first packet of a client; `None` at the end of the stream.
    pub fn startup(&mut self) -> io::Result<Option<Vec<u8>>> {
        self.take(split_startup)
    }

    fn take(&mut self, split: fn(&[u8]) -> Option<usize>) -> io::Result<Option<Vec<u8>>> {
        loop {
            if let Some(total) = split(&self.held[self.start..]) {
                let end = self.start + total;
                let message = self.held[self.start..end].to_vec();
                self.start = end;
                return Ok(Some(message));
            }
            self.held.drain(..self.start);
            self.start = 0;
            let mut chunk = [0u8; CHUNK_BYTES];
            match self.from.read(&mut chunk) {
                Ok(0) => return Ok(None),
                Ok(n) => self.held.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }
}

/// One bound value.
#[derive(Clone, Debug, PartialEq)]
pub struct Param {
    /// The type declared in `Parse`; 0 leaves it to the server.
    pub oid: u32,
    pub binary: bool,
    pub value: Option<Vec<u8>>,
}

impl Param {
    pub fn text(oid: u32, value: &str) -> Self {
        Self {
            oid,
            binary: false,
            value: Some(value.as_bytes().to_vec()),
        }
    }

    pub fn binary(oid: u32, value: &[u8]) -> Self {
        Self {
            oid,
            binary: true,
            value: Some(value.to_vec()),
        }
    }

    pub fn null() -> Self {
        Self {
            oid: 0,
            binary: false,
            value: None,
        }
    }

    fn show(&self) -> String {
        let kind = match self.oid {
            0 => String::new(),
            INT4 => "int4 ".to_string(),
            INT8 => "int8 ".to_string(),
            TEXT => "text ".to_string(),
            UUID => "uuid ".to_string(),
            oid => format!("type {oid} "),
        };
        let format = if self.binary { "binary " } else { "" };
        format!("{kind}{format}{}", show_value(self.value.as_deref()))
    }
}

/// How a statement is sent.
#[derive(Clone, Debug, PartialEq)]
pub enum Form {
    /// One `Query` message.
    Simple,
    /// `Parse`, `Bind`, `Describe`, `Execute`, `Sync` in one go. With
    /// `prepared`, a named statement that is described first and run in a
    /// second round.
    Extended {
        params: Vec<Param>,
        binary_results: bool,
        prepared: bool,
    },
    /// The unnamed statement run several times or several statements with one
    /// `Sync`. A text the session has just parsed is not parsed again.
    Batch(Vec<(String, Vec<Param>)>),
}

/// One request of a client.
#[derive(Clone, Debug, PartialEq)]
pub struct Stmt {
    /// Empty for [`Form::Batch`], which has its own texts.
    pub sql: String,
    pub form: Form,
    /// What the client sends when the server asks for `COPY` data.
    pub copy: Option<String>,
}

impl Stmt {
    pub fn simple(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            form: Form::Simple,
            copy: None,
        }
    }

    pub fn copy(sql: impl Into<String>, data: impl Into<String>) -> Self {
        Self {
            copy: Some(data.into()),
            ..Self::simple(sql)
        }
    }

    pub fn extended(sql: impl Into<String>, params: Vec<Param>, binary_results: bool) -> Self {
        Self {
            sql: sql.into(),
            form: Form::Extended {
                params,
                binary_results,
                prepared: false,
            },
            copy: None,
        }
    }

    pub fn batch(parts: Vec<(String, Vec<Param>)>) -> Self {
        Self {
            sql: String::new(),
            form: Form::Batch(parts),
            copy: None,
        }
    }

    /// Whether the request ends the open transaction, alone or among others.
    pub fn ends_transaction(&self) -> bool {
        fn ends(sql: &str) -> bool {
            sql.split(';').any(|part| {
                let mut words = part.split_whitespace();
                match words.next() {
                    Some("COMMIT") => true,
                    Some("ROLLBACK") => words.next() != Some("TO"),
                    _ => false,
                }
            })
        }
        match &self.form {
            Form::Batch(parts) => parts.iter().any(|(sql, _)| ends(sql)),
            _ => ends(&self.sql),
        }
    }

    pub fn show(&self) -> String {
        let bound = |params: &[Param]| {
            if params.is_empty() {
                return String::new();
            }
            let values: Vec<String> = params
                .iter()
                .enumerate()
                .map(|(i, p)| format!("${} = {}", i + 1, p.show()))
                .collect();
            format!("  [{}]", values.join(", "))
        };
        let mut out = match &self.form {
            Form::Simple => format!("simple    {}", self.sql),
            Form::Extended {
                params,
                binary_results,
                prepared,
            } => {
                let form = if *prepared { "prepared " } else { "extended " };
                let results = if *binary_results {
                    "  (binary results)"
                } else {
                    ""
                };
                format!("{form} {}{}{results}", self.sql, bound(params))
            }
            Form::Batch(parts) => {
                let parts: Vec<String> = parts
                    .iter()
                    .map(|(sql, params)| format!("{sql}{}", bound(params)))
                    .collect();
                format!("one batch {}", parts.join(" | "))
            }
        };
        if let Some(data) = &self.copy {
            let _ = write!(out, "  with the data {data:?}");
        }
        out
    }
}

/// One value of a row; `None` is `NULL`.
pub type Cell = Option<Vec<u8>>;

/// The answer to one statement of a request.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResultSet {
    /// Name and type of each column; empty if the statement returns no rows.
    pub columns: Vec<(String, u32)>,
    /// The lines of a `COPY ... TO STDOUT` are rows of one column.
    pub rows: Vec<Vec<Cell>>,
    pub tag: String,
}

/// The answer to one request.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Reply {
    pub results: Vec<ResultSet>,
    /// SQLSTATE and message.
    pub error: Option<(String, String)>,
    /// Transaction status at the end: `I`, `T` or `E`.
    pub status: u8,
    /// Types of the parameters, if the statement was described.
    pub param_oids: Vec<u32>,
    /// Whether the server wanted or sent `COPY` data.
    pub asked_copy: bool,
}

impl Reply {
    /// The rows of the first result as text.
    pub fn texts(&self) -> Vec<Vec<Option<String>>> {
        let text = |cell: &Cell| {
            cell.as_ref()
                .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        };
        self.results.first().map_or_else(Vec::new, |result| {
            result
                .rows
                .iter()
                .map(|row| row.iter().map(text).collect())
                .collect()
        })
    }

    pub fn show(&self) -> String {
        let mut out = String::new();
        for result in &self.results {
            let columns: Vec<String> = result
                .columns
                .iter()
                .map(|(name, oid)| format!("{name}:{oid}"))
                .collect();
            let _ = writeln!(
                out,
                "      {:?} columns [{}], {} rows",
                result.tag,
                columns.join(", "),
                result.rows.len()
            );
            for row in result.rows.iter().take(SHOWN_ROWS) {
                let _ = writeln!(out, "        {}", show_row(row));
            }
            if result.rows.len() > SHOWN_ROWS {
                let _ = writeln!(out, "        ...");
            }
        }
        if let Some((code, message)) = &self.error {
            let _ = writeln!(out, "      error {code}: {message}");
        }
        let _ = write!(out, "      status {}", char::from(self.status));
        out
    }
}

pub fn show_row(row: &[Cell]) -> String {
    let cells: Vec<String> = row.iter().map(|c| show_value(c.as_deref())).collect();
    format!("({})", cells.join(", "))
}

fn show_value(value: Option<&[u8]>) -> String {
    let Some(bytes) = value else {
        return "NULL".to_string();
    };
    match std::str::from_utf8(bytes) {
        Ok(text) if !text.chars().any(char::is_control) => format!("'{text}'"),
        _ => {
            let digits: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            format!("bytes {digits}")
        }
    }
}

/// Where and as whom a session logs in.
#[derive(Clone, Debug)]
pub struct Login {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub database: String,
}

/// One connection of a client.
pub struct Session {
    stream: TcpStream,
    answers: Frames<TcpStream>,
    /// Named statements prepared so far, for the next name.
    prepared: u32,
    /// The text of the unnamed statement, if a batch left one.
    unnamed: Option<String>,
}

impl Session {
    pub fn connect(login: &Login) -> Result<Self, String> {
        let at = format!("{}:{}", login.host, login.port);
        let open = || -> io::Result<(TcpStream, TcpStream)> {
            let stream = TcpStream::connect((login.host.as_str(), login.port))?;
            stream.set_nodelay(true)?;
            stream.set_read_timeout(Some(ANSWER_WAIT))?;
            stream.set_write_timeout(Some(ANSWER_WAIT))?;
            let answers = stream.try_clone()?;
            Ok((stream, answers))
        };
        let (stream, answers) = open().map_err(|e| format!("cannot connect to {at}: {e}"))?;
        let mut session = Self {
            stream,
            answers: Frames::new(answers),
            prepared: 0,
            unnamed: None,
        };
        let mut body = PROTOCOL.to_be_bytes().to_vec();
        for (name, value) in [
            ("user", login.user.as_str()),
            ("database", login.database.as_str()),
            ("application_name", "sharding_battery"),
        ] {
            put_text(&mut body, name);
            put_text(&mut body, value);
        }
        body.push(0);
        let mut packet = ((body.len() + 4) as u32).to_be_bytes().to_vec();
        packet.extend_from_slice(&body);
        session.send(&packet)?;
        session
            .log_in()
            .map_err(|e| format!("cannot log in to {at}: {e}"))?;
        Ok(session)
    }

    fn log_in(&mut self) -> Result<(), String> {
        loop {
            let message = self.next(None)?;
            let body = &message[5..];
            match message[0] {
                b'R' if body != [0, 0, 0, 0] => {
                    return Err("the server asks for a password; it has to trust the user".into())
                }
                b'E' => {
                    let (code, text) = read_error(body);
                    return Err(format!("{code} {text}"));
                }
                b'Z' => return Ok(()),
                _ => {}
            }
        }
    }

    /// Send one request and read its whole answer. `Err`: the connection is
    /// lost or did not answer in time, and the session cannot be used again.
    pub fn run(&mut self, stmt: &Stmt) -> Result<Reply, String> {
        match &stmt.form {
            Form::Simple => {
                self.unnamed = None;
                let mut body = Vec::with_capacity(stmt.sql.len() + 1);
                put_text(&mut body, &stmt.sql);
                self.send(&frame(b'Q', &body))?;
                Ok(self.collect(stmt.copy.as_deref(), &[])?.0)
            }
            Form::Extended {
                params,
                binary_results,
                prepared: false,
            } => {
                self.unnamed = None;
                let mut request = parse("", &stmt.sql, params);
                request.extend(bind("", params, *binary_results));
                request.extend(frame(b'D', b"P\0"));
                request.extend(execute());
                request.extend(frame(b'S', &[]));
                self.send(&request)?;
                Ok(self.collect(None, &[])?.0)
            }
            Form::Extended {
                params,
                binary_results,
                prepared: true,
            } => {
                self.prepared += 1;
                let name = format!("b{}", self.prepared);
                let mut request = parse(&name, &stmt.sql, params);
                request.extend(frame(b'D', format!("S{name}\0").as_bytes()));
                request.extend(frame(b'S', &[]));
                self.send(&request)?;
                let (first, columns) = self.collect(None, &[])?;
                if first.error.is_some() {
                    return Ok(first);
                }
                let mut request = bind(&name, params, *binary_results);
                request.extend(execute());
                request.extend(frame(b'S', &[]));
                self.send(&request)?;
                let (mut reply, _) = self.collect(None, &columns)?;
                reply.param_oids = first.param_oids;
                Ok(reply)
            }
            Form::Batch(parts) => {
                let mut request = Vec::new();
                for (sql, params) in parts {
                    if self.unnamed.as_ref() != Some(sql) {
                        request.extend(parse("", sql, params));
                        self.unnamed = Some(sql.clone());
                    }
                    request.extend(bind("", params, false));
                    request.extend(execute());
                }
                request.extend(frame(b'S', &[]));
                self.send(&request)?;
                let (reply, _) = self.collect(None, &[])?;
                if reply.error.is_some() {
                    self.unnamed = None;
                }
                Ok(reply)
            }
        }
    }

    /// Run `sql` as one simple query that has to succeed.
    pub fn simple(&mut self, sql: &str) -> Result<Reply, String> {
        let reply = self.run(&Stmt::simple(sql))?;
        match &reply.error {
            None => Ok(reply),
            Some((code, message)) => Err(format!("{code} {message} (after {sql})")),
        }
    }

    fn send(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.stream
            .write_all(bytes)
            .map_err(|e| format!("the connection is lost: {e}"))
    }

    /// The next message. `error` is what the server has said last.
    fn next(&mut self, error: Option<&(String, String)>) -> Result<Vec<u8>, String> {
        let why = match self.answers.message() {
            Ok(Some(message)) => return Ok(message),
            Ok(None) => "the connection was closed".to_string(),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                format!("no answer within {} s", ANSWER_WAIT.as_secs())
            }
            Err(e) => format!("the connection is lost: {e}"),
        };
        Err(match error {
            None => why,
            Some((code, message)) => format!("{why} after {code} {message}"),
        })
    }

    /// Read up to `ReadyForQuery`. `described`: the columns of a statement
    /// described in an earlier round. Also returns the columns of a statement
    /// that was described and not run.
    fn collect(
        &mut self,
        copy: Option<&str>,
        described: &[(String, u32)],
    ) -> Result<(Reply, Vec<(String, u32)>), String> {
        let mut reply = Reply::default();
        let mut columns = described.to_vec();
        let mut rows = Vec::new();
        loop {
            let message = self.next(reply.error.as_ref())?;
            let body = &message[5..];
            match message[0] {
                b'T' => columns = read_columns(body).ok_or("a malformed RowDescription")?,
                b'D' => rows.push(read_row(body).ok_or("a malformed DataRow")?),
                b'C' => reply.results.push(ResultSet {
                    columns: std::mem::take(&mut columns),
                    rows: std::mem::take(&mut rows),
                    tag: Body(body).text().ok_or("a malformed CommandComplete")?,
                }),
                b'I' => reply.results.push(ResultSet::default()),
                b'E' => {
                    columns.clear();
                    rows.clear();
                    reply.error = Some(read_error(body));
                }
                b'G' => {
                    reply.asked_copy = true;
                    let answer = match copy {
                        Some(data) => {
                            let mut answer = frame(b'd', data.as_bytes());
                            answer.extend(frame(b'c', &[]));
                            answer
                        }
                        None => frame(b'f', b"no data\0"),
                    };
                    self.send(&answer)?;
                }
                b'H' => reply.asked_copy = true,
                b'd' => rows.push(vec![Some(body.to_vec())]),
                b't' => {
                    reply.param_oids =
                        read_param_oids(body).ok_or("a malformed ParameterDescription")?;
                }
                b'Z' => {
                    reply.status = body.first().copied().unwrap_or(b'?');
                    return Ok((reply, columns));
                }
                _ => {}
            }
        }
    }
}

fn put_text(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(text.as_bytes());
    out.push(0);
}

pub fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 5);
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn parse(name: &str, sql: &str, params: &[Param]) -> Vec<u8> {
    let mut body = Vec::with_capacity(name.len() + sql.len() + 4 + params.len() * 4);
    put_text(&mut body, name);
    put_text(&mut body, sql);
    body.extend_from_slice(&(params.len() as u16).to_be_bytes());
    for param in params {
        body.extend_from_slice(&param.oid.to_be_bytes());
    }
    frame(b'P', &body)
}

/// Bind the unnamed portal.
fn bind(statement: &str, params: &[Param], binary_results: bool) -> Vec<u8> {
    let mut body = vec![0];
    put_text(&mut body, statement);
    let count = (params.len() as u16).to_be_bytes();
    body.extend_from_slice(&count);
    for param in params {
        body.extend_from_slice(&u16::from(param.binary).to_be_bytes());
    }
    body.extend_from_slice(&count);
    for param in params {
        match &param.value {
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(value) => {
                body.extend_from_slice(&(value.len() as u32).to_be_bytes());
                body.extend_from_slice(value);
            }
        }
    }
    if binary_results {
        // One format for every column: binary.
        body.extend_from_slice(&[0, 1, 0, 1]);
    } else {
        body.extend_from_slice(&[0, 0]);
    }
    frame(b'B', &body)
}

/// Run the unnamed portal to its end.
fn execute() -> Vec<u8> {
    frame(b'E', &[0, 0, 0, 0, 0])
}

/// Reads the fields of a message body from its start.
struct Body<'a>(&'a [u8]);

impl<'a> Body<'a> {
    fn bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, tail) = (self.0.get(..n)?, self.0.get(n..)?);
        self.0 = tail;
        Some(head)
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_be_bytes(self.bytes(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.bytes(4)?.try_into().ok()?))
    }

    fn text(&mut self) -> Option<String> {
        let end = self.0.iter().position(|&b| b == 0)?;
        let text = String::from_utf8_lossy(self.bytes(end)?).into_owned();
        self.bytes(1)?;
        Some(text)
    }
}

fn read_columns(body: &[u8]) -> Option<Vec<(String, u32)>> {
    let mut body = Body(body);
    let count = body.u16()?;
    let mut columns = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let name = body.text()?;
        // The table and the column it comes from.
        body.bytes(6)?;
        let oid = body.u32()?;
        // Size, modifier and format.
        body.bytes(8)?;
        columns.push((name, oid));
    }
    Some(columns)
}

fn read_row(body: &[u8]) -> Option<Vec<Cell>> {
    let mut body = Body(body);
    let count = body.u16()?;
    let mut row = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let length = body.u32()?;
        row.push(if length == u32::MAX {
            None
        } else {
            Some(body.bytes(length as usize)?.to_vec())
        });
    }
    Some(row)
}

fn read_param_oids(body: &[u8]) -> Option<Vec<u32>> {
    let mut body = Body(body);
    let count = body.u16()?;
    (0..count).map(|_| body.u32()).collect()
}

/// SQLSTATE and message of an `ErrorResponse`.
fn read_error(body: &[u8]) -> (String, String) {
    let mut body = Body(body);
    let (mut code, mut message) = (String::new(), String::new());
    while let Some(field) = body.bytes(1) {
        let Some(value) = body.text() else {
            break;
        };
        match field[0] {
            b'C' => code = value,
            b'M' => message = value,
            _ => {}
        }
    }
    (code, message)
}

/// The statement text of a `Query` message.
pub fn query_text(message: &[u8]) -> Option<&str> {
    let body = message.strip_prefix(b"Q")?.get(4..)?;
    std::str::from_utf8(body.strip_suffix(&[0])?).ok()
}

/// Every message comes out whole, wherever the bytes were cut.
pub fn check_frames() -> Result<(), String> {
    /// Hands out the bytes in two reads.
    struct Halves(Vec<Vec<u8>>);
    impl Read for Halves {
        fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
            if self.0.is_empty() {
                return Ok(0);
            }
            let part = self.0.remove(0);
            into[..part.len()].copy_from_slice(&part);
            Ok(part.len())
        }
    }
    let messages = [
        frame(b'Q', b"SELECT 1\0"),
        frame(b'S', &[]),
        frame(b'D', &[0, 1, 0, 0, 0, 1, b'x']),
    ];
    let whole = messages.concat();
    for cut in 1..whole.len() {
        let parts = vec![whole[..cut].to_vec(), whole[cut..].to_vec()];
        let mut frames = Frames::new(Halves(parts));
        for expected in &messages {
            let got = frames.message().map_err(|e| e.to_string())?;
            if got.as_ref() != Some(expected) {
                return Err(format!(
                    "cut at byte {cut}: {got:?} instead of {expected:?}"
                ));
            }
        }
        if let Some(more) = frames.message().map_err(|e| e.to_string())? {
            return Err(format!(
                "cut at byte {cut}: {more:?} after the last message"
            ));
        }
    }
    Ok(())
}
