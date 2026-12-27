//! What a client sends: the message scripts, as data.
//!
//! A script is a list of steps. A step is written in one piece, then the
//! client waits for everything the server owes it. Each statement carries what
//! it does to the ledger, so that the client knows what to expect without
//! reading SQL.

use crate::wire;

/// What a statement does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Does {
    Begin,
    Commit,
    Rollback,
    Savepoint(&'static str),
    RollbackTo(&'static str),
    Release(&'static str),
    Insert(Vec<u32>),
    Select,
    DivideByZero,
    Declare(&'static str),
    Fetch(usize, &'static str),
    CloseCursor(&'static str),
    /// With all ids that its CopyData messages carry.
    CopyIn(Vec<u32>),
    CopyOut,
}

impl Does {
    fn sql(&self) -> String {
        match self {
            Does::Begin => "BEGIN".to_string(),
            Does::Commit => "COMMIT".to_string(),
            Does::Rollback => "ROLLBACK".to_string(),
            Does::Savepoint(name) => format!("SAVEPOINT {name}"),
            Does::RollbackTo(name) => format!("ROLLBACK TO {name}"),
            Does::Release(name) => format!("RELEASE {name}"),
            Does::Insert(ids) => {
                let rows: Vec<String> = ids.iter().map(|id| format!("({id})")).collect();
                format!("INSERT INTO ledger VALUES {}", rows.join(", "))
            }
            Does::Select => "SELECT id FROM ledger".to_string(),
            Does::DivideByZero => "SELECT 1/0".to_string(),
            Does::Declare(name) => format!("DECLARE {name} CURSOR FOR SELECT id FROM ledger"),
            Does::Fetch(count, name) => format!("FETCH {count} FROM {name}"),
            Does::CloseCursor(name) => format!("CLOSE {name}"),
            Does::CopyIn(_) => "COPY ledger FROM STDIN".to_string(),
            Does::CopyOut => "COPY ledger TO STDOUT".to_string(),
        }
    }

    /// The text for a Parse: an inserted id is a parameter there.
    fn parameterized_sql(&self) -> String {
        match self {
            Does::Insert(_) => "INSERT INTO ledger VALUES ($1)".to_string(),
            other => other.sql(),
        }
    }

    /// The ids it writes.
    pub fn writes(&self) -> &[u32] {
        match self {
            Does::Insert(ids) | Does::CopyIn(ids) => ids,
            _ => &[],
        }
    }
}

/// One frontend message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    /// A simple query of one or more statements.
    Query(Vec<Does>),
    Parse {
        name: &'static str,
        does: Does,
    },
    Bind {
        portal: &'static str,
        statement: &'static str,
        does: Does,
    },
    /// Describe of a portal.
    Describe {
        portal: &'static str,
        does: Does,
    },
    /// `max_rows` 0 asks for all rows.
    Execute {
        portal: &'static str,
        does: Does,
        max_rows: usize,
    },
    CloseStatement(&'static str),
    Flush,
    Sync,
    CopyData(Vec<u32>),
    CopyDone,
    CopyFail,
}

impl Message {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Message::Query(statements) => {
                let texts: Vec<String> = statements.iter().map(Does::sql).collect();
                wire::query(&texts.join("; "))
            }
            Message::Parse { name, does } => wire::parse(name, &does.parameterized_sql()),
            Message::Bind {
                portal,
                statement,
                does,
            } => match does {
                Does::Insert(ids) => wire::bind(portal, statement, ids),
                _ => wire::bind(portal, statement, &[]),
            },
            Message::Describe { portal, .. } => wire::describe_portal(portal),
            Message::Execute {
                portal, max_rows, ..
            } => wire::execute(portal, *max_rows as u32),
            Message::CloseStatement(name) => wire::close_statement(name),
            Message::Flush => wire::flush(),
            Message::Sync => wire::sync(),
            Message::CopyData(ids) => wire::copy_data(ids),
            Message::CopyDone => wire::copy_done(),
            Message::CopyFail => wire::copy_fail("the client gives up"),
        }
    }
}

/// Messages written in one piece.
#[derive(Clone, Debug)]
pub struct Step {
    pub messages: Vec<Message>,
    /// Only sent while the server waits for COPY data. A COPY that was
    /// refused leaves nothing to send.
    pub copy_only: bool,
}

/// Hands out the ids of one session: 1, 2, 3 and so on.
#[derive(Default)]
pub struct Ids(u32);

impl Ids {
    pub fn fresh(&mut self) -> u32 {
        self.0 += 1;
        self.0
    }

    fn insert(&mut self) -> Does {
        Does::Insert(vec![self.fresh()])
    }
}

pub struct Script {
    pub name: &'static str,
    /// The steps, with fresh ids.
    pub steps: fn(&mut Ids) -> Vec<Step>,
}

pub static SCRIPTS: [Script; 24] = [
    Script {
        name: "auto-insert",
        steps: |ids| vec![query(ids.insert()), query(ids.insert())],
    },
    Script {
        name: "auto-multi",
        steps: |ids| {
            let two = Does::Insert(vec![ids.fresh(), ids.fresh()]);
            let statements = vec![two, ids.insert(), Does::Select];
            vec![step(vec![Message::Query(statements)])]
        },
    },
    Script {
        name: "tx-insert",
        steps: |ids| {
            vec![
                query(Does::Begin),
                query(ids.insert()),
                query(ids.insert()),
                query(Does::Commit),
            ]
        },
    },
    Script {
        name: "tx-read-own",
        steps: |ids| {
            vec![
                query(Does::Begin),
                query(ids.insert()),
                query(Does::Select),
                query(ids.insert()),
                query(Does::Select),
                query(Does::Commit),
            ]
        },
    },
    Script {
        name: "read-only",
        steps: |_| {
            vec![
                query(Does::Select),
                query(Does::Begin),
                query(Does::Select),
                query(Does::Select),
                query(Does::Commit),
            ]
        },
    },
    Script {
        name: "tx-rollback",
        steps: |ids| {
            vec![
                query(Does::Begin),
                query(ids.insert()),
                query(Does::Rollback),
                query(ids.insert()),
            ]
        },
    },
    Script {
        name: "tx-error",
        steps: |ids| {
            vec![
                query(Does::Begin),
                query(ids.insert()),
                query(Does::DivideByZero),
                query(ids.insert()),
                query(Does::Commit),
            ]
        },
    },
    Script {
        name: "savepoint",
        steps: |ids| {
            vec![
                query(Does::Begin),
                query(ids.insert()),
                query(Does::Savepoint("a")),
                query(ids.insert()),
                query(Does::RollbackTo("a")),
                query(ids.insert()),
                query(Does::Release("a")),
                query(Does::Commit),
            ]
        },
    },
    // The second savepoint hides the first one of the same name.
    Script {
        name: "savepoint-reuse",
        steps: |ids| {
            vec![
                query(Does::Begin),
                query(Does::Savepoint("a")),
                query(ids.insert()),
                query(Does::Savepoint("a")),
                query(Does::DivideByZero),
                query(Does::RollbackTo("a")),
                query(ids.insert()),
                query(Does::Commit),
            ]
        },
    },
    Script {
        name: "copy-in",
        steps: |ids| {
            let mut steps = copy_in(ids);
            steps.push(query(ids.insert()));
            steps
        },
    },
    Script {
        name: "copy-in-tx",
        steps: |ids| {
            let mut steps = vec![query(Does::Begin), query(ids.insert())];
            steps.extend(copy_in(ids));
            steps.push(query(Does::Commit));
            steps
        },
    },
    Script {
        name: "copy-fail",
        steps: |ids| {
            let first = ids.fresh();
            vec![
                query(Does::CopyIn(vec![first])),
                copy_step(vec![Message::CopyData(vec![first]), Message::CopyFail]),
                query(ids.insert()),
            ]
        },
    },
    // The Sync of the first step arrives while the server reads COPY data and
    // is ignored there, so the cycle ends with the second one.
    Script {
        name: "copy-in-ext",
        steps: |ids| {
            let copied = vec![ids.fresh(), ids.fresh()];
            vec![
                cycle(vec![Does::CopyIn(copied.clone())]),
                copy_step(vec![
                    Message::CopyData(copied),
                    Message::CopyDone,
                    Message::Sync,
                ]),
            ]
        },
    },
    Script {
        name: "copy-out",
        steps: |ids| {
            vec![
                query(Does::CopyOut),
                query(Does::Begin),
                query(ids.insert()),
                query(Does::CopyOut),
                query(Does::Commit),
            ]
        },
    },
    Script {
        name: "ext-unnamed",
        steps: |ids| {
            let described = |does: Does| {
                let [parse, bind, execute] = unnamed(does.clone());
                let describe = Message::Describe { portal: "", does };
                step(vec![parse, bind, describe, execute, Message::Sync])
            };
            vec![described(ids.insert()), described(Does::Select)]
        },
    },
    Script {
        name: "ext-named",
        steps: |ids| {
            let parse = Message::Parse {
                name: "s1",
                does: Does::Insert(Vec::new()),
            };
            vec![
                step(vec![parse, Message::Sync]),
                query(Does::Begin),
                execute_s1(ids),
                execute_s1(ids),
                query(Does::Commit),
                step(vec![Message::CloseStatement("s1"), Message::Sync]),
            ]
        },
    },
    Script {
        name: "pipe-one-sync",
        steps: |ids| vec![cycle(vec![ids.insert(), ids.insert(), ids.insert()])],
    },
    Script {
        name: "pipe-many-sync",
        steps: |ids| {
            let mut messages = Vec::new();
            for does in [ids.insert(), Does::DivideByZero, ids.insert()] {
                messages.extend(cycle(vec![does]).messages);
            }
            vec![step(messages)]
        },
    },
    // Row 22: eight pipelined Sync cycles sent in a single client burst.
    Script {
        name: "pipe-eight-sync",
        steps: |ids| {
            let mut messages = Vec::new();
            for i in 0..8 {
                let does = if i % 2 == 0 {
                    ids.insert()
                } else {
                    Does::Select
                };
                messages.extend(cycle(vec![does]).messages);
            }
            vec![step(messages)]
        },
    },
    // Row 13 + Row 22: prepare a named statement, then pipeline four
    // Bind/Execute/Sync cycles referencing it in one write.
    Script {
        name: "pipe-named-sync",
        steps: |ids| {
            let parse = Message::Parse {
                name: "s1",
                does: Does::Insert(Vec::new()),
            };
            let mut piped = Vec::new();
            for _ in 0..4 {
                piped.extend(execute_s1(ids).messages);
            }
            vec![
                step(vec![parse, Message::Sync]),
                step(piped),
                step(vec![Message::CloseStatement("s1"), Message::Sync]),
            ]
        },
    },
    // The first insert is answered before its cycle ends, so before it is
    // committed.
    Script {
        name: "pipe-flush",
        steps: |ids| {
            let mut first = Vec::from(unnamed(ids.insert()));
            first.push(Message::Flush);
            let [_, bind, execute] = unnamed(ids.insert());
            vec![step(first), step(vec![bind, execute, Message::Sync])]
        },
    },
    Script {
        name: "pipe-tx",
        steps: |ids| vec![cycle(vec![Does::Begin, ids.insert(), Does::Commit])],
    },
    Script {
        name: "cursor-sql",
        steps: |ids| {
            vec![
                query(Does::Begin),
                query(ids.insert()),
                query(Does::Declare("c")),
                query(Does::Fetch(2, "c")),
                query(Does::Fetch(2, "c")),
                query(Does::CloseCursor("c")),
                query(Does::Commit),
            ]
        },
    },
    // A portal that is read one row at a time, over two cycles.
    Script {
        name: "cursor-portal",
        steps: |_| {
            let fetch = Message::Execute {
                portal: "p",
                does: Does::Select,
                max_rows: 1,
            };
            let open = vec![
                Message::Parse {
                    name: "",
                    does: Does::Select,
                },
                Message::Bind {
                    portal: "p",
                    statement: "",
                    does: Does::Select,
                },
                Message::Describe {
                    portal: "p",
                    does: Does::Select,
                },
                fetch.clone(),
                Message::Sync,
            ];
            vec![
                query(Does::Begin),
                step(open),
                step(vec![fetch, Message::Sync]),
                query(Does::Commit),
            ]
        },
    },
];

/// The position of the script with this name.
pub fn position(name: &str) -> Option<usize> {
    SCRIPTS.iter().position(|script| script.name == name)
}

fn step(messages: Vec<Message>) -> Step {
    Step {
        messages,
        copy_only: false,
    }
}

fn copy_step(messages: Vec<Message>) -> Step {
    Step {
        messages,
        copy_only: true,
    }
}

/// A simple query of one statement.
pub fn query(does: Does) -> Step {
    step(vec![Message::Query(vec![does])])
}

/// Parse, Bind and Execute with the unnamed statement and portal.
fn unnamed(does: Does) -> [Message; 3] {
    [
        Message::Parse {
            name: "",
            does: does.clone(),
        },
        Message::Bind {
            portal: "",
            statement: "",
            does: does.clone(),
        },
        Message::Execute {
            portal: "",
            does,
            max_rows: 0,
        },
    ]
}

/// An extended cycle that runs the statements and ends with one Sync.
fn cycle(statements: Vec<Does>) -> Step {
    let mut messages: Vec<Message> = statements.into_iter().flat_map(unnamed).collect();
    messages.push(Message::Sync);
    step(messages)
}

fn execute_s1(ids: &mut Ids) -> Step {
    let does = ids.insert();
    step(vec![
        Message::Bind {
            portal: "",
            statement: "s1",
            does: does.clone(),
        },
        Message::Execute {
            portal: "",
            does,
            max_rows: 0,
        },
        Message::Sync,
    ])
}

/// A simple-protocol COPY of two rows in two messages.
fn copy_in(ids: &mut Ids) -> Vec<Step> {
    let (first, second) = (ids.fresh(), ids.fresh());
    vec![
        query(Does::CopyIn(vec![first, second])),
        copy_step(vec![
            Message::CopyData(vec![first]),
            Message::CopyData(vec![second]),
            Message::CopyDone,
        ]),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_unique_and_fit_a_case_name() {
        for (at, script) in SCRIPTS.iter().enumerate() {
            assert_eq!(position(script.name), Some(at), "{}", script.name);
            assert!(!script.name.contains('/'), "{}", script.name);
        }
        assert_eq!(position("nothing"), None);
    }

    #[test]
    fn no_id_is_written_by_two_statements() {
        let mut ids = Ids::default();
        let mut seen: Vec<u32> = Vec::new();
        for script in &SCRIPTS {
            for message in (script.steps)(&mut ids).iter().flat_map(|s| &s.messages) {
                match message {
                    Message::Query(statements) => {
                        seen.extend(statements.iter().flat_map(Does::writes));
                    }
                    Message::Execute { does, .. } => seen.extend(does.writes()),
                    _ => {}
                }
            }
        }
        let written = seen.len();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), written);
    }
}
