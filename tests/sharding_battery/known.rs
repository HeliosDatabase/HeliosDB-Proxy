//! The defects of sharding that are known in the current version, each with a
//! short script that shows it, and some that were repaired.
//!
//! `documented` says whether the section "Limits" of `docs/sharding.md` names
//! the behaviour. A defect that is not in it still gives a wrong result
//! without an error, so it has to be repaired, refused or documented.
//!
//! A case with [`Expect::Fails`] fails when the defect no longer shows. If the
//! statement works now, set [`Expect::Fixed`]: the case becomes an ordinary
//! test, and the generator starts to use the shapes that were waiting for it.
//! If the proxy refuses it now, as documented, set [`Expect::Refused`].

use crate::compare::{Kind, Verdict};
use crate::servers::{Keys, Servers, REFERENCE};
use crate::wire::{Param, Stmt, TEXT, UUID};
use crate::{Env, Offline, Outcome, DEFAULT_SHARDS, TRANSACTION};

/// What a case has to show.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Expect {
    /// The first difference is of this kind and in a step that checks.
    Fails(Kind),
    /// Both sides agree in every step.
    Fixed,
    /// The proxy refuses a step that checks, as documented.
    Refused,
}

use Expect::{Fails, Fixed};

pub struct Known {
    pub name: &'static str,
    documented: bool,
    expect: Expect,
    /// `false`: the proxy runs without two-phase commit.
    two_phase: bool,
    steps: fn(&Data) -> Vec<Act>,
}

/// The rows every case starts with, and keys that are not used yet.
///
/// The items are in the order `a < b < c`; `a` and `c` are on the first
/// shard, `b` is on the second. `a` and `b` have the group `g`, a number that
/// as a key belongs to the first shard, and `c` has the group `h`. The one
/// row of `people` is on the second shard and has `n = g`. The table `kinds`
/// has `g`, `h` and `lonely`, which no item has.
struct Data {
    keys: Keys,
    a: i32,
    b: i32,
    c: i32,
    /// Free, on the first shard.
    x: i32,
    /// Free, on the second shard.
    y: i32,
    g: i32,
    h: i32,
    lonely: i32,
    person: String,
}

/// Above the keys of the items, so that no group is an item.
const GROUPS_AFTER: i32 = 1_000;

impl Data {
    fn new(keys: &Keys) -> Self {
        let a = keys.int_after(0, 0);
        let b = keys.int_after(1, a);
        let c = keys.int_after(0, b);
        let x = keys.int_after(0, c);
        let g = keys.int_after(0, GROUPS_AFTER);
        Self {
            keys: keys.clone(),
            a,
            b,
            c,
            x,
            y: keys.int_after(1, x),
            g,
            h: g + 1,
            lonely: g + 2,
            person: keys.text_on(1, 0),
        }
    }

    /// Store the rows past the proxy.
    fn load(&self, servers: &mut Servers) -> Result<(), String> {
        let Self { a, b, c, g, h, .. } = self;
        let lonely = self.lonely;
        let person = &self.person;
        let columns = "INSERT INTO items (id, grp, amt, big, price, note) VALUES";
        servers.load(
            0,
            &format!(
                "{columns} ({a}, {g}, 20, 9007199254740993, 10.10, 'a'), \
                 ({c}, {h}, 30, NULL, 10.10, 'c')"
            ),
        )?;
        servers.load(1, &format!("{columns} ({b}, {g}, 20, 2, 10.10, 'B')"))?;
        servers.load(
            1,
            &format!("INSERT INTO people (k, n) VALUES ('{person}', {g})"),
        )?;
        servers.everywhere(&format!(
            "INSERT INTO kinds (id, label) VALUES ({g}, 'g'), ({h}, 'h'), ({lonely}, 'none')"
        ))
    }
}

/// What a step is for.
#[derive(Clone, Copy, PartialEq)]
enum Role {
    /// Has to agree, else the case shows something else than it should.
    Setup,
    /// Shows the defect.
    Check,
    /// Has to fail on both sides, with any code.
    BothFail,
}

struct Act {
    role: Role,
    client: u8,
    stmt: Stmt,
    order: Vec<usize>,
    /// Both sides have to give an error, of the same class. Without this no
    /// step may fail: a mistake in its text would look like agreement.
    fails: bool,
}

impl Act {
    fn new(role: Role, stmt: Stmt) -> Self {
        Self {
            role,
            client: 0,
            stmt,
            order: Vec::new(),
            fails: false,
        }
    }

    fn by(mut self, client: u8) -> Self {
        self.client = client;
        self
    }

    fn ordered(mut self) -> Self {
        self.order = vec![0];
        self
    }

    fn failing(mut self) -> Self {
        self.fails = true;
        self
    }
}

fn setup(sql: impl Into<String>) -> Act {
    Act::new(Role::Setup, Stmt::simple(sql))
}

fn check_that(sql: impl Into<String>) -> Act {
    Act::new(Role::Check, Stmt::simple(sql))
}

/// A read of one item. It also makes the item's shard the one the session
/// used last, where statements without a sharded table run.
fn read(id: i32) -> String {
    format!("SELECT id, amt FROM items WHERE id = {id}")
}

/// Rows of `items` with `id` and `amt`.
fn insert(ids: &[i32]) -> String {
    let rows: Vec<String> = ids.iter().map(|id| format!("({id}, 1)")).collect();
    format!("INSERT INTO items (id, amt) VALUES {}", rows.join(", "))
}

/// A read of one row of `people` by a key in binary format, which the proxy
/// takes as it is.
fn read_person(key: &str) -> Act {
    Act::new(
        Role::Check,
        Stmt::extended(
            "SELECT n FROM people WHERE k = $1",
            vec![Param::binary(TEXT, key.as_bytes())],
            false,
        ),
    )
}

/// A defect with one statement that shows it.
const fn known(name: &'static str, expect: Expect, steps: fn(&Data) -> Vec<Act>) -> Known {
    Known {
        name,
        documented: false,
        expect,
        two_phase: true,
        steps,
    }
}

impl Known {
    const fn documented(mut self) -> Self {
        self.documented = true;
        self
    }

    const fn without_two_phase(mut self) -> Self {
        self.two_phase = false;
        self
    }
}

pub static KNOWN: &[Known] = &[
    // ---- Where a statement runs ----
    known("or-condition", Fails(Kind::Rows), |d| {
        vec![check_that(format!(
            "SELECT id FROM items WHERE id = {} OR amt > 0 ORDER BY id",
            d.a
        ))]
    })
    .documented(),
    known("not-condition", Fails(Kind::Tag), |d| {
        vec![check_that(format!(
            "DELETE FROM items WHERE NOT (id = {})",
            d.a
        ))]
    })
    .documented(),
    // `k.id = g` is taken for a condition on `items.id`.
    known("key-of-another-table", Fails(Kind::Rows), |d| {
        vec![check_that(format!(
            "SELECT i.id FROM items i JOIN kinds k ON k.id = i.grp WHERE k.id = {} ORDER BY i.id",
            d.g
        ))]
    }),
    // Each shard runs the subquery on its own rows.
    known("key-in-subquery", Fails(Kind::Rows), |d| {
        vec![check_that(format!(
            "SELECT id FROM items WHERE grp IN (SELECT grp FROM items WHERE id = {}) ORDER BY id",
            d.a
        ))]
    }),
    known("key-expression", Fails(Kind::Rows), |d| {
        vec![check_that(format!(
            "SELECT id FROM items WHERE id = {} + {}",
            d.a,
            d.b - d.a
        ))]
    })
    .documented(),
    known("insert-key-expression", Fails(Kind::Rows), |d| {
        vec![
            setup(format!(
                "INSERT INTO items (id, amt) VALUES ({} + {}, 1)",
                d.x,
                d.y - d.x
            )),
            check_that(read(d.y)),
        ]
    })
    .documented(),
    known("insert-key-function", Fails(Kind::Rows), |d| {
        // The row goes to the shard of the key NULL: take a key of another.
        let null = d.keys.shard_of_text(None);
        let key = d.keys.int_after((null + 1) % d.keys.shards(), d.y);
        vec![
            setup(format!(
                "INSERT INTO items (id, amt) VALUES (abs({key}), 1)"
            )),
            check_that(read(key)),
        ]
    })
    .documented(),
    known("comma-join", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT i.id, p.k FROM items i, people p WHERE p.n = i.grp ORDER BY i.id",
        )]
    })
    .documented(),
    known("update-from", Fails(Kind::Tag), |d| {
        vec![check_that(format!(
            "UPDATE items SET amt = p.n FROM people p WHERE items.id = {} AND p.n = {}",
            d.a, d.g
        ))]
    })
    .documented(),
    known("several-statements", Fails(Kind::Rows), |d| {
        vec![
            setup(format!("{}; {}", insert(&[d.x]), insert(&[d.y]))),
            check_that(read(d.y)),
        ]
    })
    .documented(),
    known("begin-in-string", Fails(Kind::Rows), |d| {
        vec![
            setup(read(d.a)),
            setup(format!("BEGIN; {}; COMMIT", insert(&[d.y]))),
            check_that(read(d.y)),
        ]
    })
    .documented(),
    known("pipelined-binds", Fails(Kind::Rows), |d| {
        let part = |id: i32| {
            let sql = "INSERT INTO items (id, amt) VALUES ($1, 1)".to_string();
            (sql, vec![Param::text(0, &id.to_string())])
        };
        vec![
            Act::new(Role::Setup, Stmt::batch(vec![part(d.x), part(d.y)])),
            check_that(read(d.y)),
        ]
    })
    .documented(),
    known("begin-in-batch", Fails(Kind::Rows), |d| {
        let parts = vec![
            ("BEGIN".to_string(), Vec::new()),
            (insert(&[d.y]), Vec::new()),
        ];
        vec![
            setup(read(d.a)),
            Act::new(Role::Setup, Stmt::batch(parts)),
            setup("COMMIT"),
            check_that(read(d.y)),
        ]
    })
    .documented(),
    // The last statement joins the second shard and ends the transaction
    // there only, so the change on the first shard is lost.
    known("end-in-string-new-shard", Expect::Refused, |d| {
        vec![
            setup(read(d.a)),
            setup("BEGIN"),
            setup(format!("UPDATE items SET amt = 7 WHERE id = {}", d.a)),
            Act::new(
                Role::Check,
                Stmt::simple(format!(
                    "UPDATE items SET amt = 7 WHERE id = {}; COMMIT",
                    d.b
                )),
            ),
            check_that(read(d.a)),
        ]
    }),
    known("unlisted-table", Fails(Kind::Rows), |d| {
        vec![
            setup(read(d.a)),
            setup("INSERT INTO settings (k, v) VALUES ('x', '1')"),
            setup(read(d.b)),
            check_that("SELECT v FROM settings WHERE k = 'x'"),
        ]
    })
    .documented(),
    known("advisory-lock", Fails(Kind::Rows), |d| {
        let lock = "SELECT pg_try_advisory_xact_lock(7)";
        vec![
            setup("BEGIN"),
            setup(read(d.a)),
            setup(lock),
            setup("BEGIN").by(1),
            setup(read(d.b)).by(1),
            check_that(lock).by(1),
        ]
    })
    .documented(),
    known("sequence", Fails(Kind::Rows), |d| {
        vec![
            setup(read(d.a)),
            setup("SELECT nextval('ids')"),
            setup(read(d.b)),
            check_that("SELECT nextval('ids')"),
        ]
    })
    .documented(),
    known("setting-on-other-shard", Fails(Kind::Rows), |d| {
        vec![
            setup("BEGIN"),
            setup(read(d.a)),
            setup("SET LOCAL app.x = '1'"),
            check_that(format!(
                "SELECT current_setting('app.x', true) FROM items WHERE id = {}",
                d.b
            )),
        ]
    })
    .documented(),
    known("set-local-shard", Fails(Kind::Rows), |_| {
        vec![
            setup("BEGIN"),
            setup("SET LOCAL helios.shard = 's0'"),
            setup("COMMIT"),
            check_that("SELECT count(*) FROM items"),
        ]
    })
    .documented(),
    known("key-update", Fails(Kind::Rows), |d| {
        vec![
            setup(format!("UPDATE items SET id = {} WHERE id = {}", d.y, d.a)),
            check_that(read(d.y)),
        ]
    }),
    known("insert-select", Fails(Kind::Rows), |d| {
        vec![
            setup(format!(
                "INSERT INTO items (id, amt) SELECT {}, amt FROM items WHERE id = {}",
                d.y, d.a
            )),
            check_that(read(d.y)),
        ]
    }),
    known("insert-in-cte", Fails(Kind::Rows), |d| {
        vec![
            setup(read(d.a)),
            setup(format!(
                "WITH n AS ({} RETURNING id) SELECT id FROM n",
                insert(&[d.y])
            )),
            check_that(read(d.y)),
        ]
    }),
    known("cursor", Fails(Kind::Rows), |_| {
        vec![
            setup("BEGIN"),
            setup("DECLARE c CURSOR FOR SELECT id FROM items"),
            check_that("FETCH ALL FROM c"),
        ]
    }),
    known("parenthesised-select", Fails(Kind::Rows), |_| {
        vec![check_that("(SELECT id FROM items)")]
    }),
    // ---- Writes for several shards ----
    known("split-insert-rollback", Fails(Kind::Rows), |d| {
        vec![
            setup("BEGIN"),
            setup(insert(&[d.x, d.y])),
            setup("ROLLBACK"),
            check_that(read(d.x)),
        ]
    })
    .documented(),
    known("split-insert-returning", Fails(Kind::Columns), |d| {
        vec![check_that(format!("{} RETURNING id", insert(&[d.x, d.y])))]
    })
    .documented(),
    known("split-insert-on-conflict", Fails(Kind::Error), |d| {
        vec![check_that(format!(
            "{} ON CONFLICT (id) DO NOTHING",
            insert(&[d.a, d.y])
        ))]
    })
    .documented(),
    known("split-insert-error-code", Fixed, |d| {
        vec![check_that(format!(
            "INSERT INTO items (id, amt) VALUES ({}, 1), ({}, 1 / 0)",
            d.x, d.y
        ))
        .failing()]
    }),
    known("copy-rollback", Fails(Kind::Rows), |d| {
        let rows = format!("{}\t1\n{}\t1\n", d.x, d.y);
        vec![
            setup("BEGIN"),
            Act::new(
                Role::Setup,
                Stmt::copy("COPY items (id, amt) FROM STDIN", rows),
            ),
            setup("ROLLBACK"),
            check_that(read(d.x)),
        ]
    })
    .documented(),
    // The quotes are stored as part of the value.
    known("copy-csv", Fails(Kind::Rows), |d| {
        let rows = format!("{},\"one\"\n{},\"two\"\n", d.x, d.y);
        vec![
            Act::new(
                Role::Setup,
                Stmt::copy("COPY items (id, note) FROM STDIN WITH (FORMAT csv)", rows),
            ),
            check_that(format!("SELECT note FROM items WHERE id = {}", d.x)),
        ]
    })
    .documented(),
    known("copy-reference", Fails(Kind::Flow), |d| {
        let row = format!("{}\tnew\n", d.lonely + 1);
        vec![
            setup("BEGIN"),
            Act::new(
                Role::Check,
                Stmt::copy("COPY kinds (id, label) FROM STDIN", row),
            ),
        ]
    })
    .documented(),
    known("copy-out-query", Fails(Kind::Rows), |_| {
        vec![check_that("COPY (SELECT id FROM items) TO STDOUT")]
    }),
    known("copy-error-code", Fixed, |d| {
        let rows = format!("{}\t1\n{}\tnot a number\n", d.x, d.y);
        vec![Act::new(
            Role::Check,
            Stmt::copy("COPY items (id, amt) FROM STDIN", rows),
        )
        .failing()]
    }),
    // The key is hashed with its escapes still in it.
    known("copy-escaped-key", Fails(Kind::Rows), |d| {
        let key = first_key(|n| {
            let escaped = d.keys.shard_of_text(Some(&format!("k{n}\\tz")));
            escaped != d.keys.shard_of_text(Some(&format!("k{n}\tz")))
        });
        vec![
            Act::new(
                Role::Setup,
                Stmt::copy("COPY people (k, n) FROM STDIN", format!("k{key}\\tz\t1\n")),
            ),
            check_that(format!("SELECT n FROM people WHERE k = 'k{key}\tz'")),
        ]
    }),
    // Without a declared type the value is stored as text of its bytes.
    known("binary-text-parameter", Fails(Kind::Rows), |d| {
        let (one, two) = (d.keys.text_on(0, 1), d.keys.text_on(1, 1));
        vec![
            Act::new(
                Role::Setup,
                Stmt::extended(
                    format!("INSERT INTO people (k, note) VALUES ('{one}', $1), ('{two}', $2)"),
                    vec![Param::binary(0, b"one"), Param::binary(0, b"two")],
                    false,
                ),
            ),
            check_that(format!("SELECT note FROM people WHERE k = '{one}'")),
        ]
    }),
    known("text-key-spaces", Fails(Kind::Rows), |d| {
        let n = first_key(|n| {
            let trimmed = d.keys.shard_of_text(Some(&format!("s{n}")));
            trimmed != d.keys.shard_of_text(Some(&format!(" s{n}")))
        });
        vec![
            setup(format!("INSERT INTO people (k, n) VALUES (' s{n}', 1)")),
            read_person(&format!(" s{n}")),
        ]
    }),
    // The text is taken for the value NULL, in every spelling.
    known("text-key-null", Fails(Kind::Rows), |d| {
        let null = d.keys.shard_of_text(None);
        let spelling = |n: usize| -> String {
            let letters = "null".chars().enumerate();
            letters
                .map(|(i, letter)| {
                    if (n >> i) & 1 == 1 {
                        letter.to_ascii_uppercase()
                    } else {
                        letter
                    }
                })
                .collect()
        };
        let key = spelling(first_key(|n| {
            d.keys.shard_of_text(Some(&spelling(n))) != null
        }));
        vec![
            setup(format!("INSERT INTO people (k, n) VALUES ('{key}', 1)")),
            read_person(&key),
        ]
    }),
    known("uuid-key-auto", Fails(Kind::Rows), |d| {
        let id = d.keys.uuid_split();
        vec![
            setup(format!("INSERT INTO autos (id, v) VALUES ('{id}', 1)")),
            Act::new(
                Role::Check,
                Stmt::extended(
                    "SELECT v FROM autos WHERE id = $1",
                    vec![Param::binary(UUID, id.as_bytes())],
                    false,
                ),
            ),
        ]
    })
    .documented(),
    known("update-returning-several", Fails(Kind::Columns), |d| {
        vec![check_that(format!(
            "UPDATE items SET amt = 1 WHERE id IN ({}, {}) RETURNING id",
            d.a, d.b
        ))]
    }),
    // The tag counts the rows of the first shard only.
    known("update-in-extended", Fails(Kind::Tag), |d| {
        vec![
            setup("BEGIN"),
            Act::new(
                Role::Check,
                Stmt::extended(
                    format!("UPDATE items SET amt = 1 WHERE id IN ({}, {})", d.a, d.b),
                    Vec::new(),
                    false,
                ),
            ),
        ]
    }),
    // The tag counts the row once for every shard.
    known("reference-write-count", Fails(Kind::Tag), |d| {
        vec![check_that(format!(
            "INSERT INTO kinds (id, label) VALUES ({}, 'new')",
            d.lonely + 1
        ))]
    }),
    known("reference-write-returning", Fails(Kind::Columns), |d| {
        vec![check_that(format!(
            "INSERT INTO kinds (id, label) VALUES ({}, 'new') RETURNING id",
            d.lonely + 1
        ))]
    }),
    // One shard has stored its part of a statement that failed.
    known("broadcast-without-2pc", Fails(Kind::Rows), |d| {
        let ids = format!("({}, {})", d.a, d.b);
        vec![
            setup(format!("UPDATE items SET amt = 21 WHERE id = {}", d.a)),
            Act::new(
                Role::BothFail,
                Stmt::simple(format!(
                    "UPDATE items SET amt = 100 / (amt - 20) WHERE id IN {ids}"
                )),
            ),
            check_that(read(d.a)),
        ]
    })
    .without_two_phase(),
    // ---- Results merged from several shards ----
    known("group-by-position", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT grp, count(*) FROM items GROUP BY 1 ORDER BY 1",
        )]
    })
    .documented(),
    known("group-by-hidden", Fails(Kind::Rows), |_| {
        vec![check_that("SELECT count(*) FROM items GROUP BY grp")]
    })
    .documented(),
    known("group-by-without-aggregate", Fails(Kind::Rows), |_| {
        vec![check_that("SELECT grp FROM items GROUP BY grp")]
    }),
    known("having-alias", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT grp, count(*) AS n FROM items GROUP BY grp HAVING count(*) > 1",
        )]
    })
    .documented(),
    known("having-two-conditions", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT grp, count(*), sum(amt) FROM items GROUP BY grp \
             HAVING count(*) > 0 AND sum(amt) > 35",
        )]
    })
    .documented(),
    known("offset-without-limit", Fails(Kind::Rows), |_| {
        vec![check_that("SELECT id FROM items ORDER BY id OFFSET 1")]
    })
    .documented(),
    // The largest group of the first shard is not the largest of all.
    known("top-groups", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT grp, sum(amt) FROM items GROUP BY grp ORDER BY sum DESC LIMIT 1",
        )]
    })
    .documented(),
    known("count-distinct", Fails(Kind::Rows), |_| {
        vec![check_that("SELECT count(DISTINCT grp) FROM items")]
    })
    .documented(),
    known("string-agg", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT string_agg(note, '-' ORDER BY id) FROM items",
        )]
    })
    .documented(),
    known("numeric-sum", Fails(Kind::Rows), |_| {
        vec![check_that("SELECT sum(price) FROM items")]
    })
    .documented(),
    known("average", Fails(Kind::Rows), |_| {
        vec![check_that("SELECT avg(amt) FROM items")]
    })
    .documented(),
    known("bigint-sum", Fails(Kind::Rows), |_| {
        vec![check_that("SELECT sum(big) FROM items")]
    })
    .documented(),
    known("order-by-hidden-column", Fails(Kind::Order), |_| {
        vec![check_that("SELECT note FROM items ORDER BY id").ordered()]
    })
    .documented(),
    known(COLLATION, Fails(Kind::Order), |_| {
        let sql = format!("SELECT note FROM items ORDER BY note COLLATE \"{ICU_ROOT}\"");
        vec![check_that(sql).ordered()]
    }),
    known("aggregate-expression", Fails(Kind::Rows), |_| {
        vec![check_that("SELECT coalesce(sum(amt), 0) FROM items")]
    }),
    known("cte-aggregate", Fails(Kind::Rows), |_| {
        vec![check_that(
            "WITH g AS (SELECT grp, count(*) AS n FROM items GROUP BY grp) \
             SELECT max(n) FROM g",
        )]
    }),
    known("fetch-first", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT id FROM items ORDER BY id FETCH FIRST 1 ROW ONLY",
        )]
    }),
    known("window", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT id, row_number() OVER (ORDER BY id) FROM items",
        )]
    }),
    known("distinct-on", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT DISTINCT ON (grp) grp, id FROM items ORDER BY grp, id",
        )]
    }),
    known("union", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT grp FROM items UNION SELECT grp FROM items",
        )]
    }),
    known("derived-distinct", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT grp FROM (SELECT DISTINCT grp FROM items) d",
        )]
    }),
    known("scalar-subquery", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT id, (SELECT count(*) FROM items) AS n FROM items",
        )]
    }),
    // Every shard finds that the kind has no item.
    known("reference-outer-join", Fails(Kind::Rows), |_| {
        vec![check_that(
            "SELECT k.label, i.note FROM kinds k LEFT JOIN items i ON i.grp = k.id",
        )]
    }),
    known("scatter-error-code", Fails(Kind::Error), |_| {
        vec![check_that("SELECT 100 / (amt - 20) FROM items").failing()]
    }),
    // ---- Repaired ----
    known("deferred-unique-one-writer", Fixed, |d| {
        vec![
            setup("BEGIN"),
            setup(tag(d.a, 1)),
            setup(tag(d.a, 2)),
            check_that("COMMIT").failing(),
            check_that(tags(d.a)),
        ]
    }),
    known("deferred-unique-two-writers", Fixed, |d| {
        vec![
            setup("BEGIN"),
            setup(tag(d.a, 1)),
            setup(tag(d.a, 2)),
            setup(tag(d.b, 1)),
            check_that("COMMIT").failing(),
            check_that(tags(d.a)),
            check_that(tags(d.b)),
        ]
    }),
    known("savepoint-on-several-shards", Fixed, |d| {
        let add = |id: i32| format!("UPDATE items SET amt = amt + 1 WHERE id = {id}");
        vec![
            setup("BEGIN"),
            setup(add(d.a)),
            setup("SAVEPOINT s"),
            setup(add(d.b)),
            setup(add(d.a)),
            check_that("ROLLBACK TO SAVEPOINT s"),
            check_that("COMMIT"),
            check_that(read(d.a)),
            check_that(read(d.b)),
        ]
    }),
    known("isolation-on-second-shard", Fixed, |d| {
        vec![
            setup("BEGIN ISOLATION LEVEL REPEATABLE READ"),
            setup(read(d.a)),
            check_that(format!(
                "SELECT current_setting('transaction_isolation') FROM items WHERE id = {}",
                d.b
            )),
            check_that("COMMIT"),
        ]
    }),
    known("commit-after-failed-scatter-read", Fixed, |d| {
        vec![
            setup("BEGIN"),
            setup(format!("UPDATE items SET amt = 1 WHERE id = {}", d.a)),
            Act::new(
                Role::BothFail,
                Stmt::simple("SELECT 100 / (amt - 20) FROM items"),
            ),
            check_that("COMMIT"),
            check_that(read(d.a)),
        ]
    }),
    known("non-ascii-split-insert", Fixed, |d| {
        let (one, two) = (d.keys.text_on(0, 1), d.keys.text_on(1, 1));
        let read = |key: &str| format!("SELECT k, note FROM people WHERE k = '{key}'");
        let values = [one.as_str(), "Zoë", two.as_str(), "日本"];
        vec![
            Act::new(
                Role::Check,
                Stmt::extended(
                    "INSERT INTO people (k, n, note) VALUES ($1, 1, $2), ($3, 2, $4)",
                    values.iter().map(|v| Param::text(TEXT, v)).collect(),
                    false,
                ),
            ),
            check_that(read(&one)),
            check_that(read(&two)),
        ]
    }),
    // The second batch binds the statement that the first one has parsed.
    known("unnamed-statement-on-several-shards", Fixed, |d| {
        let bind = |id: i32| {
            let sql = "SELECT id, amt FROM items WHERE id = $1".to_string();
            let value = vec![Param::text(0, &id.to_string())];
            Act::new(Role::Check, Stmt::batch(vec![(sql, value)]))
        };
        vec![bind(d.a), bind(d.b), bind(d.c)]
    }),
];

const COLLATION: &str = "collation";
/// Sorts `a` before `B`, which byte order does not.
const ICU_ROOT: &str = "und-x-icu";

/// A row of `item_tags` for `item`, with the same tag every time.
fn tag(item: i32, quantity: i32) -> String {
    format!("INSERT INTO item_tags (item_id, tag, qty) VALUES ({item}, 'same', {quantity})")
}

fn tags(item: i32) -> String {
    format!("SELECT tag, qty FROM item_tags WHERE item_id = {item} ORDER BY qty")
}

/// The first number that `fits`. The search is short: about every second
/// number fits a condition on two shards.
fn first_key(fits: impl Fn(usize) -> bool) -> usize {
    (0..1_000)
        .find(|&n| fits(n))
        .expect("one of a thousand keys belongs to another shard")
}

pub fn is_fixed(name: &str) -> bool {
    let known = KNOWN.iter().find(|known| known.name == name);
    known.is_some_and(|known| known.expect == Fixed)
}

/// How the steps of a case ended.
enum Shown {
    /// The first step that checks and does not agree.
    Defect(Kind, String),
    Agreed,
    Refused(&'static str),
}

/// Run one known case.
pub fn check(known: &Known, env: &mut Env) -> Result<Outcome, String> {
    let mut pair = env.pair(known.two_phase, TRANSACTION)?;
    if known.name == COLLATION {
        let sql = format!("SELECT count(*) FROM pg_collation WHERE collname = '{ICU_ROOT}'");
        let found = pair.servers.on(REFERENCE, &sql)?.texts();
        if found.concat() != [Some("1".to_string())] {
            return Ok(Outcome::Ignored(format!(
                "PostgreSQL was built without ICU, there is no collation {ICU_ROOT}"
            )));
        }
    }
    let data = Data::new(&pair.servers.keys);
    pair.reset()?;
    data.load(pair.servers)?;
    let mut shown = Shown::Agreed;
    for act in (known.steps)(&data) {
        let what = act.stmt.show();
        if act.role == Role::BothFail {
            pair.both_fail(act.client, &act.stmt)
                .map_err(|e| format!("{what}\n    {e}"))?;
            continue;
        }
        let checks = act.role == Role::Check;
        match pair.ask(act.client, &act.stmt, &act.order) {
            Verdict::Agree { failed } if failed == act.fails => {}
            Verdict::Agree { failed } => {
                let how = if failed { "fails" } else { "works" };
                return Err(format!(
                    "the case is wrong, this step {how} on both sides: {what}"
                ));
            }
            Verdict::Differ(found) if checks => {
                shown = Shown::Defect(found.kind, format!("{what}\n    {}", found.text));
                break;
            }
            Verdict::Refused(refusal) if checks => {
                shown = Shown::Refused(refusal.kind);
                break;
            }
            Verdict::Differ(found) => {
                return Err(format!(
                    "a step before the one that checks does not agree, {:?}: {what}\n    {}",
                    found.kind, found.text
                ));
            }
            Verdict::Refused(refusal) => {
                return Err(format!(
                    "a step before the one that checks is refused as {}: {what}",
                    refusal.kind
                ));
            }
        }
    }
    judge(known, shown)
}

fn judge(known: &Known, shown: Shown) -> Result<Outcome, String> {
    match (known.expect, shown) {
        (Fails(expected), Shown::Defect(kind, _)) if kind == expected => Ok(Outcome::Passed),
        (Fails(expected), Shown::Defect(kind, text)) => {
            Err(format!("{expected:?} expected, found {kind:?}: {text}"))
        }
        (Fails(_), Shown::Agreed) => Err(gone(known, "both sides agree", Fixed)),
        (Fails(_), Shown::Refused(kind)) => {
            let how = format!("the statement is refused as {kind}");
            Err(gone(known, &how, Expect::Refused))
        }
        (Fixed | Expect::Refused, Shown::Defect(kind, text)) => {
            Err(format!("this was repaired and is back, {kind:?}: {text}"))
        }
        (Fixed, Shown::Refused(kind)) => {
            Err(format!("this has worked and is now refused as {kind}"))
        }
        (Expect::Refused, Shown::Agreed) => {
            Err("this is no longer refused, and both sides agree: set Expect::Fixed".to_string())
        }
        (Fixed, Shown::Agreed) | (Expect::Refused, Shown::Refused(_)) => Ok(Outcome::Passed),
    }
}

fn gone(known: &Known, how: &str, now: Expect) -> String {
    let limits = if known.documented {
        ", and correct the limits in docs/sharding.md"
    } else {
        ""
    };
    format!(
        "this defect no longer shows, {how}: set Expect::{now:?} in \
         tests/sharding_battery/known.rs{limits}"
    )
}

pub static OFFLINE: &[Offline] = &[
    ("known-names-are-unique", check_names),
    ("known-cases-are-judged", check_judge),
    ("strict-v2-hash-mode", check_strict_v2_hash_mode),
    ("batch-routing-is-provable", check_batch_routing),
];

fn check_strict_v2_hash_mode() -> Result<Outcome, String> {
    use heliosdb_proxy::config::{
        KeyFamily, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig, ShardingConfig,
        TableShardClass,
    };
    use heliosdb_proxy::sharding::extractor::{RoutePlan, RoutingPlanCache};
    use heliosdb_proxy::sharding::hash::{
        hdb_slot_v1, parse_datum_for_family_with_mode, KeyDatum, ShardHashMode,
    };
    use heliosdb_proxy::sharding::map::ShardMap;
    use heliosdb_proxy::sharding::{split_copy_rows_by_shard_with_mode, CopySplitTarget};

    let cfg = ShardingConfig {
        enabled: true,
        shards: vec![
            ShardGroupConfig {
                id: "s0".into(),
                primary: "127.0.0.1:5431".into(),
                slot_ranges: vec![(0, 8191)],
                ..Default::default()
            },
            ShardGroupConfig {
                id: "s1".into(),
                primary: "127.0.0.1:5432".into(),
                slot_ranges: vec![(8192, 16383)],
                ..Default::default()
            },
        ],
        tables: vec![ShardedTableConfig {
            name: "people".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "k".into(),
                family: KeyFamily::Text,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let map = ShardMap::from_config(&cfg);
    let legacy = map.snapshot();
    if legacy.hash_mode != ShardHashMode::LegacyV1 {
        return Err("default hash_mode must remain LegacyV1 in 3.6.0".into());
    }
    map.set_hash_mode(ShardHashMode::StrictV2);
    let strict = map.snapshot();
    if strict.hash_mode != ShardHashMode::StrictV2 {
        return Err("set_hash_mode did not publish StrictV2".into());
    }

    let null_slot = hdb_slot_v1(&[KeyDatum::Null]).map_err(|e| e.to_string())?.1;
    let lit_null_datum =
        parse_datum_for_family_with_mode(KeyFamily::Text, "null", ShardHashMode::StrictV2)
            .map_err(|e| e.to_string())?;
    let lit_null_slot = hdb_slot_v1(&[lit_null_datum]).map_err(|e| e.to_string())?.1;
    let spaced_slot = hdb_slot_v1(&[KeyDatum::Text {
        value: " s1".into(),
        char_trimmed: false,
    }])
    .map_err(|e| e.to_string())?
    .1;

    let cache = RoutingPlanCache::new();
    let slot_of = |plan: RoutePlan| match plan {
        RoutePlan::SingleShard { slot, .. } => slot,
        other => panic!("expected SingleShard, got {other:?}"),
    };
    if slot_of(cache.plan(
        "SELECT * FROM people WHERE k = 'null'",
        &[],
        &legacy,
        None,
        None,
    )) != Some(null_slot)
    {
        return Err("LegacyV1 changed 'null' routing".into());
    }
    if slot_of(cache.plan(
        "SELECT * FROM people WHERE k = 'null'",
        &[],
        &strict,
        None,
        None,
    )) != Some(lit_null_slot)
    {
        return Err("StrictV2 must not collapse literal 'null' to NULL".into());
    }
    if slot_of(cache.plan(
        "SELECT * FROM people WHERE k = ' s1'",
        &[],
        &strict,
        None,
        None,
    )) != Some(spaced_slot)
    {
        return Err("StrictV2 must preserve leading space in text keys".into());
    }

    let payload = b"\\N\t1\nnull\t2\n s1\t3\n";
    let target = CopySplitTarget {
        delimiter: '\t',
        key_col_indices: &[0],
        key_columns: &cfg.tables[0].key_columns,
        table_name: "people",
        function: cfg.default_function,
        snap: &strict,
        session_tenant: None,
    };
    let split = split_copy_rows_by_shard_with_mode(payload, &target, ShardHashMode::StrictV2)
        .map_err(|(c, m)| format!("{c}: {m}"))?;
    let null_shard = strict.shard_for_slot(null_slot).unwrap();
    let lit_null_shard = strict.shard_for_slot(lit_null_slot).unwrap();
    let spaced_shard = strict.shard_for_slot(spaced_slot).unwrap();
    if !split[&null_shard].iter().any(|(r, _)| *r == 1)
        || !split[&lit_null_shard].iter().any(|(r, _)| *r == 2)
        || !split[&spaced_shard].iter().any(|(r, _)| *r == 3)
    {
        return Err(format!(
            "COPY StrictV2 routed rows to wrong shards: {split:?}"
        ));
    }
    Ok(Outcome::Passed)
}

fn check_batch_routing() -> Result<Outcome, String> {
    use heliosdb_proxy::config::{
        KeyFamily, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig, ShardingConfig,
        TableShardClass,
    };
    use heliosdb_proxy::sharding::extractor::{RoutePlan, RoutingPlanCache};
    use heliosdb_proxy::sharding::map::ShardMapSnapshot;

    let keys = Keys::new(2);
    let x = keys.int_after(0, 0);
    let y = keys.int_after(1, x);
    let snap = ShardMapSnapshot::from_config(&ShardingConfig {
        enabled: true,
        shards: vec![
            ShardGroupConfig {
                id: "s0".into(),
                primary: "127.0.0.1:5431".into(),
                slot_ranges: vec![(0, 8191)],
                ..Default::default()
            },
            ShardGroupConfig {
                id: "s1".into(),
                primary: "127.0.0.1:5432".into(),
                slot_ranges: vec![(8192, 16383)],
                ..Default::default()
            },
        ],
        tables: vec![ShardedTableConfig {
            name: "items".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "id".into(),
                family: KeyFamily::Integer,
            }],
            ..Default::default()
        }],
        ..Default::default()
    });
    let cache = RoutingPlanCache::new();
    let refused = |sql: &str| {
        matches!(
            cache.plan(sql, &[], &snap, None, None),
            RoutePlan::Refuse {
                sqlstate: "0A000",
                ..
            }
        )
    };
    for sql in [
        format!("INSERT INTO items (id, amt) VALUES ({x}, 1); INSERT INTO items (id, amt) VALUES ({y}, 1)"),
        format!("INSERT INTO items (id, amt) VALUES ({x} + 1, 1)"),
        format!("INSERT INTO items (id, amt) VALUES (abs({y}), 1)"),
        format!("INSERT INTO items (id, amt) SELECT {y}, amt FROM items WHERE id = {x}"),
        format!("UPDATE items SET id = {y} WHERE id = {x}"),
        format!("DELETE FROM items WHERE NOT (id = {x})"),
        format!("WITH n AS (INSERT INTO items (id, amt) VALUES ({y}, 1) RETURNING id) SELECT id FROM n"),
    ] {
        if !refused(&sql) {
            return Err(format!("expected 0A000 refusal for {sql}"));
        }
    }
    if !matches!(
        cache.plan(
            &format!("BEGIN; INSERT INTO items (id, amt) VALUES ({y}, 1); COMMIT"),
            &[],
            &snap,
            None,
            None
        ),
        RoutePlan::SingleShard {
            shard_idx: 1,
            is_write: true,
            ..
        }
    ) {
        return Err("expected BEGIN; INSERT y; COMMIT to route to shard 1".into());
    }
    if !matches!(
        cache.plan(
            &format!("SELECT id FROM items WHERE id = {x} OR amt > 0"),
            &[],
            &snap,
            None,
            None
        ),
        RoutePlan::ScatterRead { .. }
    ) {
        return Err("expected OR query to scatter instead of single-shard routing".into());
    }
    Ok(Outcome::Passed)
}

fn check_names() -> Result<Outcome, String> {
    let data = Data::new(&Keys::new(DEFAULT_SHARDS));
    for (i, known) in KNOWN.iter().enumerate() {
        if KNOWN[..i].iter().any(|other| other.name == known.name) {
            return Err(format!("{} is there twice", known.name));
        }
        let steps = (known.steps)(&data);
        if !steps.iter().any(|act| act.role == Role::Check) {
            return Err(format!("{} has no step that checks", known.name));
        }
    }
    Ok(Outcome::Passed)
}

/// A defect passes as expected only with the kind it is known for, and not
/// at all once it is gone.
fn check_judge() -> Result<Outcome, String> {
    let example = |expect| known("example", expect, |_| Vec::new());
    let defect = |kind| Shown::Defect(kind, String::new());
    let judged = [
        (true, Fails(Kind::Rows), defect(Kind::Rows)),
        (false, Fails(Kind::Rows), defect(Kind::Tag)),
        (false, Fails(Kind::Rows), defect(Kind::Connection)),
        (false, Fails(Kind::Rows), Shown::Agreed),
        (false, Fails(Kind::Rows), Shown::Refused("example")),
        (true, Fixed, Shown::Agreed),
        (false, Fixed, Shown::Refused("example")),
        (false, Fixed, defect(Kind::Rows)),
        (true, Expect::Refused, Shown::Refused("example")),
        (false, Expect::Refused, Shown::Agreed),
        (false, Expect::Refused, defect(Kind::Rows)),
    ];
    for (i, (passes, expect, shown)) in judged.into_iter().enumerate() {
        if judge(&example(expect), shown).is_ok() != passes {
            return Err(format!("example {} is judged wrong", i + 1));
        }
    }
    Ok(Outcome::Passed)
}
