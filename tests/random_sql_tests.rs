//! Random SQL. An app can send any text, and nothing of it may make fdb panic or end the process.
//!
//! - **Broken text:** statements from the other tests with some words changed, as a user with few
//!   rights. Most fail in the parser or the binder.
//! - **Valid queries:** built from the types of the columns. Each one runs without the optimizer, with
//!   it and each method for its joins, and as a view in memory, which then follows some commits. All
//!   must give the same rows.
//! - **Reads:** conditions, orders and limits that an index can answer, with literals and parameters.
//!   They must give the rows that a scan gives.
//!
//! `FDB_SQL_STEPS` is the number of statements of each kind, `FDB_SQL_SEED` the first seed, and
//! `FDB_SQL_THREADS` the number of threads. Each thread has a seed and a database of its own. With
//! `FDB_SQL_LAST=<directory>`, every statement is written to a file there before it runs, to find the
//! one that ends the process, and a script for each view with wrong contents. For example:
//! `FDB_SQL_STEPS=1000000 cargo test --release --test random_sql_tests -- --nocapture`

mod support;

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fdb::sql::opt::stats::{ForcedJoin, PlanRule};
use fdb::{CancelToken, Database, Error, SqlResult, SqlSession, Value};
use support::{Rng, TestDb, config};

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

// ============================================================================
// Running statements
// ============================================================================

/// The longest time between cancelling a statement and its end, and the statements that took longer
/// than [`LATE`].
#[derive(Default)]
struct Cancelled {
    count: u64,
    slowest: Duration,
    late: Vec<(Duration, String)>,
    /// Those that may wait for the disk, which cancelling does not end.
    slowest_write: Duration,
}

/// The aim on an idle computer.
const LATE: Duration = Duration::from_millis(50);

/// Cancels statements that take too long. One thread for all threads of a test.
#[derive(Default)]
struct Watch {
    running: Mutex<BTreeMap<usize, (Instant, CancelToken)>>,
}

impl Watch {
    fn during<T>(&self, work: impl FnOnce() -> T) -> T {
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(2));
                    let now = Instant::now();
                    for (at, token) in self.running.lock().unwrap().values() {
                        if *at <= now {
                            token.cancel();
                        }
                    }
                }
            });
            struct Done<'a>(&'a std::sync::atomic::AtomicBool);
            impl Drop for Done<'_> {
                fn drop(&mut self) {
                    self.0.store(true, std::sync::atomic::Ordering::Release);
                }
            }
            let _done = Done(&done);
            work()
        })
    }
}

/// What one thread needs to run statements.
struct Runner<'a> {
    thread: usize,
    watch: &'a Watch,
    last: Option<PathBuf>,
    cancelled: Cancelled,
}

impl<'a> Runner<'a> {
    fn new(thread: usize, watch: &'a Watch) -> Self {
        let last = std::env::var_os("FDB_SQL_LAST");
        Self {
            thread,
            watch,
            last: last.map(|dir| PathBuf::from(dir).join(format!("last_{thread}.sql"))),
            cancelled: Cancelled::default(),
        }
    }

    /// Run `work` for `sql` and cancel it after `limit`. `Err` is the text of a panic.
    fn run<T>(
        &mut self,
        session: &mut SqlSession,
        sql: &str,
        limit: Duration,
        work: impl FnOnce(&mut SqlSession) -> T,
    ) -> std::result::Result<T, String> {
        if let Some(path) = &self.last {
            std::fs::write(path, sql).unwrap();
        }
        let token = CancelToken::new();
        session.set_cancel_token(Some(token.clone()));
        let at = Instant::now() + limit;
        (self.watch.running.lock().unwrap()).insert(self.thread, (at, token.clone()));
        let result = catch_unwind(AssertUnwindSafe(|| work(session)));
        let after = Instant::now().saturating_duration_since(at);
        self.watch.running.lock().unwrap().remove(&self.thread);
        if !after.is_zero() {
            let seen = &mut self.cancelled;
            seen.count += 1;
            let first = sql.trim_start().split(' ').next().unwrap_or_default();
            if [
                "CREATE", "INSERT", "UPDATE", "DELETE", "DROP", "MERGE", "TRUNCATE", "ALTER",
            ]
            .contains(&first)
            {
                seen.slowest_write = seen.slowest_write.max(after);
            } else {
                seen.slowest = seen.slowest.max(after);
            }
            if after > LATE && seen.slowest == after {
                seen.late.push((after, sql.chars().take(1500).collect()));
            }
        }
        result.map_err(|panic| {
            let text = panic.downcast_ref::<String>().cloned();
            text.or_else(|| panic.downcast_ref::<&str>().map(|text| text.to_string()))
                .unwrap_or_default()
        })
    }
}

/// Split `steps` among threads, and add up what they return.
fn in_threads<T: Send>(
    default_steps: u64,
    work: impl Fn(u64, u64, &mut Runner<'_>) -> T + Sync,
) -> Vec<(T, Cancelled)> {
    let threads = number("FDB_SQL_THREADS", 4) as usize;
    let steps = number("FDB_SQL_STEPS", default_steps).div_ceil(threads as u64);
    let first = number("FDB_SQL_SEED", 1);
    let watch = Watch::default();
    watch.during(|| {
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|thread| {
                    let (work, watch) = (&work, &watch);
                    scope.spawn(move || {
                        let mut runner = Runner::new(thread, watch);
                        let result = work(first + thread as u64, steps, &mut runner);
                        (result, runner.cancelled)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        })
    })
}

fn report(kind: &str, cancelled: impl IntoIterator<Item = Cancelled>) {
    let mut sum = Cancelled::default();
    for one in cancelled {
        sum.count += one.count;
        sum.slowest = sum.slowest.max(one.slowest);
        sum.slowest_write = sum.slowest_write.max(one.slowest_write);
        sum.late.extend(one.late);
    }
    sum.late.sort();
    println!(
        "{kind}: {} statements were cancelled, the slowest ended after {:?}, and after {:?} if it writes",
        sum.count, sum.slowest, sum.slowest_write,
    );
    for (time, sql) in sum.late.iter().rev().take(10) {
        println!("  {time:?}: {sql}");
    }
    // Generous, because other tests run at the same time.
    assert!(sum.slowest < Duration::from_secs(5), "{:?}", sum.slowest);
}

// ============================================================================
// Broken text
// ============================================================================

/// The words of all SQL statements in the tests.
fn statements() -> Vec<Vec<String>> {
    const FIRST: [&str; 16] = [
        "SELECT ",
        "INSERT ",
        "UPDATE ",
        "DELETE ",
        "CREATE ",
        "DROP ",
        "WITH ",
        "MERGE ",
        "EXPLAIN ",
        "ALTER ",
        "GRANT ",
        "REVOKE ",
        "VALUES ",
        "SHOW ",
        "TRUNCATE ",
        "SET ",
    ];
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut files: Vec<_> = (std::fs::read_dir(dir).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
        .collect();
    files.sort();
    let mut found = Vec::new();
    for file in files {
        for text in literals(&std::fs::read_to_string(file).unwrap()) {
            let text = text.trim_start();
            if FIRST.iter().any(|first| text.starts_with(first)) {
                found.push(words(text));
            }
        }
    }
    found.retain(|words| words.len() < 400);
    assert!(found.len() > 2000, "{}", found.len());
    found
}

/// The string literals of Rust code, roughly. A wrong one does no harm here.
fn literals(code: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = code;
    while let Some(start) = rest.find('"') {
        let mut text = String::new();
        let mut chars = rest[start + 1..].char_indices();
        let mut end = rest.len();
        while let Some((at, c)) = chars.next() {
            match c {
                '"' => {
                    end = start + at + 2;
                    break;
                }
                '\\' => match chars.next() {
                    Some((_, 'n' | '\n')) => text.push(' '),
                    Some((_, c)) => text.push(c),
                    None => {}
                },
                c => text.push(c),
            }
        }
        found.push(text);
        rest = &rest[end..];
    }
    found
}

/// Words, strings and single other characters. Together they are the text again.
fn words(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let in_word = |c: &char| c.is_alphanumeric() || *c == '_';
    let mut words = Vec::new();
    let mut at = 0;
    while at < chars.len() {
        let len = match chars[at] {
            c if in_word(&c) => chars[at..].iter().take_while(|c| in_word(c)).count(),
            '\'' => match chars[at + 1..].iter().position(|c| *c == '\'') {
                Some(len) => len + 2,
                None => chars.len() - at,
            },
            _ => 1,
        };
        words.push(chars[at..at + len].iter().collect());
        at += len;
    }
    words
}

const WORDS: [&str; 88] = [
    "NULL",
    "0",
    "-1",
    "9223372036854775807",
    "-9223372036854775808",
    "18446744073709551616",
    "1e308",
    "1e-400",
    "''",
    "'a'",
    "TRUE",
    "(",
    ")",
    ",",
    "*",
    "/",
    "%",
    "+",
    "-",
    "||",
    "&&",
    "@>",
    "LIKE",
    "IN",
    "BETWEEN",
    "AND",
    "OR",
    "NOT",
    "CASE WHEN",
    "END",
    "CAST(",
    "AS",
    "BIGINT",
    "DECIMAL(38,10)",
    "VARCHAR",
    "DATE",
    "TIMESTAMP",
    "OVER (",
    "PARTITION BY",
    "ORDER BY",
    "LIMIT",
    "OFFSET",
    "GROUP BY",
    "HAVING",
    "UNION ALL",
    "EXCEPT",
    "INTERSECT",
    "JOIN",
    "LEFT JOIN",
    "FULL JOIN",
    "LATERAL",
    "ON",
    "USING (id)",
    "t",
    "u",
    "id",
    "a",
    "b",
    "c",
    "s",
    "d",
    "m",
    "$1",
    "$0",
    "$99999999999",
    "ROWS BETWEEN",
    "INTERVAL",
    "WITH RECURSIVE",
    "DISTINCT",
    "ARRAY[",
    "]",
    "::",
    ";",
    "--",
    "/*",
    "\"",
    "'",
    "X'0",
    "E'\\",
    "\u{1F600}",
    "\u{0}",
    "é",
    "e\u{301}",
    "\u{202E}",
    "\u{FEFF}",
    "ß",
    "İ",
    "\u{10FFFF}",
];

fn break_statement(rng: &mut Rng, all: &[Vec<String>]) -> String {
    let mut text = rng.pick(all);
    // Names of the tests become names that exist.
    for word in &mut text {
        if word.chars().next().is_some_and(char::is_lowercase) && rng.below(3) == 0 {
            *word = rng
                .pick(&["t", "u", "id", "a", "b", "c", "s", "d", "m"])
                .into();
        }
    }
    for _ in 0..rng.below(5) {
        if text.is_empty() {
            break;
        }
        let at = rng.below(text.len());
        match rng.below(8) {
            0 => {
                text.remove(at);
            }
            1 => text.insert(at, text[at].clone()),
            2 => {
                let other = rng.below(text.len());
                text.swap(at, other);
            }
            3..=5 => text[at] = format!(" {} ", rng.pick(&WORDS)),
            6 => {
                let other = &all[rng.below(all.len())];
                let from = rng.below(other.len());
                let to = (from + 1 + rng.below(12)).min(other.len());
                text.splice(at..at, other[from..to].iter().cloned());
            }
            _ => text[at] = strange(rng, &text[at]),
        }
    }
    text.concat()
}

/// Something deep, long or cut off around `word`.
fn strange(rng: &mut Rng, word: &str) -> String {
    // It can be the result of an earlier call.
    let word: &str = &word.chars().take(60).collect::<String>();
    let times = rng.pick(&[2, 60, 130, 1000, 20_000]);
    match rng.below(9) {
        0 => format!("{}{word}{}", "(".repeat(times), ")".repeat(times)),
        1 => format!("{}{word}", "NOT ".repeat(times)),
        2 => format!("{}{word}", "- ".repeat(times)),
        3 => format!("{word}{}", " + 1".repeat(times)),
        4 => format!("{}{word}{}", "(SELECT ".repeat(times), ")".repeat(times)),
        5 => format!(
            "{}{word}{}",
            "CASE WHEN ".repeat(times),
            " THEN 1 END".repeat(times)
        ),
        6 => word.repeat(times.min(1000)),
        7 => format!("\"{}\"", "é".repeat(times)),
        _ => word
            .chars()
            .take(rng.below(word.chars().count() + 1))
            .collect(),
    }
}

/// Counts of statements, and each kind of panic with the shortest statement.
#[derive(Default)]
struct Broken {
    ran: u64,
    succeeded: u64,
    panics: BTreeMap<String, String>,
}

fn store(name: &str) -> TestDb {
    let mut config = config();
    config.max_database_bytes = Some(128 << 20);
    config.exec.memory_limit_bytes = 64 << 20;
    config.exec.max_spill_bytes = Some(64 << 20);
    config.exec.worker_threads = 2;
    let db = TestDb::with_config(name, config);
    let row = |id: u64| {
        let s = if id.is_multiple_of(5) {
            "NULL"
        } else {
            "'text'"
        };
        let (a, m, k) = (id % 7, id.is_multiple_of(2), id % 3);
        format!("({id}, {a}, {id}.5, 'c{id}', {s}, {m}, {k})")
    };
    let rows: Vec<_> = (1..=100).map(row).collect();
    db.sql(&format!(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, b DOUBLE, c VARCHAR, s VARCHAR,
                         d TIMESTAMP, m BOOLEAN, k BIGINT);
         CREATE TABLE u (id BIGINT PRIMARY KEY, a BIGINT, c VARCHAR);
         INSERT INTO t (id, a, b, c, s, m, k) VALUES {};
         INSERT INTO u VALUES (1, 1, 'x'), (2, NULL, 'c2'), (3, 9223372036854775807, 'é');
         CREATE INDEX ta ON t (a)",
        rows.join(", ")
    ));
    db.sql(
        "CREATE USER app;
         GRANT SELECT, INSERT, UPDATE, DELETE ON t TO app WHERE k <> 2;
         GRANT SELECT ON u TO app;
         GRANT CREATE TABLE, CREATE VIEW ON DATABASE TO app",
    );
    db
}

fn broken(seed: u64, steps: u64, all: &[Vec<String>], runner: &mut Runner<'_>) -> Broken {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut seen = Broken::default();
    let mut round = 0;
    while seen.ran < steps {
        // Tables and views pile up, so begin again from time to time.
        round += 1;
        let db = store(&format!("broken_{seed}_{}", round % 2));
        let user = || {
            let mut session = SqlSession::new(Arc::clone(&db));
            session.set_user(Some("app")).unwrap();
            session
        };
        let mut session = user();
        for _ in 0..5000.min(steps - seen.ran) {
            let sql = break_statement(&mut rng, all);
            seen.ran += 1;
            // Some are cancelled right away.
            let limit = Duration::from_millis([0, 20, 100, 100][rng.below(4)]);
            match runner.run(&mut session, &sql, limit, |s| s.execute(&sql).is_ok()) {
                Ok(ok) => seen.succeeded += u64::from(ok),
                Err(panic) => {
                    let shortest = seen.panics.entry(panic).or_insert_with(|| sql.clone());
                    if sql.len() < shortest.len() {
                        *shortest = sql;
                    }
                    session = user();
                }
            }
        }
        drop(session);
    }
    seen
}

#[test]
fn broken_statements_only_fail() {
    let all = statements();
    let results = in_threads(3000, |seed, steps, runner| {
        broken(seed, steps, &all, runner)
    });
    let (seen, cancelled): (Vec<_>, Vec<_>) = results.into_iter().unzip();
    let ran: u64 = seen.iter().map(|seen| seen.ran).sum();
    let succeeded: u64 = seen.iter().map(|seen| seen.succeeded).sum();
    println!("broken text: {ran} statements, {succeeded} succeeded");
    report("broken text", cancelled);
    let mut failed = false;
    for (panic, sql) in seen.iter().flat_map(|seen| &seen.panics) {
        failed = true;
        println!(
            "PANIC {panic}\n  {}",
            sql.chars().take(3000).collect::<String>()
        );
    }
    assert!(!failed);
}

// ============================================================================
// Valid queries
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq)]
enum Type {
    Big,
    Int,
    Double,
    Text,
    Bool,
    Time,
}
use Type::*;

const TYPES: [Type; 6] = [Big, Int, Double, Text, Bool, Time];

impl Type {
    fn name(self) -> &'static str {
        match self {
            Big => "BIGINT",
            Int => "INT",
            Double => "DOUBLE",
            Text => "VARCHAR",
            Bool => "BOOLEAN",
            Time => "TIMESTAMP",
        }
    }
}

#[derive(Debug, Clone)]
struct Column {
    name: String,
    of: Type,
}

/// Builds queries whose rows do not depend on the plan. Wherever an order matters, all columns are
/// part of it, so that only equal rows are left without one.
struct Builder<'a> {
    rng: &'a mut Rng,
    names: usize,
    /// What may still be added. Keeps queries small.
    fuel: i32,
}

/// Whether `=` can compare values of both types.
fn comparable(a: Type, b: Type) -> bool {
    let is_number = |of: Type| matches!(of, Big | Int | Double);
    a == b || (is_number(a) && is_number(b))
}

const TABLES: [(&str, &[(&str, Type)]); 3] = [
    (
        "t",
        &[
            ("id", Big),
            ("a", Big),
            ("i", Int),
            ("f", Double),
            ("s", Text),
            ("m", Bool),
            ("d", Time),
            ("x", Big),
        ],
    ),
    ("u", &[("id", Big), ("a", Big), ("s", Text), ("f", Double)]),
    ("e", &[("id", Big), ("a", Big), ("s", Text)]),
];

impl Builder<'_> {
    fn one_in(&mut self, n: usize) -> bool {
        self.rng.below(n) == 0
    }

    fn name(&mut self, prefix: &str) -> String {
        self.names += 1;
        format!("{prefix}{}", self.names)
    }

    fn literal(&mut self, of: Type) -> String {
        if self.one_in(12) {
            return format!("CAST(NULL AS {})", of.name());
        }
        let extreme = self.one_in(25);
        let small = self.rng.below(12) as i64 - 3;
        match of {
            Big if extreme => self
                .rng
                .pick(&["9223372036854775807", "-9223372036854775807", "4294967296"])
                .into(),
            Big => format!("CAST({small} AS BIGINT)"),
            Int if extreme => "2147483647".into(),
            Int => format!("({small})"),
            Double if extreme => (self.rng)
                .pick(&[
                    "1e308",
                    "-0.0",
                    "CAST('NaN' AS DOUBLE)",
                    "CAST('-Infinity' AS DOUBLE)",
                ])
                .into(),
            Double => format!("({small}.5)"),
            Text => self
                .rng
                .pick(&["''", "'a'", "'b'", "'ab'", "'%a_'", "'é'", "'7'"])
                .into(),
            Bool => self.rng.pick(&["TRUE", "FALSE"]).into(),
            Time => {
                let day = 1 + self.rng.below(5);
                format!("TIMESTAMP '2026-01-0{day} 12:00:00'")
            }
        }
    }

    fn leaf(&mut self, of: Type, scope: &[Column]) -> String {
        let fits: Vec<_> = scope.iter().filter(|column| column.of == of).collect();
        if fits.is_empty() || self.one_in(5) {
            return self.literal(of);
        }
        fits[self.rng.below(fits.len())].name.clone()
    }

    fn expr(&mut self, of: Type, scope: &[Column], depth: usize) -> String {
        self.fuel -= 1;
        if depth == 0 || self.fuel < 0 || self.one_in(3) {
            return self.leaf(of, scope);
        }
        let d = depth - 1;
        // For every type.
        match self.rng.below(12) {
            0 => {
                let (when, a, b) = (
                    self.expr(Bool, scope, d),
                    self.expr(of, scope, d),
                    self.expr(of, scope, d),
                );
                return format!("CASE WHEN {when} THEN {a} ELSE {b} END");
            }
            1 => {
                let function = self.rng.pick(&["COALESCE", "NULLIF", "GREATEST", "LEAST"]);
                let (a, b) = (self.expr(of, scope, d), self.expr(of, scope, d));
                return format!("{function}({a}, {b})");
            }
            2 if self.fuel > 10 => {
                let (sql, _) = self.aggregate_query(of, scope);
                return format!("({sql})");
            }
            _ => {}
        }
        match of {
            Big | Int => match self.rng.below(8) {
                0..=2 => {
                    let op = self.rng.pick(&["+", "-", "&", "|", "#"]);
                    format!(
                        "({} {op} {})",
                        self.expr(of, scope, d),
                        self.expr(of, scope, d)
                    )
                }
                3 => {
                    let small = self.rng.below(4);
                    format!("({} * {small})", self.expr(Int, scope, d)).to_typed(of)
                }
                4 => {
                    let op = self.rng.pick(&["/", "%"]);
                    let (a, b) = (self.expr(of, scope, d), self.expr(of, scope, d));
                    format!("({a} {op} NULLIF({b}, 0))").to_typed(of)
                }
                5 => format!("LENGTH({})", self.expr(Text, scope, d)).to_typed(of),
                6 => format!("SIGN({})", self.expr(of, scope, d)),
                _ => format!("CAST({} AS {})", self.leaf(Int, scope), of.name()),
            },
            Double => match self.rng.below(6) {
                0..=2 => {
                    let op = self.rng.pick(&["+", "-", "*"]);
                    let (a, b) = (self.expr(Double, scope, d), self.expr(Double, scope, d));
                    format!("({a} {op} {b})")
                }
                3 => format!("CAST({} AS DOUBLE)", self.expr(Big, scope, d)),
                4 => {
                    let function = self.rng.pick(&["FLOOR", "CEIL", "ROUND", "ABS", "SIGN"]);
                    format!("{function}({})", self.expr(Double, scope, d))
                }
                _ => format!("SQRT(ABS({}))", self.expr(Double, scope, d)),
            },
            Text => match self.rng.below(5) {
                0 => format!(
                    "({} || {})",
                    self.expr(Text, scope, d),
                    self.expr(Text, scope, d)
                ),
                1 => {
                    let function = self.rng.pick(&["UPPER", "LOWER", "TRIM"]);
                    format!("{function}({})", self.expr(Text, scope, d))
                }
                2 => {
                    let (from, len) = (self.rng.below(5) as i64 - 1, self.rng.below(4));
                    format!("SUBSTRING({}, {from}, {len})", self.expr(Text, scope, d))
                }
                3 => {
                    let of = self.rng.pick(&TYPES);
                    format!("CAST({} AS VARCHAR)", self.expr(of, scope, d))
                }
                _ => {
                    let (a, b) = (self.expr(Text, scope, d), self.expr(Big, scope, d));
                    format!("CONCAT({a}, {b})")
                }
            },
            Bool => self.condition(scope, d),
            Time => {
                let interval = self.rng.pick(&["1 hour", "-2 days", "30 minutes"]);
                format!("({} + INTERVAL '{interval}')", self.leaf(Time, scope))
            }
        }
    }

    fn condition(&mut self, scope: &[Column], depth: usize) -> String {
        let of = self.rng.pick(&TYPES);
        match self.rng.below(14) {
            0..=3 => {
                let op = self.rng.pick(&["=", "=", "<>", "<", "<=", ">", ">="]);
                // Numbers of different types can be compared.
                let other = match of {
                    Big | Int | Double => self.rng.pick(&[Big, Int, Double]),
                    of => of,
                };
                let (a, b) = (self.expr(of, scope, depth), self.expr(other, scope, depth));
                format!("({a} {op} {b})")
            }
            4 => format!(
                "({} AND {})",
                self.both(scope, depth),
                self.both(scope, depth)
            ),
            5 => format!(
                "({} OR {})",
                self.both(scope, depth),
                self.both(scope, depth)
            ),
            6 => format!("(NOT {})", self.both(scope, depth)),
            7 => {
                let not = self.rng.pick(&["", "NOT "]);
                format!("({} IS {not}NULL)", self.expr(of, scope, depth))
            }
            8 => {
                let (x, lo, hi) = (
                    self.expr(of, scope, depth),
                    self.leaf(of, scope),
                    self.literal(of),
                );
                let not = self.rng.pick(&["", "NOT "]);
                format!("({x} {not}BETWEEN {lo} AND {hi})")
            }
            9 => {
                let list: Vec<_> = (0..1 + self.rng.below(4))
                    .map(|_| self.literal(of))
                    .collect();
                let not = self.rng.pick(&["", "NOT "]);
                format!(
                    "({} {not}IN ({}))",
                    self.expr(of, scope, depth),
                    list.join(", ")
                )
            }
            10 => {
                let like = self.rng.pick(&["LIKE", "NOT LIKE", "ILIKE"]);
                let pattern = self
                    .rng
                    .pick(&["'%a%'", "'a_'", "'%'", "''", "'_'", "'%1'"]);
                format!("({} {like} {pattern})", self.expr(Text, scope, depth))
            }
            11 => {
                let not = self.rng.pick(&["", "NOT "]);
                let (a, b) = (self.expr(of, scope, depth), self.leaf(of, scope));
                format!("({a} IS {not}DISTINCT FROM {b})")
            }
            _ if self.fuel < 10 => self.leaf(Bool, scope),
            12 => {
                let not = self.rng.pick(&["", "NOT "]);
                let sql = self.query(&[of], scope, 1);
                format!("({not}EXISTS ({sql}))")
            }
            _ => {
                let test = self
                    .rng
                    .pick(&["IN", "NOT IN", "= ANY", "< ALL", ">= ANY", "<> ALL"]);
                let left = self.expr(of, scope, depth);
                let sql = self.query(&[of], scope, 1);
                format!("({left} {test} ({sql}))")
            }
        }
    }

    fn both(&mut self, scope: &[Column], depth: usize) -> String {
        self.expr(Bool, scope, depth)
    }

    /// The columns that a subquery sees of the query around it.
    fn outer(&mut self, scope: &[Column]) -> Vec<Column> {
        if self.one_in(3) {
            scope.to_vec()
        } else {
            Vec::new()
        }
    }

    /// One row with one value.
    fn aggregate_query(&mut self, of: Type, scope: &[Column]) -> (String, Type) {
        let mut inner = self.outer(scope);
        let (from, columns) = self.from(1);
        inner.extend(columns.iter().cloned());
        let value = self.aggregate(of, &columns);
        let filter = self.where_clause(&inner);
        (format!("SELECT {value} FROM {from}{filter}"), of)
    }

    /// An aggregate that returns `of`.
    fn aggregate(&mut self, of: Type, scope: &[Column]) -> String {
        let distinct = if self.one_in(5) { "DISTINCT " } else { "" };
        let filter = if self.one_in(5) {
            format!(" FILTER (WHERE {})", self.expr(Bool, scope, 1))
        } else {
            String::new()
        };
        let value = match (of, self.rng.below(4)) {
            (Big, 0) => "COUNT(*)".into(),
            (Big, 1) => {
                let any = self.rng.pick(&TYPES);
                format!("COUNT({distinct}{})", self.expr(any, scope, 1))
            }
            (Big, 2) => format!("SUM({distinct}{})", self.expr(Int, scope, 1)),
            (Double, 0) => format!("SUM({distinct}{})", self.expr(Double, scope, 1)),
            (Double, 1) => format!("AVG({distinct}{})", self.expr(Big, scope, 1)),
            (Text, 0) => {
                let (value, by) = (self.leaf(Text, scope), self.leaf(Big, scope));
                format!("STRING_AGG({value}, ',' ORDER BY {by}, {value})")
            }
            (Bool, 0 | 1) => {
                let function = self.rng.pick(&["BOOL_AND", "BOOL_OR"]);
                format!("{function}({})", self.expr(Bool, scope, 1))
            }
            (of, 3) => {
                let function = self.rng.pick(&["ARG_MIN", "ARG_MAX"]);
                let (value, by) = (self.expr(of, scope, 1), self.leaf(Big, scope));
                format!("{function}({value}, {by})")
            }
            (of, _) => {
                let function = self.rng.pick(&["MIN", "MAX"]);
                format!("{function}({distinct}{})", self.expr(of, scope, 1))
            }
        };
        format!("{value}{filter}")
    }

    fn source(&mut self, depth: usize) -> (String, Vec<Column>) {
        self.fuel -= 2;
        let alias = self.name("r");
        let named = |of: &[(String, Type)]| {
            (of.iter())
                .map(|(name, of)| Column {
                    name: format!("{alias}.{name}"),
                    of: *of,
                })
                .collect::<Vec<_>>()
        };
        match self.rng.below(13) {
            0..=2 if depth > 0 && self.fuel > 10 => {
                let types = self.types();
                let sql = self.query(&types, &[], depth - 1);
                let columns: Vec<_> = (types.iter().enumerate())
                    .map(|(i, of)| (format!("c{i}"), *of))
                    .collect();
                (format!("({sql}) AS {alias}"), named(&columns))
            }
            3 => {
                let to = self.rng.below(6);
                (
                    format!("generate_series(1, {to}) AS {alias}(n)"),
                    named(&[("n".into(), Big)]),
                )
            }
            4 => {
                let (a, b) = (self.literal(Big), self.literal(Text));
                (
                    format!("(VALUES ({a}, {b}), (2, 'a')) AS {alias}(v, w)"),
                    named(&[("v".into(), Big), ("w".into(), Text)]),
                )
            }
            // Grouped twice, by columns that keep their names.
            5 => {
                let (table, columns) = self.rng.pick(&TABLES);
                let (key, of) = self.rng.pick(columns);
                let (other, _) = self.rng.pick(columns);
                let inner = self.rng.pick(&["COUNT(*)", "MAX(a)", "COUNT(DISTINCT s)"]);
                let outer = self.rng.pick(&["COUNT(*)", "MAX(n)", "MIN(n)"]);
                let keys = match key == other {
                    true => key.to_string(),
                    false => format!("{other}, {key}"),
                };
                let sql = format!("SELECT {keys}, {inner} AS n FROM {table} GROUP BY {keys}");
                let sql = format!("SELECT {key}, {outer} AS n FROM ({sql}) AS g GROUP BY {key}");
                (
                    format!("({sql}) AS {alias}"),
                    named(&[(key.into(), of), ("n".into(), Big)]),
                )
            }
            _ => {
                let (table, columns) = self.rng.pick(&[TABLES[0], TABLES[0], TABLES[1], TABLES[2]]);
                let columns: Vec<_> = (columns.iter())
                    .map(|(name, of)| (name.to_string(), *of))
                    .collect();
                (format!("{table} AS {alias}"), named(&columns))
            }
        }
    }

    /// The right side of a `LEFT JOIN` that mostly finds at most one row, with its condition. If
    /// nobody reads its columns, the join can go away.
    fn one_row_each(&mut self, scope: &[Column]) -> (String, Vec<Column>, String) {
        let alias = self.name("o");
        let (table, columns) = self.rng.pick(&TABLES);
        let (key, of) = self.rng.pick(columns);
        let sql = self.rng.pick(&[
            format!("SELECT {key} AS k, COUNT(*) AS n FROM {table} GROUP BY {key}"),
            format!("SELECT {key} AS k, COUNT(*) AS n FROM {table} GROUP BY {key}, id"),
            format!("SELECT DISTINCT {key} AS k, 7 AS n FROM {table}"),
            format!("SELECT MAX({key}) AS k, COUNT(*) AS n FROM {table}"),
            format!("SELECT {key} AS k, id AS n FROM {table} ORDER BY id LIMIT 1"),
            format!("SELECT {key} AS k, id AS n FROM {table}"),
        ]);
        let of = if key == "m" && sql.contains("MAX") {
            None
        } else {
            Some(of)
        };
        let same: Vec<_> = scope
            .iter()
            .filter(|column| of.is_some_and(|of| comparable(column.of, of)))
            .collect();
        let on = match same.is_empty() || self.one_in(4) {
            true => "TRUE".into(),
            false => {
                let left = &self.rng.pick(&same).name;
                let equal = self.rng.pick(&["=", "=", "IS NOT DISTINCT FROM"]);
                format!("{alias}.k {equal} {left}")
            }
        };
        let mut added = vec![Column {
            name: format!("{alias}.n"),
            of: Big,
        }];
        added.extend(of.map(|of| Column {
            name: format!("{alias}.k"),
            of,
        }));
        (format!("({sql}) AS {alias}"), added, on)
    }

    fn from(&mut self, depth: usize) -> (String, Vec<Column>) {
        let (mut sql, mut columns) = self.source(depth);
        for _ in 0..[0, 0, 0, 1, 1, 2][self.rng.below(6)] {
            if self.fuel < 0 {
                break;
            }
            if self.one_in(5) {
                let (right, more, on) = self.one_row_each(&columns);
                sql = format!("{sql} LEFT JOIN {right} ON {on}");
                columns.extend(more);
                continue;
            }
            let times: Vec<_> = columns.iter().filter(|c| c.of == Time).cloned().collect();
            if !times.is_empty() && self.one_in(6) {
                let (left, alias) = (self.rng.pick(&times).name, self.name("t"));
                let more: Vec<_> = (TABLES[0].1.iter())
                    .map(|(name, of)| Column {
                        name: format!("{alias}.{name}"),
                        of: *of,
                    })
                    .collect();
                let on = match columns.iter().find(|column| column.of == Big) {
                    Some(column) if self.one_in(2) => format!(" ON {} = {alias}.a", column.name),
                    _ => String::new(),
                };
                sql = format!(
                    "{sql} ASOF JOIN t AS {alias} MATCH_CONDITION ({left} >= {alias}.d){on}"
                );
                columns.extend(more);
                continue;
            }
            let (right, more) = self.source(depth);
            let kind = self
                .rng
                .pick(&["JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]);
            // An equality first, as most joins have.
            let keys: Vec<_> = (columns.iter())
                .flat_map(|left| more.iter().map(move |right| (left, right)))
                .filter(|(left, right)| comparable(left.of, right.of) && left.of != Bool)
                .map(|(left, right)| format!("{} = {}", left.name, right.name))
                .collect();
            let mut on = match keys.is_empty() {
                true => "TRUE".into(),
                false => self.rng.pick(&keys),
            };
            columns.extend(more);
            // Subqueries are not supported there.
            let inner = !kind.starts_with("RIGHT") && !kind.starts_with("FULL");
            if inner && self.one_in(4) {
                on = format!("{on} AND {}", self.expr(Bool, &columns, 1));
            }
            sql = format!("{sql} {kind} {right} ON {on}");
        }
        (sql, columns)
    }

    fn where_clause(&mut self, scope: &[Column]) -> String {
        match self.one_in(3) {
            true => String::new(),
            false => format!(" WHERE {}", self.expr(Bool, scope, 2)),
        }
    }

    fn types(&mut self) -> Vec<Type> {
        (0..1 + self.rng.below(3))
            .map(|_| self.rng.pick(&TYPES))
            .collect()
    }

    fn select(&mut self, values: &[String]) -> String {
        let columns: Vec<_> = (values.iter().enumerate())
            .map(|(i, value)| format!("{value} AS c{i}"))
            .collect();
        columns.join(", ")
    }

    /// A query with the columns `c0`, `c1` and so on, of these types.
    fn query(&mut self, types: &[Type], scope: &[Column], depth: usize) -> String {
        self.fuel -= 1;
        if depth > 0 && self.fuel > 20 && self.one_in(8) {
            let (a, b) = (
                self.query(types, scope, depth - 1),
                self.query(types, scope, depth - 1),
            );
            let op = self.rng.pick(&[
                "UNION",
                "UNION ALL",
                "EXCEPT",
                "INTERSECT",
                "EXCEPT ALL",
                "INTERSECT ALL",
            ]);
            return format!("({a}) {op} ({b})");
        }
        // Two readers of the same rows.
        if depth > 0 && self.fuel > 15 && self.one_in(12) {
            let name = self.name("w");
            let sql = self.query(types, scope, depth - 1);
            let how = self.rng.pick(&["", "MATERIALIZED ", "NOT MATERIALIZED "]);
            let kind = self.rng.pick(&["JOIN", "LEFT JOIN", "FULL JOIN"]);
            let columns: Vec<_> = (0..types.len())
                .map(|i| format!("{}.c{i} AS c{i}", self.rng.pick(&["a", "b"])))
                .collect();
            let filter = match types[0] {
                Big | Int => self
                    .rng
                    .pick(&["", " WHERE a.c0 > 1", " WHERE b.c0 IS NULL"]),
                _ => "",
            };
            return format!(
                "WITH {name} AS {how}({sql}) SELECT {} FROM {name} AS a {kind} {name} AS b
                 ON a.c0 = b.c0{filter}",
                columns.join(", ")
            );
        }
        if depth > 0 && self.one_in(20) && types == [Big] {
            let name = self.name("w");
            let to = 3 + self.rng.below(20);
            let union = self.rng.pick(&["UNION", "UNION ALL"]);
            return format!(
                "WITH RECURSIVE {name}(n) AS (SELECT id FROM u WHERE id < 5 {union}
                 SELECT n + 1 FROM {name} WHERE n < {to}) SELECT n AS c0 FROM {name}"
            );
        }
        let mut seen = self.outer(scope);
        let (from, columns) = self.from(depth);
        seen.extend(columns.iter().cloned());
        let filter = self.where_clause(&seen);
        let all: Vec<_> = columns.iter().map(|column| column.name.clone()).collect();
        match self.rng.below(6) {
            0 | 1 => {
                let keys: Vec<_> = (0..self.rng.below(3))
                    .map(|_| {
                        let of = self.rng.pick(&TYPES);
                        (self.leaf(of, &columns), of)
                    })
                    .filter(|(key, _)| all.contains(key))
                    .collect();
                let values: Vec<_> = (types.iter())
                    .map(|of| match keys.iter().find(|(_, key)| key == of) {
                        Some((key, _)) if !self.one_in(3) => key.clone(),
                        _ => self.aggregate(*of, &columns),
                    })
                    .collect();
                let mut sql = format!("SELECT {} FROM {from}{filter}", self.select(&values));
                if !keys.is_empty() {
                    let keys: Vec<_> = keys.iter().map(|(key, _)| key.as_str()).collect();
                    sql += &format!(" GROUP BY {}", keys.join(", "));
                    if self.one_in(3) {
                        let count = self.rng.below(3);
                        sql += &format!(" HAVING COUNT(*) > {count}");
                    }
                }
                sql
            }
            2 => {
                // Only one window: which of two equal rows comes first can differ between windows.
                let at = self.rng.below(types.len());
                let mut values = Vec::new();
                for (i, of) in types.iter().enumerate() {
                    values.push(match i == at {
                        true => self.window(*of, &columns),
                        false => self.expr(*of, &columns, 1),
                    });
                }
                format!("SELECT {} FROM {from}{filter}", self.select(&values))
            }
            kind => {
                let values: Vec<_> = types.iter().map(|of| self.expr(*of, &seen, 2)).collect();
                let distinct = if self.one_in(6) { "DISTINCT " } else { "" };
                let columns = self.select(&values);
                let mut sql = format!("SELECT {distinct}{columns} FROM {from}{filter}");
                if kind == 3 {
                    let direction = self.rng.pick(&["", " DESC", " NULLS FIRST"]);
                    let order: Vec<_> = (1..=types.len())
                        .map(|i| format!("{i}{direction}"))
                        .collect();
                    let limit = self.rng.below(8);
                    sql += &format!(" ORDER BY {} LIMIT {limit}", order.join(", "));
                    if self.one_in(3) {
                        sql += &format!(" OFFSET {}", self.rng.below(4));
                    }
                }
                sql
            }
        }
    }

    fn window(&mut self, of: Type, scope: &[Column]) -> String {
        let all: Vec<_> = scope.iter().map(|column| column.name.as_str()).collect();
        let partition = match self.one_in(2) {
            true => {
                let of = self.rng.pick(&TYPES);
                format!("PARTITION BY {} ", self.leaf(of, scope))
            }
            false => String::new(),
        };
        let direction = self.rng.pick(&["", " DESC"]);
        let first = self.leaf(Big, scope);
        let order = format!("ORDER BY {first}{direction}, {}", all.join(", "));
        let value = self.expr(of, scope, 1);
        let number = self.rng.below(3);
        let frame = match self.rng.below(4) {
            0 => format!(" ROWS BETWEEN {number} PRECEDING AND 1 FOLLOWING"),
            1 => " ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING".into(),
            _ => String::new(),
        };
        match (of, self.rng.below(5)) {
            (Big, 0) => {
                let function =
                    self.rng
                        .pick(&["ROW_NUMBER()", "RANK()", "DENSE_RANK()", "NTILE(3)"]);
                format!("{function} OVER ({partition}{order})")
            }
            (Big, 1) => {
                let value = self.leaf(Int, scope);
                format!("SUM({value}) OVER ({partition}{order}{frame})")
            }
            (Double, 0) => format!("AVG({value}) OVER ({partition}{order}{frame})"),
            (_, 2) => {
                let function = self.rng.pick(&["LAG", "LEAD"]);
                format!("{function}({value}, {number}) OVER ({partition}{order})")
            }
            (_, 3) => {
                let function = self.rng.pick(&["FIRST_VALUE", "LAST_VALUE"]);
                format!("{function}({value}) OVER ({partition}{order}{frame})")
            }
            _ => {
                let function = self.rng.pick(&["MIN", "MAX"]);
                format!("{function}({value}) OVER ({partition}{order}{frame})")
            }
        }
    }
}

trait ToTyped {
    /// `BIGINT` results also where `INT` is needed.
    fn to_typed(self, of: Type) -> String;
}

impl ToTyped for String {
    fn to_typed(self, of: Type) -> String {
        format!("CAST({self} AS {})", of.name())
    }
}

/// Rows with their number, independent of the order.
type Bag = BTreeMap<String, usize>;

fn bag(result: Result<SqlResult, Error>) -> Result<Bag, Error> {
    let SqlResult::Query { rows, .. } = result? else {
        panic!("expected rows")
    };
    let mut bag = Bag::new();
    for row in rows {
        *bag.entry(format!("{row:?}")).or_default() += 1;
    }
    Ok(bag)
}

fn row_of_t(rng: &mut Rng, id: usize) -> String {
    let mut value = |of: usize| {
        if rng.below(6) == 0 {
            return "NULL".into();
        }
        match of {
            0 => format!("{}", rng.below(8)),
            1 => format!("{}", rng.below(5) as i64 - 2),
            2 => (rng.pick(&[
                "0.0",
                "-0.0",
                "1.5",
                "2.0",
                "-3.25",
                "1e300",
                "CAST('NaN' AS DOUBLE)",
            ]))
            .into(),
            3 => rng
                .pick(&["''", "'a'", "'b'", "'ab'", "'é'", "'A'", "'7'"])
                .into(),
            4 => rng.pick(&["TRUE", "FALSE"]).to_string(),
            5 => format!("TIMESTAMP '2026-01-0{} 12:00:00'", 1 + rng.below(6)),
            _ => (rng.pick(&[
                "0",
                "1",
                "-1",
                "9223372036854775807",
                "-9223372036854775807",
            ]))
            .into(),
        }
    };
    let values: Vec<String> = (0..7).map(&mut value).collect();
    format!("({id}, {})", values.join(", "))
}

fn change(rng: &mut Rng, next: &mut usize) -> String {
    let id = 1 + rng.below(*next);
    match rng.below(5) {
        0 | 1 => {
            *next += 1;
            format!("INSERT INTO t VALUES {}", row_of_t(rng, *next))
        }
        2 => format!("UPDATE t SET a = {}, i = 1 WHERE id = {id}", rng.below(8)),
        3 => format!(
            "UPDATE u SET a = {}, s = 'b' WHERE id = {}",
            rng.below(8),
            rng.below(8)
        ),
        _ => format!("DELETE FROM t WHERE id = {id}"),
    }
}

/// A query that joins `t` with the rows of `view`, which has columns of these types.
fn view_over(rng: &mut Rng, types: &[Type], view: &str) -> String {
    let column = match types[0] {
        Big => rng.pick(&["a", "i", "f"]),
        Int => rng.pick(&["i", "a", "f"]),
        Double => "f",
        Text => "s",
        Bool => "m",
        Time => "d",
    };
    let count = rng.pick(&["", ", o.n AS c1"]);
    format!(
        "SELECT a.id AS c0{count} FROM t AS a LEFT JOIN
         (SELECT c0 AS k, COUNT(*) AS n FROM {view} GROUP BY c0) AS o ON o.k = a.{column}"
    )
}

#[derive(Default)]
struct Valid {
    ran: u64,
    succeeded: u64,
    /// Compared as a view after commits.
    views: u64,
    /// Plans with a forced lookup in an index.
    lookups: u64,
    errors: BTreeMap<String, u64>,
    /// How many plans change without a rule of the planner.
    rules: BTreeMap<String, u64>,
    wrong: Vec<(String, String)>,
}

fn valid(seed: u64, steps: u64, runner: &mut Runner<'_>) -> Valid {
    const LIMIT: Duration = Duration::from_millis(300);
    const VIEWS: usize = 6;
    const QUERIES: usize = 24;
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut seen = Valid::default();
    let mut round = 0;
    while seen.ran < steps && seen.wrong.len() < 20 {
        round += 1;
        let mut config = config();
        config.exec.worker_threads = 1 + round % 2;
        let db = TestDb::with_config(&format!("valid_{seed}_{}", round % 2), config);
        let mut next = 25;
        let rows: Vec<_> = (1..=next).map(|id| row_of_t(&mut rng, id)).collect();
        // Everything that changed the tables, to repeat a wrong result.
        let mut history = vec![format!(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, i INT, f DOUBLE, s VARCHAR, m BOOLEAN,
                             d TIMESTAMP, x BIGINT);
             CREATE TABLE u (id BIGINT PRIMARY KEY, a BIGINT, s VARCHAR, f DOUBLE);
             CREATE TABLE e (id BIGINT PRIMARY KEY, a BIGINT, s VARCHAR);
             INSERT INTO t VALUES {};
             INSERT INTO u VALUES (1, 1, 'a', 1.5), (2, 2, 'b', NULL), (3, NULL, 'ab', -0.0),
                                  (4, 2, NULL, 0.0), (5, 7, 'é', 2.0), (6, 1, 'a', 1.5);",
            rows.join(", ")
        )];
        if rng.below(2) == 0 {
            history.push("CREATE INDEX ta ON t (a); CREATE INDEX us ON u (s, a)".into());
        }
        history.iter().for_each(|sql| db.sql(sql));
        let mut session = SqlSession::new(Arc::clone(&db));
        for _ in 0..100 {
            let mut views = Vec::new();
            for number in 0..QUERIES {
                let mut builder = Builder {
                    rng: &mut rng,
                    names: 0,
                    fuel: 60,
                };
                let types = builder.types();
                let sql = builder.query(&types, &[], 2);
                seen.ran += 1;
                match all_plans(runner, &db, &mut session, &sql, LIMIT, &mut seen.lookups) {
                    Ok(Ok(_)) => seen.succeeded += 1,
                    Ok(Err(error)) if error.to_string().contains("PlanGraph") => {
                        seen.wrong.push((sql, error.to_string()));
                        continue;
                    }
                    Ok(Err(error)) => {
                        let text: String = error.to_string().chars().take(70).collect();
                        *seen.errors.entry(text).or_default() += 1;
                        continue;
                    }
                    Err(wrong) => {
                        seen.wrong.push((sql, wrong));
                        session = SqlSession::new(Arc::clone(&db));
                        continue;
                    }
                }
                if number >= VIEWS {
                    continue;
                }
                // Also a view that reads this one, and maybe does not need it.
                let upper = view_over(&mut rng, &types, &format!("v{number}"));
                let upper_query =
                    upper.replace(&format!("FROM v{number} "), &format!("FROM ({sql}) AS q "));
                for (name, definition, query) in [
                    (format!("v{number}"), sql.clone(), sql),
                    (format!("w{number}"), upper, upper_query),
                ] {
                    let refresh = rng.pick(&["", "REFRESH ASYNC "]);
                    let create = format!(
                        "CREATE MATERIALIZED VIEW {name} IN MEMORY (limit_bytes = 33554432) {refresh}AS {definition}"
                    );
                    match runner.run(&mut session, &create, LIMIT, |s| s.execute(&create)) {
                        Ok(Ok(_)) => views.push((name, create, query)),
                        Ok(Err(
                            Error::ViewNotIncremental(_)
                            | Error::Unsupported(_)
                            | Error::ViewMemoryExceeded { .. }
                            | Error::Cancelled
                            // Another order of the conditions.
                            | Error::SqlExec(_),
                        )) => break,
                        Ok(Err(error)) => {
                            seen.wrong.push((create, error.to_string()));
                            break;
                        }
                        Err(panic) => {
                            seen.wrong.push((create, format!("PANIC {panic}")));
                            session = SqlSession::new(Arc::clone(&db));
                            break;
                        }
                    }
                }
            }
            let before = history.len();
            for _ in 0..3 {
                let sql = change(&mut rng, &mut next);
                db.sql(&sql);
                history.push(sql);
            }
            let head = db.latest_commit_ts();
            // Views over views come after the views that they read.
            for (name, create, sql) in views.into_iter().rev() {
                // An error also shows when the view is read.
                let _ = db.wait_for_view_commit_ts(&name, head, Some(Duration::from_secs(20)));
                let select = format!("SELECT * FROM {name}");
                let read = runner.run(&mut session, &select, LIMIT, |s| bag(s.execute(&select)));
                // Without the rules that the view has used as well.
                let query = runner.run(&mut session, &sql, LIMIT, |s| {
                    let plan = s.prepare_unoptimized(&sql)?;
                    bag(s.execute_prepared(&plan, &[]))
                });
                match (read, query) {
                    (Ok(Ok(view)), Ok(Ok(query))) if view != query => {
                        let after = history[before..].join("; ");
                        if let Some(path) = &runner.last {
                            let (old, new) = history.split_at(before);
                            let (old, new) = (old.join(";\n"), new.join(";\n"));
                            let read = format!("SELECT * FROM {name};\n{sql}");
                            let script = format!("{old};\n{create};\n{new};\n{read};\n");
                            let number = seen.wrong.len();
                            std::fs::write(path.with_extension(format!("wrong{number}")), script)
                                .unwrap();
                        }
                        let wrong = format!(
                            "after {after}\n    {create}\n    view {view:?}\n    query {query:?}"
                        );
                        seen.wrong.push((sql, wrong));
                    }
                    (Ok(Ok(_)), Ok(Ok(_))) => seen.views += 1,
                    (Err(panic), _) | (_, Err(panic)) => {
                        seen.wrong.push((sql, format!("PANIC {panic}")));
                        session = SqlSession::new(Arc::clone(&db));
                    }
                    (Ok(Err(Error::ViewEvicted { reason, .. })), _)
                        if matches!(reason, fdb::EvictionReason::Panicked(_)) =>
                    {
                        seen.wrong.push((sql, format!("evicted: {reason}")));
                    }
                    // A new row can make either of them fail.
                    _ => {}
                }
                db.sql(&format!("DROP MATERIALIZED VIEW {name}"));
            }
            if seen.ran >= steps {
                break;
            }
        }
        drop(session);
    }
    seen
}

/// The rows of `sql`, or how two of its plans disagree: without the optimizer, and with it and each
/// method for the joins. If only one of them fails while it runs, that is allowed: the
/// optimizer may change the order in which conditions are evaluated. But each has to get a plan.
fn all_plans(
    runner: &mut Runner<'_>,
    db: &Database,
    session: &mut SqlSession,
    sql: &str,
    limit: Duration,
    lookups: &mut u64,
) -> Result<Result<Bag, Error>, String> {
    // Whether there was a plan, and the rows.
    let mut run = |method: Option<ForcedJoin>| {
        db.set_join_method_for_tests(method.unwrap_or_default());
        let result = runner.run(session, sql, limit, |session| {
            let plan = match method {
                Some(_) => session.prepare(sql),
                None => session.prepare_unoptimized(sql),
            };
            let plan = match plan {
                Ok(plan) => plan,
                Err(error) => return (false, Err(error)),
            };
            if matches!(
                method,
                Some(ForcedJoin::LookUpLeft | ForcedJoin::LookUpRight)
            ) {
                *lookups += plan.plan().explain().contains("IndexNestedLoopJoin [") as u64;
            }
            (true, bag(session.execute_prepared(&plan, &[])))
        });
        db.set_join_method_for_tests(ForcedJoin::No);
        result
    };
    let (has_plan, plain) =
        run(None).map_err(|panic| format!("PANIC without the optimizer {panic}"))?;
    let mut chosen = None;
    for method in [
        ForcedJoin::No,
        ForcedJoin::Hash,
        ForcedJoin::LookUpLeft,
        ForcedJoin::LookUpRight,
    ] {
        let (found_plan, optimized) =
            run(Some(method)).map_err(|panic| format!("PANIC {method:?} {panic}"))?;
        if let Err(error) = &optimized
            && !matches!(error, Error::Cancelled)
            && ((has_plan && !found_plan)
                || matches!(error, Error::IndexIdNotFound(_))
                || error.to_string().contains("PlanGraph"))
        {
            return Err(format!("{method:?} fails: {error}"));
        }
        if let (Ok(a), Ok(b)) = (&optimized, &plain)
            && a != b
        {
            return Err(format!("\n    {method:?} {a:?}\n    plain {b:?}"));
        }
        chosen.get_or_insert(optimized);
    }
    match (chosen.unwrap(), plain) {
        (Ok(rows), Ok(_)) => Ok(Ok(rows)),
        (Err(error), _) | (_, Err(error)) => Ok(Err(error)),
    }
}

#[test]
fn valid_queries_give_the_same_rows_with_every_plan_and_as_views() {
    let results = in_threads(1300, valid);
    let (seen, cancelled): (Vec<_>, Vec<_>) = results.into_iter().unzip();
    let sum = |f: fn(&Valid) -> u64| seen.iter().map(f).sum::<u64>();
    let (ran, succeeded, views) = (sum(|s| s.ran), sum(|s| s.succeeded), sum(|s| s.views));
    let lookups = sum(|s| s.lookups);
    println!(
        "valid queries: {ran}, {succeeded} succeeded, {views} compared as views, {lookups} lookups"
    );
    let mut errors = BTreeMap::<&str, u64>::new();
    for (error, count) in seen.iter().flat_map(|seen| &seen.errors) {
        *errors.entry(error).or_default() += count;
    }
    let mut errors: Vec<_> = errors.into_iter().collect();
    errors.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
    for (error, count) in errors.iter().take(12) {
        println!("  {count} {error}");
    }
    report("valid queries", cancelled);
    let mut wrong: Vec<_> = seen.iter().flat_map(|seen| &seen.wrong).collect();
    wrong.sort_by_key(|(sql, _)| sql.len());
    // The shortest ones of each kind.
    let mut kinds = BTreeMap::<String, usize>::new();
    for (sql, how) in &wrong {
        let kind = how.chars().filter(|c| c.is_alphabetic() || *c == ' ');
        let shown = kinds.entry(kind.take(40).collect()).or_default();
        *shown += 1;
        if *shown <= 4 {
            let how: String = how.chars().take(1500).collect();
            println!("WRONG {sql}\n  {how}");
        }
    }
    assert!(wrong.is_empty(), "{} queries", wrong.len());
    assert!(succeeded * 2 > ran, "{succeeded} of {ran}");
    assert!(views * 8 > ran, "{views} of {ran}");
    assert!(lookups * 20 > ran, "{lookups} of {ran}");
}

// ============================================================================
// Reads that an index can answer
// ============================================================================

/// Builds conditions and orders over the columns of `r` and `l`, as an index can use them.
struct Reads<'a> {
    rng: &'a mut Rng,
    /// Values that are parameters instead of literals.
    params: Vec<Value>,
}

/// The columns of `r`, without its key `id`.
const READ_COLUMNS: [(&str, Type); 6] = [
    ("a", Big),
    ("b", Int),
    ("f", Double),
    ("s", Text),
    ("d", Time),
    ("x", Big),
];

impl Reads<'_> {
    fn one_in(&mut self, n: usize) -> bool {
        self.rng.below(n) == 0
    }

    fn column(&mut self) -> (&'static str, Type) {
        self.rng.pick(&READ_COLUMNS)
    }

    /// A value as in the rows of `r`, and rarely one that is in none of them.
    fn raw(&mut self, of: Type) -> (String, Value) {
        let small = self.rng.below(9) as i64 - 1;
        match of {
            // Numbers of other types can be compared as well.
            Big | Int | Double if self.one_in(6) => {
                let half = small as f64 + self.rng.pick(&[0.0, 0.5]);
                (format!("CAST({half} AS DOUBLE)"), Value::Float64(half))
            }
            Big | Int => (format!("({small})"), Value::Int64(small)),
            Double => {
                let value = self
                    .rng
                    .pick(&[0.0, -0.0, 1.5, 2.0, f64::NAN, f64::INFINITY]);
                let text = match value {
                    v if v.is_nan() => "CAST('NaN' AS DOUBLE)".into(),
                    v if v.is_infinite() => "CAST('Infinity' AS DOUBLE)".into(),
                    v => format!("CAST('{v:?}' AS DOUBLE)"),
                };
                (text, Value::Float64(value))
            }
            Text => {
                let text = self.rng.pick(&READ_TEXTS);
                (format!("'{text}'"), Value::VarChar(text.into()))
            }
            Bool => unreachable!("not a column of r"),
            Time => {
                let text = format!("2026-01-0{} 12:00:00", 1 + self.rng.below(6));
                (format!("TIMESTAMP '{text}'"), Value::VarChar(text))
            }
        }
    }

    fn value(&mut self, of: Type) -> String {
        let (mut text, mut value) = self.raw(of);
        if self.one_in(15) {
            (text, value) = (format!("CAST(NULL AS {})", of.name()), Value::Null);
        }
        if self.one_in(3) {
            self.params.push(value);
            return format!("${}", self.params.len());
        }
        text
    }

    /// One condition over a single column, or over two for rows.
    fn simple(&mut self) -> String {
        let (name, of) = self.column();
        match self.rng.below(11) {
            0..=2 => format!("{name} = {}", self.value(of)),
            3 | 4 => {
                let op = self.rng.pick(&["<", "<=", ">", ">="]);
                format!("{name} {op} {}", self.value(of))
            }
            5 => {
                let (low, high) = (self.value(of), self.value(of));
                format!("{name} BETWEEN {low} AND {high}")
            }
            6 | 7 => {
                let count = 1 + self.rng.below(5);
                let list: Vec<_> = (0..count).map(|_| self.value(of)).collect();
                match of {
                    // An array has values of one type.
                    Big if self.one_in(3) => {
                        let list: Vec<_> = (0..count)
                            .map(|_| format!("CAST({} AS BIGINT)", self.rng.below(9)))
                            .collect();
                        format!("{name} = ANY(ARRAY[{}])", list.join(", "))
                    }
                    _ => format!("{name} IN ({})", list.join(", ")),
                }
            }
            8 => {
                let not = self.rng.pick(&["", "", "NOT "]);
                format!("{name} IS {not}NULL")
            }
            9 => {
                let pattern = self.rng.pick(&[
                    "a%", "ab%", "%", "", "ab", "a_c%", "a\\%%", "é%", "zz%", "%b",
                ]);
                let not = self.rng.pick(&["", "", "", "NOT "]);
                if self.one_in(3) {
                    self.params.push(Value::VarChar(pattern.into()));
                    return format!("s {not}LIKE ${}", self.params.len());
                }
                format!("s {not}LIKE '{pattern}'")
            }
            _ => {
                let (other, second) = self.column();
                let op = self.rng.pick(&["<", "<=", ">", ">=", "="]);
                format!(
                    "({name}, {other}) {op} ({}, {})",
                    self.value(of),
                    self.value(second)
                )
            }
        }
    }

    fn condition(&mut self) -> String {
        match self.rng.below(8) {
            0 => format!("({} OR {})", self.simple(), self.simple()),
            1 => {
                let common = self.simple();
                format!(
                    "(({common} AND {}) OR ({} AND {common}))",
                    self.simple(),
                    self.simple()
                )
            }
            2 => {
                let parts: Vec<_> = (0..3).map(|_| self.simple()).collect();
                format!("({} OR ({} AND {}))", parts[0], parts[1], parts[2])
            }
            // Can fail, but only where `x` is 0.
            3 if self.one_in(3) => "10 / x < 5".into(),
            _ => self.simple(),
        }
    }

    fn filter(&mut self) -> String {
        let conditions: Vec<_> = (0..self.rng.below(4)).map(|_| self.condition()).collect();
        match conditions.is_empty() {
            true => String::new(),
            false => format!(" WHERE {}", conditions.join(" AND ")),
        }
    }

    /// Some columns to sort by, and their directions.
    fn order(&mut self) -> Vec<(String, String)> {
        let directions = ["", "", " DESC", " DESC", " NULLS FIRST", " DESC NULLS LAST"];
        let one = self.rng.pick(&directions);
        (0..1 + self.rng.below(3))
            .map(|_| {
                let direction = match self.one_in(4) {
                    true => self.rng.pick(&directions),
                    false => one,
                };
                (self.column().0.to_string(), direction.to_string())
            })
            .collect()
    }

    fn limit(&mut self) -> String {
        let limit = [0, 1, 1, 3, 10, 40, 1000][self.rng.below(7)];
        let mut sql = match self.one_in(4) {
            true => {
                self.params.push(Value::Int64(limit));
                format!(" LIMIT ${}", self.params.len())
            }
            false => format!(" LIMIT {limit}"),
        };
        if self.one_in(3) {
            sql += &format!(" OFFSET {}", self.rng.below(30));
        }
        sql
    }

    /// Like a query on a view with more joins than it needs. Some of them can go away, and others
    /// return rows of `r` several times.
    fn unused_join(&mut self, filter: &str) -> String {
        let filter = filter.replace(" id ", " r.id ").replace("(id ", "(r.id ");
        let right = self.rng.pick(&[
            "l o ON o.number = r.a",
            "l o ON o.number = r.b",
            "l o ON o.number = r.f",
            "l o ON o.number = r.a AND o.name > 'o'",
            "l o ON o.number = r.a + 1",
            "l o ON o.number = 2",
            "l o ON o.number = 2 AND o.list = r.a",
            "l o ON o.list = r.a",
            "l o ON o.number IS NOT DISTINCT FROM r.a",
            "l o ON o.number >= r.a",
            "(SELECT list, COUNT(*) AS name FROM l GROUP BY list) o ON o.list = r.a",
            "(SELECT list, COUNT(*) AS name FROM l GROUP BY list) o ON o.list IS NOT DISTINCT FROM r.a",
            "(SELECT list, name, COUNT(*) FROM l GROUP BY list, name) o ON o.list = r.a",
            "(SELECT DISTINCT list, 1 AS name FROM l) o ON o.list = r.a",
            "(SELECT COUNT(*) AS name FROM l) o ON TRUE",
            "(SELECT name FROM l ORDER BY number LIMIT 1) o ON TRUE",
            "(SELECT name FROM l ORDER BY number LIMIT 2) o ON TRUE",
            "(SELECT l.number, m.name FROM l LEFT JOIN l m ON m.number = l.list) o ON o.number = r.a",
            "(SELECT l.number, m.name FROM l LEFT JOIN l m ON m.list = l.list) o ON o.number = r.a",
            "(SELECT number, name FROM l UNION ALL SELECT list, name FROM l) o ON o.number = r.a",
        ]);
        let kind = self
            .rng
            .pick(&["LEFT", "LEFT", "LEFT", "LEFT", "FULL", "INNER"]);
        let extra = self.rng.pick(&[
            "o.name",
            "(SELECT name FROM l WHERE number = r.a) AS name",
            "(SELECT COUNT(*) FROM l WHERE list = r.a) AS name",
            "r.a IN (SELECT list FROM l) AS name",
            "EXISTS (SELECT 1 FROM l WHERE list = r.b) AS name",
        ]);
        let view = format!("(SELECT r.*, {extra} FROM r {kind} JOIN {right}) AS r");
        let columns = self.rng.pick(&[
            "id, a",
            "id, a",
            "s",
            "COUNT(*)",
            "id, name",
            "x, id, x + 1",
        ]);
        let again = "LEFT JOIN l again ON again.number = r.b";
        match self.rng.below(4) {
            0 if columns != "id, name" => format!("SELECT {columns} FROM {view} {again}{filter}"),
            1 if columns != "COUNT(*)" => format!(
                "SELECT {columns} FROM {view}{filter} UNION ALL SELECT {columns} FROM {view} WHERE b = 1"
            ),
            _ => format!("SELECT {columns} FROM {view}{filter}"),
        }
    }

    /// `GROUP BY` with several columns, often with a key and others of its table.
    fn key_groups(&mut self, filter: &str) -> String {
        let filter = filter.replace(" id ", " r.id ").replace("(id ", "(r.id ");
        let from = self.rng.pick(&[
            "l JOIN r ON l.number = r.a",
            "l JOIN r ON l.list = r.a",
            "r LEFT JOIN l ON l.number = r.a",
            "r FULL JOIN l ON l.number = r.a",
            "(SELECT number, list, name || 'x' AS name FROM l) AS l JOIN r ON l.number = r.b",
            "(SELECT number, name, list AS n, name AS list FROM l) AS l JOIN r ON l.number = r.b",
            "l JOIN r ON l.number = r.a JOIN l AS m ON m.number = r.b",
            "r JOIN (SELECT number, list, name FROM l UNION ALL SELECT 2, 7, 'b') AS l ON l.number = r.a",
            "l, r",
        ]);
        let groups = self.rng.pick(&[
            "l.number, l.name",
            "l.number, l.name, l.list",
            "l.name, r.b, l.number",
            "l.number, l.list",
            "l.name, l.list",
            "r.id, r.s, r.f, r.a",
            "l.number, l.name, r.id, r.s",
        ]);
        let columns = match self.rng.below(4) {
            0 => "l.number",
            1 => "MAX(r.x)",
            _ => groups,
        };
        // Only what is grouped can be selected alone.
        let columns = match groups.contains(columns) {
            true => columns,
            false => "MAX(r.x)",
        };
        let having = self
            .rng
            .pick(&["", "", " HAVING COUNT(*) > 2", " HAVING MIN(l.name) < 'p'"]);
        let sql = format!(
            "SELECT {columns}, COUNT(*), SUM(r.x), MIN(l.name) FROM {from}{filter} GROUP BY {groups}{having}"
        );
        match self.rng.below(5) {
            0 => format!("SELECT COUNT(*) FROM ({sql}) AS g"),
            1 => format!("{sql} UNION ALL {sql}"),
            2 => sql.replace(", MIN(l.name) FROM", " FROM"),
            _ => sql.replace(", SUM(r.x), MIN(l.name) FROM", " FROM"),
        }
    }

    /// A CTE with several readers, each with its own conditions.
    fn cte_with_readers(&mut self, filter: &str) -> String {
        let how = self
            .rng
            .pick(&["", "", "", "", "NOT MATERIALIZED", "MATERIALIZED"]);
        let cte = match self.rng.below(5) {
            0 => format!("SELECT DISTINCT a, b, x, id, s, f, d FROM r{filter}"),
            1 => format!("SELECT x + 1 AS x, id, a, b, s, f, d FROM r{filter}"),
            2 => format!("SELECT * FROM (SELECT * FROM r WHERE id > 20) AS r{filter}"),
            _ => format!("SELECT * FROM r{filter}"),
        };
        let filters = [self.filter(), self.filter(), self.filter()];
        let [one, two, three] = &filters;
        let second = match self.one_in(3) {
            true => format!(", v AS (SELECT * FROM w{three})"),
            false => format!(", v AS (SELECT * FROM r{three})"),
        };
        let query = match self.rng.below(5) {
            0 => format!("SELECT id, s FROM w{one} UNION ALL SELECT id, s FROM w{two} UNION ALL SELECT id, s FROM v"),
            1 => format!("SELECT p.id, q.id, q.x FROM (SELECT * FROM w{one}) AS p JOIN (SELECT * FROM w{two}) AS q ON p.id = q.id + 1"),
            2 => format!("SELECT (SELECT COUNT(*) FROM w{one}), (SELECT MAX(x) FROM w{two}), (SELECT COUNT(*) FROM v)"),
            3 => "SELECT id, (SELECT COUNT(*) FROM w AS i WHERE i.a = o.a AND i.id < 9) FROM w AS o WHERE o.id IN (SELECT id FROM v WHERE b = 1)".into(),
            _ => format!("SELECT p.id, q.s FROM v AS p LEFT JOIN w AS q ON q.id = p.id AND q.a = 2 WHERE p.id IN (SELECT x FROM w{two})"),
        };
        format!("WITH w AS {how} ({cte}){second} {query}")
    }

    /// Joins with `OR`, some of which become several joins.
    fn or_join(&mut self, filter: &str) -> String {
        let other = self.rng.pick(&[
            "r o",
            "r o",
            "l o",
            "(SELECT DISTINCT a, b, x, id, s FROM r) AS o",
            "(SELECT a, b, x, id, s FROM r WHERE id % 3 > 0) AS o",
            "(SELECT a, MAX(b) AS b, MIN(x) AS x, MAX(id) AS id, MIN(s) AS s FROM r GROUP BY a, x) AS o",
        ]);
        let conditions: &[&str] = match other {
            "l o" => &[
                "o.number = r.a",
                "o.number = r.x",
                "r.b = o.list",
                "o.name = r.s AND o.list = r.a",
            ],
            _ => &[
                "r.id = o.x",
                "o.id = r.x",
                "r.x = o.x AND r.a = o.b",
                "r.id = o.id + 1",
                "o.s = r.s AND o.x = r.x",
                "r.id = o.id AND o.a IS NULL",
                "o.a IS NOT DISTINCT FROM r.a AND o.id = r.id",
            ],
        };
        let mut all = Vec::new();
        for _ in 0..2 + self.rng.below(3) {
            all.push(self.rng.pick(conditions));
        }
        if self.one_in(12) {
            all.push("r.id < 3");
        }
        let kind = self
            .rng
            .pick(&["JOIN", "JOIN", "JOIN", "JOIN", "LEFT JOIN"]);
        let and = match (other, self.rng.below(3)) {
            ("l o", _) | (_, 0 | 1) => "",
            _ => " AND r.id <= o.id",
        };
        let joined = format!("{kind} {other} ON ({}){and}", all.join(" OR "));
        let columns = match (other, self.rng.below(4)) {
            (_, 0) => "COUNT(*), SUM(r.id)",
            ("l o", _) => "r.id, o.number, o.name",
            (_, 1) => "o.s, r.id",
            _ => "r.id, o.id, o.x, r.s",
        };
        let from = format!("(SELECT * FROM r{filter}) AS r {joined}");
        match self.rng.below(5) {
            0 => format!("SELECT COUNT(*) FROM (SELECT {columns} FROM {from} LIMIT 7) AS f"),
            1 => format!(
                "WITH w AS (SELECT * FROM r{filter}) SELECT {columns} FROM w AS r {joined} UNION ALL SELECT {columns} FROM {from}"
            ),
            2 => format!("SELECT {columns} FROM {from} JOIN l AS m ON m.number = r.b"),
            _ => format!("SELECT {columns} FROM {from}"),
        }
    }

    /// Joins that only need some groups of the other side (PL-10).
    fn needed_groups(&mut self, filter: &str) -> String {
        let key = self.rng.pick(&["x", "x", "x", "a", "b"]);
        let groups = match self.rng.below(5) {
            0 => format!("SELECT DISTINCT {key} AS k, b AS n, a AS m FROM r{filter}"),
            1 => format!(
                "SELECT {key} AS k, id AS n, ROW_NUMBER() OVER (PARTITION BY {key} ORDER BY id) AS m FROM r{filter}"
            ),
            2 => format!(
                "SELECT r.{key} AS k, COUNT(*) AS n, MIN(l.name) AS m FROM (SELECT * FROM r{filter}) AS r
                 LEFT JOIN l ON l.number = r.a GROUP BY r.{key}"
            ),
            3 => format!("SELECT {key} AS k, b AS n, SUM(id) AS m FROM r{filter} GROUP BY {key}, b"),
            _ => format!("SELECT {key} AS k, COUNT(*) AS n, MAX(id) AS m FROM r{filter} GROUP BY {key}"),
        };
        let of_l = self
            .rng
            .pick(&["l", "l", "(SELECT * FROM l WHERE name > 'o')"]);
        let having = self.rng.pick(&["", "", " WHERE n > 1"]);
        let on = self.rng.pick(&[
            "g.k = o.number",
            "g.k = o.list",
            "g.k = o.number + 1",
            "g.k = o.list AND g.n > 0",
        ]);
        let groups = format!("(SELECT * FROM ({groups}) AS g{having}) AS g");
        match self.rng.below(6) {
            0 => format!(
                "SELECT o.name FROM {of_l} AS o WHERE EXISTS (SELECT 1 FROM {groups} WHERE {on})"
            ),
            1 => format!(
                "SELECT o.name FROM {of_l} AS o WHERE NOT EXISTS (SELECT 1 FROM {groups} WHERE {on})"
            ),
            2 => format!(
                "SELECT g.* FROM {groups} WHERE EXISTS (SELECT 1 FROM {of_l} AS o WHERE {on})"
            ),
            3 => format!("SELECT o.name, g.* FROM {of_l} AS o LEFT JOIN {groups} ON {on}"),
            _ => format!("SELECT o.name, g.* FROM {of_l} AS o JOIN {groups} ON {on}"),
        }
    }

    /// Joins with materialized views and `DISTINCT` over them, of which some have a unique key (ST-18).
    fn on_views(&mut self, filter: &str) -> String {
        let (view, columns, on): (_, _, &[&str]) = self.rng.pick(&[
            (
                "v_lists",
                "list, n",
                &[
                    "v.list = r.a",
                    "v.list IS NOT DISTINCT FROM r.b",
                    "v.n = r.a",
                ][..],
            ),
            ("v_names", "list, name", &["v.list = r.a", "v.list = r.b"]),
            (
                "v_floats",
                "f, n",
                &["v.f = r.f", "v.f IS NOT DISTINCT FROM r.f", "v.f = r.a"],
            ),
            (
                "v_pairs",
                "a, b, n",
                &[
                    "v.a = r.a AND v.b = r.b",
                    "v.a = r.a AND v.b = 1",
                    "v.a = r.a",
                ],
            ),
            ("v_rows", "a, f", &["v.a = r.a", "v.f = r.f AND v.a = r.a"]),
        ]);
        let on = self.rng.pick(on);
        let from = format!("(SELECT * FROM r{filter}) AS r");
        match self.rng.below(8) {
            0..=2 => {
                let columns = self.rng.pick(&["r.id", "r.s, r.id", "COUNT(*)"]);
                format!("SELECT {columns} FROM {from} LEFT JOIN {view} AS v ON {on}")
            }
            3 => {
                let some = self.rng.pick(&[columns, columns, "n", "1 AS one"]);
                // `v_names` and `v_rows` have no `n`.
                let has_n = columns.split(", ").any(|column| column == "n");
                let some = if some == "n" && !has_n { columns } else { some };
                format!("SELECT DISTINCT {some} FROM {view}")
            }
            4 => format!("SELECT r.id, v.* FROM {from} JOIN {view} AS v ON {on}"),
            5 => format!(
                "SELECT r.id FROM {from} WHERE EXISTS (SELECT 1 FROM {view} AS v WHERE {on})"
            ),
            6 => format!(
                "SELECT r.id FROM (SELECT r.*, (SELECT v.{} FROM {view} AS v WHERE {on}) AS m FROM {from}) AS r",
                columns.split(", ").next().unwrap(),
            ),
            _ => format!(
                "SELECT COUNT(*) FROM (SELECT DISTINCT r.id, v.* FROM {from} JOIN {view} AS v ON {on} JOIN l ON l.number = r.b) AS d"
            ),
        }
    }

    /// A subquery in a condition, which can be read first if it has few rows (PL-11).
    fn inside_out(&mut self, filter: &str) -> String {
        let condition = match filter.strip_prefix(" WHERE ") {
            Some(condition) => condition.to_string(),
            None => "x = 7".into(),
        };
        // Only a large outer table is worth it.
        let sql = match self.rng.below(7) {
            0 => format!("id IN (SELECT x FROM r WHERE {condition})"),
            1 => format!("id IN (SELECT x + a FROM r WHERE {condition})"),
            2 => "id IN (SELECT number FROM l)".into(),
            3 => "x IN (SELECT number FROM l WHERE name > 'o')".into(),
            4 => "(id, a) IN (SELECT number * 9, list FROM l)".into(),
            5 => "s IN (SELECT 'a' || SUBSTRING(name, 1, 0) FROM l)".into(),
            _ => "EXISTS (SELECT 1 FROM l WHERE l.number = o.id AND l.list = 2)".into(),
        };
        let more = self
            .rng
            .pick(&["", "", " AND a IS NOT NULL", " AND x < 300"]);
        let columns = self.rng.pick(&["*", "id, s", "COUNT(*), SUM(x)", "x"]);
        format!("SELECT {columns} FROM r AS o WHERE {sql}{more}")
    }

    /// Joins of several kinds, which can change their order (PL-11).
    fn outer_joins(&mut self, filter: &str) -> String {
        let mut from = format!("(SELECT * FROM r{filter}) AS r");
        let mut columns = vec!["r.id".to_string()];
        let mut conditions = Vec::new();
        for number in 0..2 + self.rng.below(3) {
            let (table, on) = match self.rng.below(3) {
                0 => (
                    "r",
                    [
                        "o.id = r.x",
                        "o.x = r.id",
                        "o.id = r.id + 1",
                        "o.id = r.x AND o.a < r.a",
                    ],
                ),
                _ => (
                    "l",
                    [
                        "o.number = r.a",
                        "o.list = r.a",
                        "o.number = r.b",
                        "o.number = r.b AND o.name > 'o'",
                    ],
                ),
            };
            let on = self.rng.pick(&on);
            let name = format!("j{number}");
            // Sometimes the condition also needs an earlier table.
            let on = match number > 0 && table == "l" && columns.len() > 1 && self.one_in(4) {
                true => format!("{on} AND o.number >= {}", columns[columns.len() - 1]),
                false => on.to_string(),
            };
            let on = on.replace("o.", &format!("{name}."));
            match self.rng.below(5) {
                0 => conditions.push(format!(
                    "EXISTS (SELECT 1 FROM {table} AS {name} WHERE {on})"
                )),
                1 => conditions.push(format!(
                    "NOT EXISTS (SELECT 1 FROM {table} AS {name} WHERE {on})"
                )),
                kind => {
                    let kind = if kind == 2 { "JOIN" } else { "LEFT JOIN" };
                    from += &format!(" {kind} {table} AS {name} ON {on}");
                    let key = if table == "l" { "number" } else { "id" };
                    columns.push(format!("{name}.{key}"));
                    if self.one_in(5) {
                        let test = self.rng.pick(&["IS NULL", "< 3", "IS NOT NULL"]);
                        conditions.push(format!("{name}.{key} {test}"));
                    }
                }
            }
        }
        let conditions = match conditions.is_empty() {
            true => String::new(),
            false => format!(" WHERE {}", conditions.join(" AND ")),
        };
        let columns = match self.one_in(4) {
            true => "COUNT(*), SUM(r.id)".into(),
            false => columns.join(", "),
        };
        format!("SELECT {columns} FROM {from}{conditions}")
    }

    /// The first rows of each group, in the forms that SQL has for it.
    fn first_of_groups(&mut self, filter: &str) -> String {
        let group = match self.one_in(4) {
            true => "a, b".into(),
            false => self.column().0.to_string(),
        };
        let order: Vec<_> = (self.order().into_iter())
            .map(|(column, direction)| format!("{column}{direction}"))
            .collect();
        // Mostly, each row has its own place.
        let (columns, order) = match self.one_in(4) {
            true => (group.clone(), order.join(", ")),
            false => (format!("id, {group}"), format!("{}, id", order.join(", "))),
        };
        let most = self.rng.pick(&["1", "1", "2", "3", "7", "0", "40"]);
        match self.rng.below(6) {
            0 if columns.starts_with("id") => {
                format!("SELECT DISTINCT ON ({group}) * FROM r{filter} ORDER BY {group}, {order}")
            }
            1 if columns.starts_with("id") => {
                let offset = self.rng.pick(&["", "", " OFFSET 1"]);
                format!(
                    "SELECT l.number, o.id FROM l, LATERAL (SELECT id FROM r WHERE a = l.list
                     ORDER BY {order} LIMIT {most}{offset}) AS o"
                )
            }
            _ => {
                let condition = match self.rng.below(6) {
                    0 => format!("n < {most}"),
                    1 => format!("{most} >= n"),
                    2 => format!("n = {most}"),
                    3 => format!("n <= {most} AND m % 2 = 1"),
                    4 => {
                        self.params.push(Value::Int64(most.parse().unwrap()));
                        format!("n <= ${}", self.params.len())
                    }
                    _ => format!("n <= {most}"),
                };
                let more = self
                    .rng
                    .pick(&["RANK()", "DENSE_RANK()", "COUNT(*)", "ROW_NUMBER()"]);
                format!(
                    "SELECT {columns}, n, m FROM (SELECT *, ROW_NUMBER() OVER w AS n, {more} OVER w AS m
                     FROM r{filter} WINDOW w AS (PARTITION BY {group} ORDER BY {order})) AS o WHERE {condition}"
                )
            }
        }
    }

    /// A query, and whether the order of its rows is fixed.
    fn query(&mut self) -> (String, bool) {
        let kind = self.rng.below(28);
        let filter = self.filter();
        match kind {
            26.. => (self.on_views(&filter), false),
            24.. => (self.needed_groups(&filter), false),
            22.. => (self.inside_out(&filter), false),
            20.. => (self.outer_joins(&filter), false),
            18.. => (self.first_of_groups(&filter), false),
            17 => (self.or_join(&filter), false),
            16 => (self.cte_with_readers(&filter), false),
            14.. => (self.key_groups(&filter), false),
            12.. => (self.unused_join(&filter), false),
            0 | 1 => (format!("SELECT * FROM r{filter}"), false),
            2 => {
                let values: Vec<_> = (0..1 + self.rng.below(3))
                    .map(|_| {
                        let function = self.rng.pick(&["MIN", "MAX"]);
                        format!("{function}({})", self.column().0)
                    })
                    .collect();
                (format!("SELECT {} FROM r{filter}", values.join(", ")), true)
            }
            3 => {
                let columns: Vec<_> = (0..1 + self.rng.below(2))
                    .map(|_| self.column().0)
                    .collect();
                let columns = columns.join(", ");
                match self.one_in(2) {
                    true => (format!("SELECT DISTINCT {columns} FROM r{filter}"), false),
                    false => (
                        format!("SELECT {columns} FROM r{filter} GROUP BY {columns}"),
                        false,
                    ),
                }
            }
            _ => {
                let order = self.order();
                let limit = match self.one_in(6) {
                    true => String::new(),
                    false => self.limit(),
                };
                let keys: Vec<_> = order.iter().map(|(c, d)| format!("{c}{d}")).collect();
                let keys = keys.join(", ");
                let columns: Vec<_> = order.iter().map(|(c, _)| c.as_str()).collect();
                let columns = columns.join(", ");
                // Either the key decides between equal rows, or only what they are sorted by is
                // compared.
                let (columns, keys) = match self.one_in(3) {
                    true => (columns, keys),
                    false => {
                        let direction = self.rng.pick(&["", " DESC"]);
                        (format!("id, {columns}"), format!("{keys}, id{direction}"))
                    }
                };
                match kind {
                    4 | 5 => {
                        // Each row of `r` has none, one or several in `l`.
                        let keyed = columns.starts_with("id");
                        let join = self.rng.pick(&["LEFT JOIN", "LEFT JOIN", "JOIN"]);
                        // Sorted by the left side only, equal rows have to look the same.
                        let (more, last) = match keyed && self.rng.below(2) == 0 {
                            true => (", name", ", name"),
                            false => ("", ""),
                        };
                        let sql = format!(
                            "SELECT {columns}{more} FROM r {join} l ON l.list = r.a{filter}
                             ORDER BY {keys}{last}{limit}"
                        );
                        (sql, true)
                    }
                    6 => {
                        let other = self.filter();
                        let sql = format!(
                            "SELECT * FROM (SELECT {columns} FROM r{filter} UNION ALL
                             SELECT {columns} FROM r{other}) AS both ORDER BY {keys}{limit}"
                        );
                        (sql, true)
                    }
                    _ => {
                        // `x + 1` has the order of `x`.
                        let first = match columns.starts_with("id") && self.one_in(5) {
                            true => self.rng.pick(&["x + 1, ", "a - 3 DESC, ", "2 - x, "]),
                            false => "",
                        };
                        let sql = format!(
                            "SELECT {columns} FROM r{filter} ORDER BY {first}{keys}{limit}"
                        );
                        (sql, true)
                    }
                }
            }
        }
    }
}

/// Some start alike, and one has a zero byte.
const READ_TEXTS: [&str; 10] = ["", "a", "ab", "abc", "abd", "a%", "b", "é", "a\0b", "a\0"];

/// One row of `r`. The values are few, so that many rows are equal in a column.
fn row_of_r(rng: &mut Rng, id: usize) -> Vec<Value> {
    let mut value = |of: usize| {
        if rng.below(7) == 0 {
            return Value::Null;
        }
        match of {
            0 => Value::Int64(rng.below(8) as i64),
            1 => Value::Int32(rng.below(5) as i32 - 1),
            2 => Value::Float64(rng.pick(&[0.0, -0.0, 1.5, 2.0, f64::NAN, f64::NEG_INFINITY])),
            3 => Value::VarChar(rng.pick(&READ_TEXTS).into()),
            4 => Value::Timestamp(1_767_268_800_000_000 + rng.below(6) as i64 * 86_400_000_000),
            _ => Value::Int64(rng.below(400) as i64),
        }
    };
    let id = Value::Int64(id as i64);
    std::iter::once(id).chain((0..6).map(&mut value)).collect()
}

fn reads(seed: u64, steps: u64, runner: &mut Runner<'_>) -> Valid {
    const LIMIT: Duration = Duration::from_millis(2000);
    const INDEXES: [&str; 13] = [
        "a", "a, b", "a, x", "b, a, id", "s", "s, a", "f", "f, id", "d", "d, id", "x", "a, s",
        "a, d",
    ];
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut seen = Valid::default();
    let mut round = 0;
    while seen.ran < steps && seen.wrong.len() < 20 {
        round += 1;
        let mut config = config();
        config.exec.worker_threads = 1 + round % 2;
        let db = TestDb::with_config(&format!("reads_{seed}_{}", round % 2), config);
        db.sql(
            "CREATE TABLE r (id BIGINT PRIMARY KEY, a BIGINT, b INT, f DOUBLE, s VARCHAR, d TIMESTAMP, x BIGINT);
             CREATE TABLE l (number BIGINT PRIMARY KEY, list BIGINT, name VARCHAR);
             INSERT INTO l VALUES (1, 1, 'one'), (2, 2, 'two'), (3, 2, 'too'), (4, NULL, 'none'), (5, 9, 'nine')",
        );
        let mut indexes = Vec::new();
        for columns in INDEXES {
            if rng.below(3) == 0 {
                let number = indexes.len();
                indexes.push(format!("CREATE INDEX r{number} ON r ({columns})"));
            }
        }
        if rng.below(2) == 0 {
            indexes.push("CREATE INDEX ll ON l (list)".into());
        }
        indexes.iter().for_each(|sql| db.sql(sql));
        let rows = [30, 300, 1500, 1500, 5000][rng.below(5)];
        let table = db.table_id("r").unwrap();
        let mut txn = db.begin_txn();
        for id in 1..=rows {
            txn.insert(table, row_of_r(&mut rng, id)).unwrap();
        }
        txn.commit().unwrap();
        db.sql(
            "CREATE MATERIALIZED VIEW v_lists AS SELECT list, COUNT(*) AS n FROM l GROUP BY list;
             CREATE MATERIALIZED VIEW v_names AS SELECT list, name FROM l;
             CREATE MATERIALIZED VIEW v_floats AS SELECT f, COUNT(*) AS n FROM r GROUP BY f;
             CREATE MATERIALIZED VIEW v_pairs AS SELECT a, b, COUNT(*) AS n FROM r GROUP BY a, b;
             CREATE MATERIALIZED VIEW v_rows AS SELECT a, f FROM r WHERE id % 40 = 3",
        );
        let mut session = SqlSession::new(Arc::clone(&db));
        for turn in 0..3 {
            for _ in 0..60 {
                let mut builder = Reads {
                    rng: &mut rng,
                    params: Vec::new(),
                };
                let (sql, ordered) = builder.query();
                let params = builder.params;
                seen.ran += 1;
                let context = |how: String| format!("{params:?} {}\n    {how}", indexes.join("; "));
                // Few of these small tables are large enough for an order of an index.
                let has_groups = sql.contains("DISTINCT") || sql.contains("GROUP BY");
                let rule = match rng.below(4) {
                    0..=2 if sql.contains(" v_") => PlanRule::ViewKeys,
                    0..=2 if sql.contains(" o ON (") || sql.contains(" AS o ON (") => {
                        PlanRule::OrJoinCost
                    }
                    0 | 1 if sql.starts_with("WITH") => PlanRule::CopyCte,
                    0..=2 if sql.contains(" AS j1 ") => PlanRule::OuterJoinOrder,
                    0..=2 if sql.contains("FROM r AS o WHERE") => PlanRule::InsideOut,
                    0..=2 if sql.contains(") AS g") && sql.contains(" AS k, ") => {
                        PlanRule::NeededGroupsCost
                    }
                    0 | 1 if sql.contains(" AS r") => PlanRule::UnusedJoins,
                    0 | 1 if sql.contains("GROUP BY l.") || sql.contains("GROUP BY r.") => {
                        PlanRule::GroupByKey
                    }
                    0 | 1 if sql.contains("PARTITION BY") || sql.contains("LATERAL") => {
                        PlanRule::FirstOfPartition
                    }
                    0..=2 if has_groups => PlanRule::IndexGroups,
                    0 | 1 if sql.contains(" LIKE ") => PlanRule::TextStart,
                    0 | 1
                        if [") < (", ") <= (", ") > (", ") >= ("]
                            .iter()
                            .any(|op| sql.contains(op)) =>
                    {
                        PlanRule::RowComparison
                    }
                    0 if sql.contains(" IS NULL") => PlanRule::IsNull,
                    0 => rng.pick(&[
                        PlanRule::IndexOrder,
                        PlanRule::IndexGroups,
                        PlanRule::EntryBudget,
                    ]),
                    _ => rng.pick(&PlanRule::ALL),
                };
                if uses_rule(&db, &mut session, &sql, &params, rule) {
                    *seen.rules.entry(format!("{rule:?}")).or_default() += 1;
                }
                let both = (&db, &mut session);
                match reads_alike(runner, both, &sql, &params, ordered, rule, LIMIT) {
                    Ok(Ok(())) => seen.succeeded += 1,
                    Ok(Err(error)) => {
                        let text: String = error.to_string().chars().take(70).collect();
                        *seen.errors.entry(text).or_default() += 1;
                    }
                    Err(wrong) => {
                        seen.wrong.push((sql, context(wrong)));
                        session = SqlSession::new(Arc::clone(&db));
                    }
                }
            }
            // Leaves entries in the indexes that belong to no visible row.
            let part = 2 + rng.below(3);
            db.sql(&format!(
                "UPDATE r SET a = (a + 1) % 8, s = 'ab' WHERE id % {part} = {}; DELETE FROM r WHERE id % 5 = {turn}",
                turn % part,
            ));
        }
    }
    seen
}

/// Whether the plan of `sql` is another one without `rule`.
fn uses_rule(
    db: &TestDb,
    session: &mut SqlSession,
    sql: &str,
    params: &[Value],
    rule: PlanRule,
) -> bool {
    let mut explain = |rule| {
        db.switch_off_for_tests(rule);
        let plan = session.execute_params(&format!("EXPLAIN {sql}"), params);
        db.switch_off_for_tests(None);
        match plan {
            Ok(SqlResult::Query { rows, .. }) => Some(format!("{rows:?}")),
            _ => None,
        }
    };
    explain(None) != explain(Some(rule))
}

/// Compare the rows of `sql` with and without the optimizer, without `rule`, and with those that a
/// `DELETE` with the same conditions returns. If only one of them fails, that is allowed.
fn reads_alike(
    runner: &mut Runner<'_>,
    (db, session): (&TestDb, &mut SqlSession),
    sql: &str,
    params: &[Value],
    ordered: bool,
    rule: PlanRule,
    limit: Duration,
) -> Result<Result<(), Error>, String> {
    let mut run = |work: &dyn Fn(&mut SqlSession) -> Result<SqlResult, Error>| {
        let result = runner.run(session, sql, limit, |session| {
            let SqlResult::Query { rows, .. } = work(session)? else {
                panic!("expected rows")
            };
            let mut rows: Vec<_> = rows.iter().map(|row| format!("{row:?}")).collect();
            if !ordered {
                rows.sort();
            }
            Ok(rows)
        });
        result.map_err(|panic| format!("PANIC {panic}"))
    };
    let plain = run(&|session| {
        let plan = session.prepare_unoptimized(sql)?;
        session.execute_prepared(&plan, params)
    })?;
    let prepared = run(&|session| {
        let plan = session.prepare(sql)?;
        session.execute_prepared(&plan, params)
    })?;
    let direct = run(&|session| session.execute_params(sql, params))?;
    let mut all = vec![("prepared", prepared), ("direct", direct)];
    let without = run(&|session| {
        db.switch_off_for_tests(Some(rule));
        let plan = session.prepare(sql);
        db.switch_off_for_tests(None);
        session.execute_prepared(&plan?, params)
    })?;
    all.push(("without the rule", without));
    if let Some(filter) = sql.strip_prefix("SELECT * FROM r WHERE") {
        let deleted = run(&|session| {
            session.execute("BEGIN")?;
            let rows =
                session.execute_params(&format!("DELETE FROM r WHERE{filter} RETURNING *"), params);
            session.execute("ROLLBACK")?;
            rows
        })?;
        all.push(("deleted", deleted));
    }
    // These rules promise not to evaluate more than without them.
    if let [(_, Err(error)), _, (_, Ok(_)), ..] = all.as_slice()
        && matches!(rule, PlanRule::EnterRecursion | PlanRule::StopRecursion)
        && !matches!(error, Error::Cancelled)
    {
        return Err(format!("only fails with the rule: {error}"));
    }
    for (name, rows) in &all {
        if let Err(Error::SqlPlan(error)) = rows {
            return Err(format!("{name} {error}"));
        }
        if let (Ok(rows), Ok(plain)) = (rows, &plain)
            && rows != plain
        {
            return Err(format!("{name} {rows:?}\n    plain {plain:?}"));
        }
    }
    let results = all.into_iter().map(|(_, rows)| rows).chain([plain]);
    Ok(results.collect::<Result<Vec<_>, _>>().map(|_| ()))
}

#[test]
fn reads_through_an_index_give_the_rows_of_a_scan() {
    let results = in_threads(28000, reads);
    let (seen, cancelled): (Vec<_>, Vec<_>) = results.into_iter().unzip();
    let sum = |f: fn(&Valid) -> u64| seen.iter().map(f).sum::<u64>();
    let (ran, succeeded) = (sum(|s| s.ran), sum(|s| s.succeeded));
    println!("reads: {ran}, {succeeded} succeeded");
    let mut rules = BTreeMap::new();
    for seen in &seen {
        println!("  {:?}", seen.errors);
        for (rule, count) in &seen.rules {
            *rules.entry(rule).or_insert(0) += count;
        }
    }
    println!("plans that depend on a rule: {rules:?}");
    report("reads", cancelled);
    let mut wrong: Vec<_> = seen.iter().flat_map(|seen| &seen.wrong).collect();
    wrong.sort_by_key(|(sql, _)| sql.len());
    for (sql, how) in wrong.iter().take(8) {
        println!(
            "WRONG {sql}\n  {}",
            how.chars().take(1500).collect::<String>()
        );
    }
    assert!(wrong.is_empty(), "{} queries", wrong.len());
    assert!(succeeded * 10 > ran * 8, "{succeeded} of {ran}");
    for rule in PlanRule::ALL {
        if matches!(rule, PlanRule::OrJoins | PlanRule::NeededGroups) {
            // These tables are too small for them. `OrJoinCost` and `NeededGroupsCost` use them anyway.
            continue;
        }
        if matches!(rule, PlanRule::EnterRecursion | PlanRule::StopRecursion) {
            // See `filters_in_recursions_give_the_same_rows`.
            continue;
        }
        let count = rules.get(&format!("{rule:?}")).copied().unwrap_or(0);
        assert!(count > 20, "{rule:?}: {count}");
    }
}

/// A recursion over a small graph, and a query on it with filters that may enter it.
fn recursion(rng: &mut Rng, params: &mut Vec<Value>) -> String {
    let nodes = 14;
    let keyed = rng.below(5) < 3;
    let union = match keyed || rng.below(3) > 0 {
        true => "UNION",
        false => "UNION ALL",
    };
    // `UNION ALL` only ends without cycles.
    let edges = match union {
        "UNION" => rng.pick(&["edges", "edges", "dag", "holes"]),
        _ => rng.pick(&["dag", "dag", "tree"]),
    };
    let with_root = rng.below(3) > 0;
    let start = rng.pick(&[
        "0",
        "0",
        "0",
        "2",
        "n.id % 3",
        "0 + 0",
        "n.depth",
        "NULLIF(n.id, 3)",
    ]);
    let more = rng.pick(&["1", "1", "1", "2", "0", "e.w", "-1"]);
    let cap = rng.pick(&["", "", " AND r.d < 5", " AND r.d < 5"]);
    // Only limits in the step end a cycle of rows that all differ.
    let cap = match union == "UNION" && !keyed {
        true => " AND r.d < 5 AND r.d > -4",
        false => cap,
    };
    let (root, passed, key) = match with_root {
        true => ("root, ", "r.root, ", rng.pick(&["root, v", "root, v", "v"])),
        false => ("", "", "v"),
    };
    let first = rng.pick(&[
        "",
        " WHERE n.id < 5",
        " WHERE n.id = 3",
        " WHERE n.id IN (2, 7)",
    ]);
    let of_root = if with_root { "n.id, " } else { "" };
    let mut anchor = format!("SELECT {of_root}n.id, {start} FROM nodes n{first}");
    if rng.below(5) == 0 {
        let other = rng.pick(&["0", "0", "1"]);
        let zero = if with_root { "20, " } else { "" };
        anchor = format!("SELECT * FROM ({anchor} UNION ALL SELECT {zero}20, {other}) AS a");
    }
    // Follow the edges in both directions.
    let is_undirected = rng.below(3) == 0;
    let step = |rng: &mut Rng, more: &str| {
        let both = match rng.below(2) {
            // The `OR` is in a subquery, or directly in the step. The first one also goes back, so it
            // never ends with `UNION ALL`. With the second one, the nodes only grow in `dag` and
            // `tree`. There, a pair that is found twice shows.
            0 if union == "UNION" => format!(
                "(SELECT o.id AS src, CASE WHEN f.src = o.id THEN f.dst ELSE f.src END AS dst, f.w AS w \
                 FROM nodes o JOIN {edges} f ON f.src = o.id OR f.dst = o.id) e ON e.src = r.v"
            ),
            _ => format!(
                "{edges} f ON f.src = r.v OR f.dst = r.v JOIN {edges} e ON e.src = f.dst AND e.w = f.w"
            ),
        };
        let same_root = match (with_root, rng.below(8)) {
            (true, 0) => "",
            (true, _) => " AND k.root = r.root",
            (false, _) => "",
        };
        let known = rng.pick(&[
            "exists",
            "exists",
            "exists",
            "left join",
            "left join",
            "part",
            "nothing",
            "distinct",
        ]);
        let (join, exclude) = match keyed {
            false => (String::new(), String::new()),
            true => match known {
                "exists" => (
                    String::new(),
                    format!(
                        " AND NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = e.dst{same_root})"
                    ),
                ),
                "left join" => (
                    format!(" LEFT JOIN recurring.r k ON k.v = e.dst{same_root}"),
                    " AND k.v IS NULL".into(),
                ),
                // Rows below some depth are replaced.
                "part" => (
                    String::new(),
                    format!(
                        " AND NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v = e.dst{same_root} AND k.d < 2) AND r.d < 6"
                    ),
                ),
                "distinct" => (
                    String::new(),
                    format!(
                        " AND NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v IS NOT DISTINCT FROM e.dst{same_root})"
                    ),
                ),
                _ => (String::new(), " AND r.d < 5 AND r.d > -4".into()),
            },
        };
        let source =
            format!("r JOIN {edges} e ON e.src = r.v{join} WHERE e.src >= 0{cap}{exclude}");
        // The edges of a node and the nodes at their other ends.
        let source = match is_undirected {
            true => source.replacen(&format!("{edges} e ON e.src = r.v"), &both, 1),
            false => source,
        };
        if !keyed {
            return format!("SELECT {passed}e.dst, r.d + {more} FROM {source}");
        }
        // Each key once.
        let extreme = rng.pick(&["MIN", "MIN", "MAX"]);
        match rng.below(3) {
            0 => format!("SELECT DISTINCT {passed}e.dst, r.d + {more} FROM {source}"),
            1 if more != "e.w" => format!(
                "SELECT {passed}e.dst, {extreme}(r.d) + {more} FROM {source} GROUP BY {passed}e.dst"
            ),
            _ => format!(
                "SELECT {passed}e.dst, {extreme}(r.d + {more}) FROM {source} GROUP BY {passed}e.dst"
            ),
        }
    };
    let mut steps = step(rng, more);
    // The depth can have the smaller type.
    let is_int = rng.below(6) == 0;
    let anchor = match is_int {
        true => anchor.replacen(
            &format!("n.id, {start}"),
            &format!("n.id, CAST({start} AS INT)"),
            1,
        ),
        false => anchor,
    };
    if is_int {
        let root = if with_root { "s.root, " } else { "" };
        steps = format!(
            "SELECT {root}s.v, CAST(s.d AS INT) FROM ({steps}) AS s({root_name}v, d)",
            root_name = if with_root { "root, " } else { "" }
        );
    }
    if keyed && !with_root && !is_int && rng.below(4) == 0 {
        // One row for each round, also if there is nothing to read.
        steps = format!(
            "SELECT s.v, s.d FROM (SELECT (MAX(r.v) + 3) % 14 AS v, MIN(r.d) + {} AS d, 100 / COUNT(*) AS n FROM r) AS s \
             WHERE NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.v IS NOT DISTINCT FROM s.v) AND s.n > 0",
            if more == "e.w" { "1" } else { more }
        );
    }
    if !keyed && !is_int && rng.below(4) == 0 {
        let other = rng.pick(&[more, "1", "3"]);
        steps = format!("{steps} {union} {}", step(rng, other));
    }
    let using = match keyed {
        true => format!(" USING KEY ({key})"),
        false => String::new(),
    };
    let mut value = |rng: &mut Rng, of: usize| {
        let number = rng.below(of) as i64;
        if rng.below(4) == 0 {
            params.push(Value::Int64(number));
            return format!("${}", params.len());
        }
        number.to_string()
    };
    let mut filters = Vec::new();
    for _ in 0..1 + rng.below(3) {
        filters.push(match rng.below(9) {
            0 | 1 if with_root => format!("root = {}", value(rng, nodes)),
            2 if with_root => format!("root < {}", value(rng, nodes)),
            0..=2 => format!("d <= {}", value(rng, 5)),
            3 => format!("d < {}", value(rng, 5)),
            4 => format!("{} >= d", value(rng, 5)),
            5 => format!("d = {}", value(rng, 5)),
            6 => format!("d BETWEEN 1 AND {}", value(rng, 5)),
            7 if with_root && rng.below(2) == 0 => {
                format!("root = {} AND v = {}", value(rng, nodes), value(rng, nodes))
            }
            7 => format!("v = {}", value(rng, nodes)),
            _ => format!("d >= {}", value(rng, 5)),
        });
    }
    let filters = filters.join(" AND ");
    let query = match rng.below(8) {
        0 => format!("SELECT COUNT(*) FROM r WHERE {filters}"),
        1 => format!(
            "SELECT n.id, r.v, r.d FROM nodes n JOIN r ON r.v = n.id WHERE {filters} AND n.id < 9"
        ),
        2 if with_root => format!(
            "SELECT n.id, r.v, r.d FROM nodes n JOIN r ON r.root = n.id WHERE {filters} AND n.id = 4"
        ),
        3 => format!(
            "SELECT COUNT(*) FROM (SELECT 1 FROM r WHERE {filters} LIMIT {}{}) AS f",
            rng.below(3),
            rng.pick(&["", " OFFSET 1", " OFFSET 4"])
        ),
        4 => format!("SELECT EXISTS (SELECT 1 FROM r WHERE {filters}), 1"),
        5 => format!(
            "SELECT id FROM nodes WHERE id < 3 AND EXISTS (SELECT 1 FROM r WHERE {filters})"
        ),
        6 => format!("SELECT * FROM r WHERE {filters} UNION ALL SELECT * FROM r WHERE d = 1"),
        _ => format!("SELECT * FROM r WHERE {filters}"),
    };
    format!("WITH RECURSIVE r({root}v, d){using} AS ({anchor} {union} {steps}) {query}")
}

fn recursions(seed: u64, steps: u64, runner: &mut Runner<'_>) -> Valid {
    const LIMIT: Duration = Duration::from_millis(3000);
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut seen = Valid::default();
    let mut round = 0;
    while seen.ran < steps && seen.wrong.len() < 20 {
        round += 1;
        let mut config = config();
        config.exec.worker_threads = 1 + round % 2;
        let db = TestDb::with_config(&format!("recursions_{seed}_{}", round % 2), config);
        db.sql(
            "CREATE TABLE nodes (id BIGINT PRIMARY KEY, depth BIGINT);
             CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL, w BIGINT);
             CREATE TABLE dag (src BIGINT NOT NULL, dst BIGINT NOT NULL, w BIGINT);
             CREATE TABLE tree (src BIGINT NOT NULL, dst BIGINT PRIMARY KEY, w BIGINT);
             CREATE TABLE holes (src BIGINT, dst BIGINT, w BIGINT);
             INSERT INTO nodes SELECT g, g % 4 FROM generate_series(0, 13) AS g",
        );
        for _ in 0..rng.below(30) {
            let (a, b) = (rng.below(14), rng.below(14));
            let w = rng.below(3);
            db.sql(&format!("INSERT INTO edges VALUES ({a}, {b}, {w})"));
            let hole = rng.pick(&["NULL", "3", "5"]);
            db.sql(&format!(
                "INSERT INTO holes VALUES ({a}, {b}, {w}), ({b}, {hole}, {w})"
            ));
            if a < b && b < 9 {
                db.sql(&format!("INSERT INTO dag VALUES ({a}, {b}, {w})"));
            }
        }
        db.sql("INSERT INTO tree SELECT (g - 1) / 2, g, 1 FROM generate_series(1, 13) AS g");
        if rng.below(2) == 0 {
            db.sql("CREATE INDEX edges_src ON edges (src); CREATE INDEX dag_src ON dag (src)");
        }
        let mut session = SqlSession::new(Arc::clone(&db));
        for _ in 0..80 {
            let mut params = Vec::new();
            let sql = recursion(&mut rng, &mut params);
            seen.ran += 1;
            // Each rule is compared on its own, for the same number of queries.
            let rule = match seen.ran % 3 {
                0 => PlanRule::EnterRecursion,
                1 => PlanRule::OrJoinCost,
                _ => PlanRule::StopRecursion,
            };
            if uses_rule(&db, &mut session, &sql, &params, rule) {
                *seen.rules.entry(format!("{rule:?}")).or_default() += 1;
            }
            match reads_alike(
                runner,
                (&db, &mut session),
                &sql,
                &params,
                false,
                rule,
                LIMIT,
            ) {
                Ok(Ok(())) => seen.succeeded += 1,
                Ok(Err(error)) => {
                    let text: String = error.to_string().chars().take(70).collect();
                    *seen.errors.entry(text).or_default() += 1;
                }
                Err(wrong) => {
                    seen.wrong.push((sql, format!("{params:?}\n    {wrong}")));
                    session = SqlSession::new(Arc::clone(&db));
                }
            }
        }
    }
    seen
}

#[test]
fn filters_in_recursions_give_the_same_rows() {
    let results = in_threads(16000, recursions);
    let (seen, cancelled): (Vec<_>, Vec<_>) = results.into_iter().unzip();
    let sum = |f: fn(&Valid) -> u64| seen.iter().map(f).sum::<u64>();
    let (ran, succeeded) = (sum(|s| s.ran), sum(|s| s.succeeded));
    println!("recursions: {ran}, {succeeded} succeeded");
    let mut rules = BTreeMap::new();
    for seen in &seen {
        println!("  {:?}", seen.errors);
        for (rule, count) in &seen.rules {
            *rules.entry(rule).or_insert(0) += count;
        }
    }
    println!("plans that depend on a rule: {rules:?}");
    report("recursions", cancelled);
    let mut wrong: Vec<_> = seen.iter().flat_map(|seen| &seen.wrong).collect();
    wrong.sort_by_key(|(sql, _)| sql.len());
    for (sql, how) in wrong.iter().take(8) {
        let how: String = how.chars().take(900).collect();
        println!("WRONG {sql}\n  {how}");
    }
    assert!(wrong.is_empty(), "{} queries", wrong.len());
    assert!(succeeded * 10 > ran * 6, "{succeeded} of {ran}");
    assert!(
        rules.values().all(|count| *count > ran / 60) && rules.len() == 3,
        "{rules:?}"
    );
}

// ============================================================================
// What these tests have found
// ============================================================================

/// `sql` with and without the optimizer, as text without order.
#[track_caller]
fn expect(db: &TestDb, sql: &str, rows: &[&str]) {
    let mut session = SqlSession::new(Arc::clone(db));
    let optimized = session.prepare(sql).unwrap();
    let plain = session.prepare_unoptimized(sql).unwrap();
    for plan in [optimized, plain] {
        let SqlResult::Query { rows: found, .. } = session.execute_prepared(&plan, &[]).unwrap()
        else {
            panic!("expected rows")
        };
        let text = |row: &Vec<Value>| {
            let values: Vec<_> = row.iter().map(fdb::sql::types::format_value).collect();
            values.join(" ")
        };
        let mut found: Vec<_> = found.iter().map(text).collect();
        found.sort();
        assert_eq!(found, rows, "{sql}");
    }
}

/// Tables of very different size, so that the optimizer changes the order of joins.
fn small_and_big(name: &str) -> TestDb {
    let db = TestDb::new(name);
    db.sql(
        "CREATE TABLE small (id BIGINT PRIMARY KEY, a BIGINT, m BOOLEAN);
         CREATE TABLE big (id BIGINT PRIMARY KEY, v BIGINT);
         INSERT INTO small VALUES (1, -1, TRUE), (2, NULL, FALSE), (3, -3, NULL);
         INSERT INTO big SELECT n, n * 100 FROM generate_series(1, 3000) AS g(n)",
    );
    db
}

/// Copying the argument of a function overflowed the stack, which ended the whole process.
#[test]
fn a_very_long_chain_of_operators_is_an_error() {
    let db = TestDb::new("random_sql_long_chain");
    let mut session = SqlSession::new(Arc::clone(&db));
    for count in [9000, 40_000] {
        for op in [" + 1", " IS NULL"] {
            let chain = format!("1{}", op.repeat(count));
            // The binder doesn't know the first two, and copies them before it refuses them.
            for sql in [
                format!("SELECT abs({chain} AS a)"),
                format!("SELECT COUNT({chain} IS TRUE)"),
                format!("SELECT abs({chain})"),
                format!("CREATE TABLE t (a INT DEFAULT ({chain}))"),
            ] {
                assert!(session.execute(&sql).is_err(), "{count} {op}");
            }
        }
    }
}

#[test]
fn a_union_keeps_the_columns_of_a_reordered_join() {
    let db = small_and_big("union_order");
    expect(
        &db,
        "SELECT small.id, a, big.id, v FROM small JOIN big ON small.id = big.id
         UNION ALL SELECT 0, 0, 0, 0",
        &["0 0 0 0", "1 -1 1 100", "2 NULL 2 200", "3 -3 3 300"],
    );
    // The filter stays between the union and the join.
    expect(
        &db,
        "SELECT * FROM (SELECT DISTINCT small.id, a, big.id AS b, v FROM small, big
                        WHERE small.id = big.id AND a + v > 100) AS r
         UNION ALL SELECT 0, 0, 0, 0",
        &["0 0 0 0", "3 -3 3 300"],
    );
    expect(
        &db,
        "WITH RECURSIVE r(a, b, c, d) AS (
           SELECT small.id, a, big.id, v FROM small JOIN big ON small.id = big.id
           UNION SELECT a - 10, b, c, d FROM r WHERE a > 2)
         SELECT * FROM r",
        &["-7 -3 3 300", "1 -1 1 100", "2 NULL 2 200", "3 -3 3 300"],
    );
}

#[test]
fn set_operations_can_be_correlated_on_one_side() {
    let db = small_and_big("correlated_sets");
    for (set, rows) in [
        (
            "(SELECT v FROM big WHERE big.id = small.id) INTERSECT ALL (SELECT v FROM big)",
            "1 2 3",
        ),
        (
            "(SELECT v FROM big) INTERSECT ALL (SELECT v FROM big WHERE small.m)",
            "1",
        ),
        ("(SELECT v FROM big WHERE small.m) EXCEPT (SELECT 100)", "1"),
        (
            "(SELECT 100) EXCEPT (SELECT v FROM big WHERE small.m)",
            "2 3",
        ),
        (
            "(SELECT 100) EXCEPT ALL (SELECT v FROM big WHERE small.m)",
            "2 3",
        ),
    ] {
        let sql = format!("SELECT id FROM small WHERE EXISTS ({set})");
        expect(&db, &sql, &rows.split(' ').collect::<Vec<_>>());
    }
}

#[test]
fn nothing_except_something_is_nothing() {
    let db = small_and_big("except");
    let except = "(SELECT id, a FROM small WHERE FALSE) EXCEPT (SELECT id, a FROM small)";
    expect(
        &db,
        &format!("SELECT * FROM ({except}) AS r WHERE a < 0"),
        &[],
    );
    expect(
        &db,
        &format!("SELECT COUNT(*) FROM ({except}) AS r WHERE a + id < 9"),
        &["0"],
    );
}

#[test]
fn not_between_with_one_null_bound_can_be_true() {
    let db = small_and_big("between");
    expect(
        &db,
        "SELECT v FROM (VALUES (1), (-1)) AS r(v) LEFT JOIN small ON small.id = v + 100
         WHERE v NOT BETWEEN a AND 0",
        &["1"],
    );
    expect(
        &db,
        "SELECT v FROM (VALUES (1), (-1)) AS r(v) LEFT JOIN small ON small.id = v + 100
         WHERE v NOT BETWEEN 0 AND a",
        &["-1"],
    );
}

#[test]
fn values_can_be_null_without_a_bare_null() {
    let db = small_and_big("values");
    for null in ["CAST(NULL AS VARCHAR)", "NULLIF('a', 'a')", "NULL"] {
        let sql =
            format!("SELECT v FROM (VALUES (1, {null}), (2, 'a')) AS r(v, w) WHERE w IS NULL");
        expect(&db, &sql, &["1"]);
    }
}

#[test]
fn grouping_twice_by_the_same_column_is_grouping_once() {
    let db = small_and_big("group_twice");
    let sql = "SELECT m, COUNT(*) FROM small GROUP BY m, m HAVING m";
    expect(&db, sql, &["true 1"]);
    let sql = "SELECT id % 2, COUNT(*) FROM big GROUP BY id % 2, id % 2";
    expect(&db, sql, &["0 1500", "1 1500"]);
}

/// The branches of a `CASE` can have different types, and a batch of rows can contain only one of
/// them.
#[test]
fn distinct_values_of_different_types_count_once() {
    let db = TestDb::new("distinct_types");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, i INT, n BIGINT, f DOUBLE);
         CREATE MATERIALIZED VIEW v IN MEMORY AS
           SELECT COUNT(DISTINCT CASE WHEN id > 30000 THEN i ELSE n END) AS a,
                  COUNT(DISTINCT CASE WHEN id > 30000 THEN n ELSE f END) AS b,
                  AVG(DISTINCT CASE WHEN id > 30000 THEN i ELSE n END) AS c,
                  AVG(DISTINCT CASE WHEN id > 30000 THEN n ELSE f END) AS d,
                  VAR_POP(DISTINCT CASE WHEN id > 30000 THEN n ELSE f END) AS e,
                  BIT_XOR(DISTINCT CASE WHEN id > 30000 THEN i ELSE n END) AS f
           FROM t",
    );
    for from in [1, 30_001] {
        db.sql(&format!(
            "INSERT INTO t SELECT n, CAST(n % 3 AS INT), n % 3, CAST(n % 3 AS DOUBLE)
             FROM generate_series({from}, {from} + 29999) AS g(n)"
        ));
    }
    let view = "3 3 1 1 0.6666666666666666 3";
    expect(&db, "SELECT * FROM v", &[view]);
    expect(
        &db,
        "SELECT COUNT(DISTINCT CASE WHEN id > 30000 THEN i ELSE n END),
                COUNT(DISTINCT CASE WHEN id > 30000 THEN n ELSE f END),
                AVG(DISTINCT CASE WHEN id > 30000 THEN i ELSE n END),
                AVG(DISTINCT CASE WHEN id > 30000 THEN n ELSE f END),
                VAR_POP(DISTINCT CASE WHEN id > 30000 THEN n ELSE f END),
                BIT_XOR(DISTINCT CASE WHEN id > 30000 THEN i ELSE n END) FROM t",
        &[view],
    );
}

/// Comparisons tell them apart, so a filter with one is no repetition of the same with the other.
#[test]
fn filters_with_zero_and_minus_zero_are_different() {
    let db = TestDb::new("minus_zero");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, f DOUBLE); CREATE INDEX tf ON t (f);
         INSERT INTO t VALUES (1, -0.0), (2, 0.0), (3, 1.0), (4, -1.0);",
    );
    for (filter, rows) in [
        ("f >= -0.0 AND f >= 0.0", &["2", "3"][..]),
        ("f <= 0.0 AND f <= -0.0", &["1", "4"]),
        ("f = 0.0 AND f = -0.0", &[]),
        ("f IN (0.0, -0.0)", &["1", "2"]),
        ("f = 0.0 OR f = -0.0", &["1", "2"]),
    ] {
        let sql = format!("SELECT id FROM t WHERE {filter}");
        expect(&db, &sql, rows);
        // An index finds the rows for it.
        db.sql(&format!("CREATE MATERIALIZED VIEW v IN MEMORY AS {sql}"));
        expect(&db, "SELECT id FROM v", rows);
        db.sql("DROP MATERIALIZED VIEW v");
    }
}
