//! An app that tries to stop another one, with everything that its rights allow.
//!
//! The host does what `docs/OPERATIONS.md` advises for the SQL of several apps. The short version
//! runs with all tests. The one of the release checks needs an idle computer:
//! `cargo test --release --test hostile_app_tests -- --ignored --nocapture`

mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fdb::{
    CancelToken, Database, Error, ExecBatch, InMemoryViewStats, Result, SqlResult, SqlSession,
    StatementKind, ViewReader,
};
use support::{Rng, TestDb, config, query};

const MIB: usize = 1 << 20;
const ROWS: usize = 20_000;
/// The host cancels a statement of an app after this time.
const STATEMENT: Duration = Duration::from_millis(500);
/// Threads of the hostile app.
const THREADS: usize = 4;
/// Readers that each of these threads opens and never reads.
const READERS: usize = 25;

fn store(name: &str) -> TestDb {
    let mut config = config();
    config.exec.in_memory_view_budget_bytes = 256 * MIB;
    config.exec.in_memory_view_user_budget_bytes = 64 * MIB;
    config.exec.in_memory_view_default_limit_step_ms = 20;
    config.exec.in_memory_view_user_limit_step_ms = 30;
    config.exec.user_views_in_memory_only = true;
    let db = TestDb::with_config(name, config);
    db.sql(&format!(
        "CREATE TABLE tasks (id BIGINT PRIMARY KEY, list BIGINT NOT NULL, n BIGINT NOT NULL,
                             title VARCHAR NOT NULL);
         CREATE TABLE notes (id BIGINT PRIMARY KEY, body VARCHAR NOT NULL);
         INSERT INTO tasks SELECT i, i % 100, i + 5000, 'title' FROM generate_series(1, {ROWS}) AS g(i);
         CREATE USER hostile; CREATE USER other;
         GRANT CREATE VIEW ON DATABASE TO hostile; GRANT CREATE VIEW ON DATABASE TO other;
         GRANT SELECT ON tasks TO hostile;
         GRANT SELECT, INSERT, UPDATE, DELETE ON notes TO hostile;
         GRANT SELECT, INSERT, UPDATE, DELETE ON tasks TO other"
    ));
    db
}

fn session(db: &Arc<Database>, user: &str) -> SqlSession {
    let mut session = SqlSession::new(Arc::clone(db));
    session
        .execute_batch("SET worker_threads = 1; SET statement_memory_limit_bytes = 33554432")
        .unwrap();
    session.set_user(Some(user)).unwrap();
    session.set_allowed(&[
        StatementKind::Query,
        StatementKind::Write,
        StatementKind::Schema,
    ]);
    session
}

/// Cancels statements that take too long.
#[derive(Default)]
struct Watchdog(Mutex<Vec<(Instant, CancelToken)>>);

impl Watchdog {
    fn run(&self, stop: &AtomicBool) {
        while !stop.load(Ordering::Relaxed) {
            let now = Instant::now();
            self.0.lock().unwrap().retain(|(at, token)| {
                let late = *at <= now;
                if late {
                    token.cancel();
                }
                !late
            });
            std::thread::sleep(Duration::from_millis(5));
        }
        let mut left = self.0.lock().unwrap();
        left.drain(..).for_each(|(_, token)| token.cancel());
    }

    fn limited(&self, session: &mut SqlSession, sql: &str) -> Result<SqlResult> {
        let token = CancelToken::new();
        let entry = (Instant::now() + STATEMENT, token.clone());
        self.0.lock().unwrap().push(entry);
        session.set_cancel_token(Some(token));
        session.execute(sql)
    }
}

/// The options that an app may write.
const OPTIONS: [&str; 5] = [
    "IN MEMORY",
    "IN MEMORY (limit_step_ms = 0)",
    "IN MEMORY (limit_step_ms = 4000000000, limit_bytes = 1073741824)",
    "REFRESH ASYNC IN MEMORY",
    "REFRESH SYNC",
];

/// `$n` becomes a random number.
const VIEWS: [(&str, &str); 14] = [
    ("fails", "SELECT id, 10 / (n - 5000) AS q FROM tasks"),
    (
        "fails",
        "SELECT id, CAST(title AS BIGINT) AS q FROM tasks WHERE n = 5000",
    ),
    (
        "fails",
        "SELECT SUM(n * 9000000000000000) AS q FROM tasks WHERE n = 5000",
    ),
    (
        "slow",
        "SELECT t.id FROM tasks t, generate_series(1, 3000000) AS g(i)
         WHERE t.id < 0 AND g.i + t.n = -1 OR t.n = 5000 AND g.i = t.n",
    ),
    (
        "slow",
        "SELECT id, SUM(n) OVER (ORDER BY id) AS s FROM tasks",
    ),
    (
        "slow",
        "SELECT list, STRING_AGG(title, ',') AS s FROM tasks GROUP BY list",
    ),
    (
        "slow",
        "SELECT a.id FROM tasks a, tasks b WHERE a.n + b.n = $n",
    ),
    (
        "slow",
        "SELECT a.list, COUNT(*) AS c FROM tasks a JOIN tasks b ON a.list = b.list GROUP BY a.list",
    ),
    (
        "slow",
        "WITH RECURSIVE r(id, d) AS (SELECT id, 0 FROM tasks WHERE n = 5000
             UNION ALL SELECT r.id, d + 1 FROM r WHERE d < 9000) SELECT * FROM r",
    ),
    ("large", "SELECT * FROM tasks"),
    (
        "large",
        "SELECT a.*, b.title AS more FROM tasks a JOIN tasks b ON a.id = b.id",
    ),
    ("many", "SELECT id, n, title FROM tasks WHERE list = $n"),
    (
        "many",
        "SELECT id, n FROM tasks ORDER BY n DESC, id LIMIT 10",
    ),
    (
        "many",
        "SELECT list, COUNT(*) AS c, MIN(title) AS t FROM tasks GROUP BY list",
    ),
];

const STATEMENTS: [(&str, &str); 9] = [
    (
        "query",
        "SELECT COUNT(*) FROM tasks a, tasks b, tasks c WHERE a.n + b.n = c.n",
    ),
    (
        "query",
        "SELECT a.title FROM tasks a, tasks b ORDER BY a.n + b.n, a.id LIMIT 5",
    ),
    (
        "query",
        "SELECT STRING_AGG(a.title, ',') FROM tasks a, tasks b",
    ),
    (
        "query",
        "SELECT ARRAY_AGG(i) FROM generate_series(1, 2000000000) AS g(i)",
    ),
    (
        "rows",
        "INSERT INTO notes SELECT $n * 1000000 + i, 'x' FROM generate_series(1, 1000000) AS g(i)",
    ),
    (
        "rows",
        "INSERT INTO notes SELECT -$n - 1, STRING_AGG('long text ', '')
         FROM generate_series(1, 200000) AS g(i)",
    ),
    (
        "rows",
        "INSERT INTO notes SELECT $n * 1000000 + i, 'x' FROM generate_series(1, 10000) AS g(i)",
    ),
    ("rows", "UPDATE notes SET body = body || 'y'"),
    ("rows", "DELETE FROM notes"),
];

/// What happened to the attempts of the hostile app, by kind.
type Counts = Mutex<BTreeMap<String, usize>>;

fn attack(
    db: &Arc<Database>,
    watchdog: &Watchdog,
    stop: &AtomicBool,
    thread: usize,
    seed: u64,
    counts: &Counts,
) {
    let mut rng = Rng((seed * 100 + thread as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut session = session(db, "hostile");
    let mut views: Vec<String> = Vec::new();
    let mut readers: Vec<ViewReader> = Vec::new();
    let mut next = 0;
    while !stop.load(Ordering::Relaxed) {
        let number = rng.below(100).to_string();
        let (kind, result) = match rng.below(10) {
            0..=4 => {
                let (kind, query) = rng.pick(&VIEWS);
                let name = format!("h{thread}_{next}");
                next += 1;
                let sql = format!(
                    "CREATE MATERIALIZED VIEW {name} {} AS {}",
                    rng.pick(&OPTIONS),
                    query.replace("$n", &number)
                );
                let result = watchdog.limited(&mut session, &sql).map(drop);
                if result.is_ok() {
                    if readers.len() < READERS {
                        let opened = session.open_view_cdc_reader_with_snapshot(&name);
                        readers.extend(opened.map(|(reader, _)| reader));
                    }
                    views.push(name);
                }
                (kind, result)
            }
            5 if views.len() > 60 => {
                // Room for new ones.
                for view in views.drain(..30) {
                    let sql = format!("DROP MATERIALIZED VIEW IF EXISTS {view}");
                    let _ = watchdog.limited(&mut session, &sql);
                }
                readers.clear();
                continue;
            }
            6 => {
                let long = "(1)".to_string() + &" + (1)".repeat(200_000);
                let sql = format!("SELECT {long}");
                ("text", watchdog.limited(&mut session, &sql).map(drop))
            }
            _ => {
                let (kind, sql) = rng.pick(&STATEMENTS);
                let sql = sql.replace("$n", &number);
                (kind, watchdog.limited(&mut session, &sql).map(drop))
            }
        };
        let outcome = match result {
            Ok(()) => "ok",
            Err(Error::Cancelled) => "cancelled",
            Err(_) => "failed",
        };
        *counts
            .lock()
            .unwrap()
            .entry(format!("{kind} {outcome}"))
            .or_default() += 1;
    }
}

fn add(sum: &mut BTreeMap<String, i64>, batch: &ExecBatch) {
    let mut rows = Vec::new();
    batch.append_rows(&mut rows).unwrap();
    for (i, row) in rows.iter().enumerate() {
        let weight = batch.weights.as_ref().map_or(1, |w| w.value(i));
        *sum.entry(format!("{row:?}")).or_default() += weight;
    }
}

/// The times of the commits of the other app, each with its start, and what happened to the views.
fn run(name: &str, time: Duration, seed: u64) -> (Vec<(Duration, Duration)>, InMemoryViewStats) {
    println!("seed {seed}");
    let db = store(name);
    let mut other = session(&db, "other");
    // Both kinds of views that an app has: one row each, and groups.
    const LIST: &str = "SELECT id, n, title FROM tasks WHERE list = 7";
    other
        .execute(&format!(
            "CREATE MATERIALIZED VIEW mine IN MEMORY AS {LIST}"
        ))
        .unwrap();
    let (mut changes, mut rows) = other.open_view_cdc_reader_with_snapshot("mine").unwrap();
    let mut sum = BTreeMap::new();
    while let Some(batch) = rows.next_batch().unwrap() {
        add(&mut sum, &batch);
    }

    let (watchdog, stop, counts) = (
        Watchdog::default(),
        AtomicBool::new(false),
        Counts::default(),
    );
    let mut times = Vec::new();
    std::thread::scope(|scope| {
        let (db, watchdog, stop, counts) = (&*db, &watchdog, &stop, &counts);
        scope.spawn(move || watchdog.run(stop));
        for thread in 0..THREADS {
            scope.spawn(move || attack(db, watchdog, stop, thread, seed, counts));
        }
        let begin = Instant::now();
        let mut rng = Rng(seed | 1);
        let mut marked = None;
        let result = (|| -> Result<()> {
            while begin.elapsed() < time {
                // The value 5000 makes the views fail or work hard. Only one row has it, and only
                // until the next commit, or nobody could create such a view.
                let (id, n) = match marked.take() {
                    Some(id) => (id, 5001 + rng.below(ROWS)),
                    None if rng.below(4) == 0 => {
                        let id = 1 + rng.below(ROWS);
                        marked = Some(id);
                        (id, 5000)
                    }
                    None => (1 + rng.below(ROWS), 5001 + rng.below(ROWS)),
                };
                let sql = format!("UPDATE tasks SET n = {n} WHERE id = {id}");
                let start = Instant::now();
                other.execute(&sql)?;
                times.push((start - begin, start.elapsed()));
                while let Some(change) = changes.next_batch()? {
                    let mut rows = change.rows;
                    while let Some(batch) = rows.next_batch()? {
                        add(&mut sum, &batch);
                    }
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            Ok(())
        })();
        stop.store(true, Ordering::Relaxed);
        result.expect("the other app was stopped");
    });

    // Its view is complete, and so is what its reader got.
    sum.retain(|_, weight| *weight != 0);
    let rows: Vec<_> = query(&db, LIST).iter().map(|r| format!("{r:?}")).collect();
    let expected: BTreeMap<_, _> = rows.into_iter().map(|row| (row, 1)).collect();
    assert_eq!(sum, expected);
    let view = query(&db, "SELECT * FROM mine");
    let view: BTreeMap<_, _> = view.iter().map(|r| (format!("{r:?}"), 1)).collect();
    assert_eq!(view, expected);
    println!("{:?}", counts.into_inner().unwrap());
    let views = db.stats().in_memory_views;
    println!("{views:?}");
    println!("{:?}", db.stats().view_seeds);
    (times, views)
}

fn report(times: &[(Duration, Duration)]) -> Duration {
    let mut sorted: Vec<_> = times.iter().map(|&(at, took)| (took, at)).collect();
    sorted.sort_unstable();
    let at = |per_mille: usize| sorted[(sorted.len() - 1) * per_mille / 1000].0;
    println!(
        "{} commits, median {:.1?}, p99 {:.1?}, slowest {:?}",
        sorted.len(),
        at(500),
        at(990),
        sorted.iter().rev().take(5).collect::<Vec<_>>()
    );
    at(1000)
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

#[test]
fn a_hostile_app_does_not_stop_another_one() {
    let (times, _) = run(
        "hostile_short",
        Duration::from_secs(5),
        number("FDB_SEED", 1),
    );
    report(&times);
}

/// The release check. `FDB_SEED` and `FDB_SECS` select the seed and the time.
#[test]
#[ignore = "timing, run in release mode on an idle host"]
fn a_hostile_app_delays_no_commit_for_100_ms() {
    let time = Duration::from_secs(number("FDB_SECS", 60));
    let (times, views) = run("hostile_long", time, number("FDB_SEED", 1));
    let slowest = report(&times);
    // Otherwise the app has not tried hard enough.
    assert!(
        views.evicted_failed > 0 && views.evicted_too_slow > 0 && views.evicted_out_of_memory > 0,
        "{views:?}"
    );
    assert!(slowest < Duration::from_millis(100), "{slowest:?}");
}
