//! `IN MEMORY (contents = none)`: views that deliver changes and keep no rows.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fdb::sql::types::format_value;
use fdb::{
    Database, DbConfig, Error, EvictionReason, Result, SqlResult, SqlSession, StatementKind, Value,
    ViewReader, ViewRefreshMode, ViewRows, ViewStorage,
};
use support::{Rng, TestDb, config, int};

const MIB: usize = 1 << 20;
const TASKS: &str = "CREATE TABLE tasks (id BIGINT PRIMARY KEY, list BIGINT NOT NULL,
    title VARCHAR, done BOOLEAN NOT NULL, n BIGINT NOT NULL);
    CREATE TABLE old (id BIGINT PRIMARY KEY, list BIGINT NOT NULL, title VARCHAR);";
const OPEN: &str = "SELECT list, id, title FROM tasks WHERE NOT done";

/// The rows of a change by their text, with their weights.
type Sum = BTreeMap<String, i64>;

fn store(name: &str, config: DbConfig) -> TestDb {
    let db = TestDb::with_config(name, config);
    db.sql(TASKS);
    db
}

/// With and without the fast path.
fn grouping(group: bool) -> DbConfig {
    let mut config = config();
    config.group_commit.enabled = group;
    config
}

fn session(db: &Arc<Database>, user: Option<&str>) -> SqlSession {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(user).unwrap();
    session
}

fn try_run(db: &Arc<Database>, user: Option<&str>, sql: &str) -> Result<()> {
    session(db, user).execute_batch(sql).map(drop)
}

/// A view without contents. `options` come after `contents = none`.
fn try_create(
    db: &Arc<Database>,
    user: Option<&str>,
    name: &str,
    options: &str,
    query: &str,
) -> Result<()> {
    let sql =
        format!("CREATE MATERIALIZED VIEW {name} IN MEMORY (contents = none{options}) AS {query}");
    try_run(db, user, &sql)
}

#[track_caller]
fn create(db: &Arc<Database>, user: Option<&str>, name: &str, query: &str) {
    try_create(db, user, name, "", query).unwrap_or_else(|e| panic!("{name}: {query}: {e}"));
}

fn follow(db: &Arc<Database>, user: Option<&str>, view: &str) -> Result<ViewReader> {
    session(db, user).open_view_cdc_reader(view)
}

fn add_row(sum: &mut Sum, row: &[Value], weight: i64) {
    let row: Vec<_> = row.iter().map(format_value).collect();
    *sum.entry(row.join("|")).or_default() += weight;
}

fn add(sum: &mut Sum, mut rows: ViewRows) -> Result<()> {
    while let Some(batch) = rows.next_batch()? {
        let mut values = Vec::new();
        batch.append_rows(&mut values)?;
        for (i, row) in values.iter().enumerate() {
            add_row(sum, row, batch.weights.as_ref().map_or(1, |w| w.value(i)));
        }
    }
    sum.retain(|_, weight| *weight != 0);
    Ok(())
}

/// Every change that has arrived, with its commit.
fn changes(reader: &mut ViewReader) -> Result<Vec<(u64, Sum)>> {
    let mut all: Vec<(u64, Sum)> = Vec::new();
    while let Some(change) = reader.next_batch()? {
        assert!(all.last().is_none_or(|(ts, _)| *ts < change.commit_ts));
        assert_eq!(reader.position(), change.commit_ts);
        let mut sum = Sum::new();
        add(&mut sum, change.rows)?;
        all.push((change.commit_ts, sum));
    }
    Ok(all)
}

fn rows_of(session: &mut SqlSession, sql: &str) -> Sum {
    let Ok(SqlResult::Query { rows, .. }) = session.execute(sql) else {
        panic!("{sql}")
    };
    let mut sum = Sum::new();
    rows.iter().for_each(|row| add_row(&mut sum, row, 1));
    sum
}

/// The rows of `query` in a transaction, and the commit that it reads at.
fn snapshot(db: &Arc<Database>, user: Option<&str>, query: &str) -> (u64, Sum) {
    let mut session = session(db, user);
    session.execute("BEGIN").unwrap();
    let read_ts = session.read_ts().unwrap();
    let rows = rows_of(&mut session, query);
    session.execute("COMMIT").unwrap();
    (read_ts, rows)
}

fn stats(db: &Database, view: &str) -> fdb::ViewMemoryStats {
    db.view_memory_stats(view).unwrap()
}

/// `INSERT` for rows of `tasks` with the IDs, where every fourth one is done.
fn insert(ids: std::ops::Range<i64>) -> String {
    let row = |id| {
        let done = id % 4 == 0;
        format!("({id}, {}, 'title of {id}', {done}, 1)", id % 10)
    };
    let rows: Vec<_> = ids.map(row).collect();
    format!("INSERT INTO tasks VALUES {}", rows.join(", "))
}

#[test]
fn the_option_is_checked_and_shown() {
    let db = store("nc_options", config());
    db.sql("CREATE MATERIALIZED VIEW full IN MEMORY AS SELECT id FROM tasks");
    for (i, (options, limit)) in [
        ("contents = none", 64 * MIB),
        ("CONTENTS = NONE, limit_bytes = 2097152", 2 * MIB),
        ("limit_bytes = 2097152, contents = none", 2 * MIB),
    ]
    .into_iter()
    .enumerate()
    {
        db.sql(&format!(
            "CREATE MATERIALIZED VIEW v{i} IN MEMORY ({options}) AS {OPEN}"
        ));
        let view = db.get_view(&format!("v{i}")).unwrap();
        assert_eq!(
            view.storage(),
            ViewStorage::InMemory {
                limit_bytes: limit,
                limit_step: None,
                contents: false
            }
        );
        assert!(!view.has_contents());
        let shown = rows_of(
            &mut session(&db, None),
            &format!("EXPLAIN DBSP CREATE MATERIALIZED VIEW x IN MEMORY ({options}) AS {OPEN}"),
        );
        let shown: Vec<_> = shown.into_keys().collect();
        let line = format!("Storage: InMemory(limit_bytes={limit}, contents=none)");
        assert!(shown.join("\n").contains(&line), "{shown:?}");
        assert!(!shown.join("\n").contains("OutputSpine"), "{shown:?}");
    }

    let refused = |sql: &str, part: &str| {
        let error = try_run(&db, None, sql).unwrap_err();
        assert!(error.to_string().contains(part), "{sql}: {error}");
        assert!(db.get_view("bad").is_none());
    };
    for (options, part) in [
        ("IN MEMORY (contents = all)", "contents can only be none"),
        ("IN MEMORY (contents = 'none')", "contents can only be none"),
        ("IN MEMORY (contents)", "expected"),
        ("IN MEMORY (contents = none, contents = none)", "contents"),
        ("WITH (contents = none)", "expected (ttl_secs"),
        ("(contents = none)", "Expected"),
        ("REFRESH ASYNC IN MEMORY (contents = none)", "REFRESH SYNC"),
    ] {
        refused(
            &format!("CREATE MATERIALIZED VIEW bad {options} AS {OPEN}"),
            part,
        );
    }
    // The same name again.
    refused(
        &format!("CREATE MATERIALIZED VIEW v0 IN MEMORY (contents = none) AS {OPEN}"),
        "exists",
    );
    db.sql(&format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS v0 IN MEMORY (contents = none) AS {OPEN}"
    ));
}

#[test]
fn only_queries_that_need_no_contents_are_accepted() {
    let mut large = config();
    large.exec.in_memory_view_budget_bytes = 1 << 30;
    let db = store("nc_queries", large);
    db.sql(
        "CREATE USER app; GRANT CREATE VIEW ON DATABASE TO app; GRANT SELECT ON old TO app;
        GRANT SELECT (id, list, title) ON tasks TO app WHERE NOT done AND list < 100",
    );
    db.sql("CREATE MATERIALIZED VIEW full IN MEMORY AS SELECT id FROM tasks");
    db.sql("GRANT SELECT ON full TO app");
    let kept = [
        "SELECT id FROM tasks",
        "SELECT id + 1 AS x, UPPER(title) AS t FROM tasks WHERE title LIKE 'a%' OR list IN (1, 2)",
        "SELECT id FROM tasks UNION ALL SELECT id FROM old WHERE list > 1",
        "SELECT x.id FROM (SELECT id, list FROM tasks) x WHERE x.list = 1",
        "WITH a AS (SELECT id FROM tasks) SELECT id FROM a",
    ];
    let refused = [
        "SELECT t.id FROM tasks t JOIN old o ON t.id = o.id",
        "SELECT t.id FROM tasks t LEFT JOIN old o ON t.id = o.id",
        "SELECT id FROM tasks WHERE id IN (SELECT id FROM old)",
        "SELECT list, COUNT(*) AS c FROM tasks GROUP BY list",
        "SELECT COUNT(*) AS c FROM tasks",
        "SELECT DISTINCT list FROM tasks",
        "SELECT id FROM tasks UNION SELECT id FROM old",
        "SELECT id FROM tasks ORDER BY id LIMIT 5",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM tasks",
        "SELECT id FROM full",
        "SELECT id FROM tasks UNION ALL SELECT id FROM full",
        // The optimizer removes the view.
        "SELECT id FROM tasks UNION ALL SELECT id FROM full WHERE 1 = 2",
    ];
    for user in [None, Some("app")] {
        for (i, query) in kept.into_iter().enumerate() {
            let name = format!("v{i}_{}", user.unwrap_or("host"));
            create(&db, user, &name, query);
        }
        for query in refused {
            let error = try_create(&db, user, "bad", "", query).unwrap_err();
            assert!(
                matches!(&error, Error::ViewNotIncremental(text) if text.contains("contents")),
                "{query}: {error}"
            );
            assert!(db.get_view("bad").is_none());
            if user.is_none() {
                let explain = format!(
                    "EXPLAIN DBSP CREATE MATERIALIZED VIEW bad IN MEMORY (contents = none) AS {query}"
                );
                let shown = try_run(&db, None, &explain).unwrap_err();
                assert_eq!(shown.to_string(), error.to_string(), "{query}");
            }
        }
    }
    let claimed = db.stats().in_memory_views.claimed_bytes;
    assert_eq!(
        claimed, 0,
        "contents=none and refused views reserve nothing"
    );
}

/// Any code that is forgotten would find a view with zero rows.
#[test]
fn reading_the_contents_is_always_an_error() {
    let db = store("nc_reading", config());
    db.sql(
        "CREATE USER app; GRANT SELECT, INSERT, UPDATE, DELETE ON tasks TO app;
         GRANT CREATE VIEW, CREATE TABLE ON DATABASE TO app; CREATE USER other;
         GRANT CREATE VIEW, CREATE TABLE ON DATABASE TO other",
    );
    db.sql(&insert(0..10));
    let query = "SELECT id, list, title, done, n FROM tasks";
    // For its creator and the host, and hidden from `other`.
    create(&db, Some("app"), "v", query);
    let direct = [
        "SELECT * FROM v",
        "SELECT id FROM v WHERE id = 1",
        "SELECT id FROM v WHERE 1 = 2",
        "SELECT id FROM v LIMIT 0",
        "SELECT COUNT(*) FROM v",
        "SELECT 1 AS x WHERE EXISTS (SELECT 1 FROM v)",
        "SELECT t.id FROM tasks t LEFT JOIN v ON t.id = v.id",
        "SELECT id FROM tasks UNION ALL SELECT id FROM v",
        "WITH a AS (SELECT * FROM v) SELECT COUNT(*) FROM a",
        "CREATE TABLE made AS SELECT * FROM v",
        "CREATE VIEW made AS SELECT * FROM v",
        "CREATE MATERIALIZED VIEW made AS SELECT id FROM v",
        "CREATE MATERIALIZED VIEW made IN MEMORY AS SELECT id FROM v",
        "CREATE MATERIALIZED VIEW made IN MEMORY REFRESH ASYNC AS SELECT COUNT(*) AS c FROM v",
        "CREATE MATERIALIZED VIEW made IN MEMORY (contents = none) AS SELECT id FROM v",
        "INSERT INTO tasks SELECT id + 100, list, title, done, n FROM v",
        "DELETE FROM tasks USING v WHERE tasks.id = v.id",
    ];
    for user in [None, Some("app"), Some("other")] {
        let right = |error: &Error| match user {
            Some("other") => {
                matches!(error, Error::TableNotFound(name) if name == "v" || name == "tasks")
            }
            _ => matches!(error, Error::ViewWithoutContents(name) if name == "v"),
        };
        // `EXPLAIN` is for the host.
        let explain = ["EXPLAIN SELECT * FROM v", "EXPLAIN ANALYZE SELECT * FROM v"];
        for sql in direct
            .into_iter()
            .chain(explain.into_iter().filter(|_| user.is_none()))
        {
            let error = try_run(&db, user, sql).unwrap_err();
            assert!(right(&error), "{user:?}: {sql}: {error:?}");
        }
        let mut session = session(&db, user);
        let error = session.prepare("SELECT id FROM v LIMIT 0").err().unwrap();
        assert!(right(&error), "{user:?}: {error:?}");
        let error = session.execute_stream("SELECT * FROM v").err().unwrap();
        assert!(right(&error), "{user:?}: {error:?}");
        let error = session.open_view_cdc_reader_with_snapshot("v").err();
        assert!(error.as_ref().is_some_and(right), "{user:?}: {error:?}");
        let error = session.ingest_target("v").err();
        assert!(error.as_ref().is_some_and(right), "{user:?}: {error:?}");
        // This is what works.
        let reader = session.open_view_cdc_reader("v");
        match user {
            Some("other") => assert!(right(&reader.err().unwrap())),
            _ => drop(reader.unwrap()),
        }
        assert!(session.execute("INSERT INTO v (id) VALUES (1)").is_err());
        assert!(db.get_view("made").is_none() && db.table_id("made").is_err());
    }
    let without = |error: Error| {
        assert!(
            matches!(&error, Error::ViewWithoutContents(name) if name == "v"),
            "{error:?}"
        );
    };
    without(db.ingest_target("v").err().unwrap());
    without(db.open_view_cdc_reader_with_snapshot("v").err().unwrap());
    let view = db.get_view("v").unwrap();
    without(view.snapshot_output().err().unwrap());
    without(view.materialize_rows().unwrap_err());
    db.sql("INSERT INTO tasks VALUES (50, 1, 'x', FALSE, 1)");
    assert!(view.last_delta().is_none());
    assert!(db.view_applied_commit_ts("v").unwrap() >= db.latest_commit_ts());

    // Definitions that were bound to a view with contents.
    let full = "SELECT * FROM w";
    db.sql(&format!("CREATE MATERIALIZED VIEW w IN MEMORY AS {query}"));
    let mut host = session(&db, None);
    let prepared = host.prepare(full).unwrap();
    let target = db.ingest_target("w").unwrap();
    assert_eq!(rows_of(&mut host, full).len(), 11);
    db.sql("DROP MATERIALIZED VIEW w");
    create(&db, None, "w", query);
    let error = host.execute_prepared(&prepared, &[]).unwrap_err();
    assert!(matches!(error, Error::StatementInvalidated(_)), "{error:?}");
    let rows = [(
        vec![
            int(60),
            int(1),
            support::text("x"),
            Value::Bool(false),
            int(1),
        ],
        1,
    )];
    let error = db.apply(&[support::delta_for(&target, &rows)]).unwrap_err();
    assert!(matches!(error, Error::IngestTargetInvalid(_)), "{error:?}");
}

#[test]
fn a_session_needs_the_kind_of_a_query_to_follow() {
    let db = store("nc_allowed", config());
    create(&db, None, "v", OPEN);
    let mut host = session(&db, None);
    host.set_allowed(&[StatementKind::Write]);
    let error = host.open_view_cdc_reader("v").err().unwrap();
    assert!(matches!(
        error,
        Error::StatementNotAllowed(StatementKind::Query)
    ));
    host.set_allowed(&[StatementKind::Query]);
    host.open_view_cdc_reader("v").unwrap();
    let error = host.open_view_cdc_reader("missing").err().unwrap();
    assert!(error.to_string().contains("not found"), "{error:?}");
}

/// Its query fails for rows that are there already, so reading any of them would be noticed.
#[test]
fn creating_reads_no_table() {
    let db = store("nc_create", config());
    db.sql("INSERT INTO tasks VALUES (1, 1, 'one', FALSE, 0), (2, 1, 'two', FALSE, 5)");
    let query = "SELECT id, 10 / n AS q FROM tasks";
    let with = format!("CREATE MATERIALIZED VIEW w IN MEMORY AS {query}");
    assert!(try_run(&db, None, &with).is_err());
    create(&db, None, "v", query);
    let mut reader = follow(&db, None, "v").unwrap();
    db.sql("INSERT INTO tasks VALUES (3, 1, 'three', FALSE, 2)");
    db.sql("DELETE FROM tasks WHERE id = 2");
    let sums: Vec<_> = changes(&mut reader)
        .unwrap()
        .into_iter()
        .map(|c| c.1)
        .collect();
    let row = |text: &str, weight| Sum::from([(text.to_string(), weight)]);
    assert_eq!(sums, [row("3|5", 1), row("2|2", -1)]);

    // Constant rows never change.
    create(
        &db,
        None,
        "c",
        "SELECT id FROM tasks WHERE n > 0 UNION ALL VALUES (-1), (-2)",
    );
    let mut reader = follow(&db, None, "c").unwrap();
    db.sql("INSERT INTO tasks VALUES (4, 1, 'four', FALSE, 2)");
    let changed = changes(&mut reader).unwrap();
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].1, row("4", 1));
}

#[test]
fn a_commit_that_changes_nothing_in_the_result_delivers_nothing() {
    for group in [true, false] {
        let db = store(&format!("nc_nothing_{group}"), grouping(group));
        db.sql(&insert(1..9));
        create(&db, None, "v", OPEN);
        let mut reader = follow(&db, None, "v").unwrap();
        db.sql("UPDATE tasks SET n = 7");
        db.sql("UPDATE tasks SET title = 'done' WHERE done");
        db.sql("INSERT INTO old VALUES (1, 1, 'x')");
        db.sql("BEGIN; DELETE FROM tasks; ROLLBACK");
        db.sql(
            "BEGIN; INSERT INTO tasks VALUES (90, 1, 'x', FALSE, 1);
            DELETE FROM tasks WHERE id = 90; COMMIT",
        );
        assert!(changes(&mut reader).unwrap().is_empty());
        db.sql("UPDATE tasks SET title = 'new' WHERE id = 1");
        let changed = changes(&mut reader).unwrap();
        assert_eq!(changed.len(), 1);
        assert_eq!(
            changed[0].1,
            Sum::from([("1|1|title of 1".into(), -1), ("1|1|new".into(), 1)])
        );
    }
}

/// What the queries of the random runs read.
const QUERIES: [&str; 5] = [
    OPEN,
    "SELECT id, list * 2 AS l, UPPER(title) AS t FROM tasks WHERE list <> 3 OR title IS NULL",
    "SELECT id, title FROM tasks WHERE list < 4 UNION ALL SELECT id, title FROM old",
    // The same row many times.
    "SELECT list FROM tasks UNION ALL SELECT list FROM tasks WHERE done",
    "SELECT * FROM tasks",
];

/// One transaction. Most are small, some are too large for the fast path of a view with 1 MiB.
fn transaction(rng: &mut Rng, writer: i64) -> String {
    let long = "t".repeat(100);
    let own = |rng: &mut Rng| writer * 1_000_000 + rng.below(3000) as i64;
    let mut sql = String::from("BEGIN;");
    for _ in 0..1 + rng.below(4) {
        let (a, list) = (own(rng), rng.below(6));
        let title = ["'a'", "'b'", "NULL"][rng.below(3)];
        let next = match rng.below(20) {
            0 => format!(
                "DELETE FROM tasks WHERE id BETWEEN {a} AND {a} + 1500;
                 INSERT INTO tasks SELECT {a} + i, i % 6, '{long}', i % 3 = 0, i
                 FROM generate_series(0, 1500) AS s(i)"
            ),
            1 => format!("DELETE FROM tasks WHERE id BETWEEN {a} AND {a} + 1000"),
            2..=5 => format!("UPDATE tasks SET title = {title} WHERE id BETWEEN {a} AND {a} + 40"),
            6..=8 => format!("UPDATE tasks SET done = NOT done WHERE id BETWEEN {a} AND {a} + 40"),
            9..=10 => format!("UPDATE tasks SET n = n + 1 WHERE id BETWEEN {a} AND {a} + 40"),
            11..=12 => format!(
                "DELETE FROM old WHERE id = {a}; INSERT INTO old VALUES ({a}, {list}, {title})"
            ),
            13 => format!("DELETE FROM old WHERE id BETWEEN {a} AND {a} + 500"),
            _ => format!(
                "DELETE FROM tasks WHERE id = {a};
                 INSERT INTO tasks VALUES ({a}, {list}, {title}, {}, 1)",
                rng.below(2) == 0
            ),
        };
        sql += &next;
        sql += ";";
    }
    sql + ["COMMIT", "COMMIT", "COMMIT", "COMMIT", "ROLLBACK"][rng.below(5)]
}

/// `FDB_CONTENTS_SEED` and `FDB_CONTENTS_STEPS` select the seed and the transactions per writer.
fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

const WRITERS: i64 = 3;

/// Compare every change with the one of an ordinary view with the same query.
fn same_changes_as_an_ordinary_view(group: bool) {
    let seed = number("FDB_CONTENTS_SEED", 1);
    let steps = number("FDB_CONTENTS_STEPS", 60);
    println!("seed {seed}, {steps} transactions per writer, group commit {group}");
    let mut config = grouping(group);
    config.exec.in_memory_view_budget_bytes = 8 << 30;
    let db = store(&format!("nc_random_{group}"), config);
    db.sql("CREATE USER all_rows; GRANT SELECT ON tasks TO all_rows; GRANT SELECT ON old TO all_rows;
        CREATE USER some; GRANT SELECT (id, list, title) ON tasks TO some WHERE NOT done AND list > 1;
        GRANT SELECT (id, list, title) ON old TO some WHERE title IS NOT NULL;
        GRANT CREATE VIEW ON DATABASE TO all_rows; GRANT CREATE VIEW ON DATABASE TO some; CREATE USER bystander;
        CREATE INDEX by_list ON tasks (list)");
    db.sql(&insert(0..2000));

    let mut pairs = Vec::new();
    for user in [None, Some("all_rows"), Some("some")] {
        for (i, query) in QUERIES.into_iter().enumerate() {
            // Hidden columns.
            let query = match (user, i) {
                (Some("some"), 0) => "SELECT list, id, title FROM tasks",
                (Some("some"), 3) => "SELECT list FROM tasks UNION ALL SELECT list FROM tasks",
                _ => query,
            };
            let name = format!("{}_{i}", user.unwrap_or("host"));
            let full = format!(
                "CREATE MATERIALIZED VIEW {name}_full IN MEMORY (limit_bytes = 268435456) AS {query}"
            );
            try_run(&db, user, &full).unwrap();
            // Small enough that large changes take the exact path.
            create(&db, user, &format!("{name}_none"), query);
            pairs.push((user, name));
        }
    }
    // These need the exact path for commits that also change the views above.
    db.sql(
        "CREATE MATERIALIZED VIEW totals IN MEMORY AS
        SELECT list, COUNT(*) AS c FROM tasks WHERE id < 1000000 GROUP BY list",
    );
    db.sql(
        "CREATE MATERIALIZED VIEW joined AS
        SELECT t.id, o.title FROM tasks t JOIN old o ON t.id = o.id",
    );

    let mut readers: Vec<_> = pairs
        .iter()
        .map(|(user, name)| {
            let open = |kind: &str| follow(&db, *user, &format!("{name}_{kind}")).unwrap();
            (name, [open("full"), open("none")], [Vec::new(), Vec::new()])
        })
        .collect();
    let running = AtomicUsize::new(WRITERS as usize);
    /// Also ends the loop below if a writer panics.
    struct Done<'a>(&'a AtomicUsize);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Release);
        }
    }
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (db, running) = (&db, &running);
            scope.spawn(move || {
                let _done = Done(running);
                let mut rng = Rng((seed * 1000 + writer as u64 + 1).wrapping_mul(0x9E37_79B9));
                for step in 0..steps {
                    let sql = transaction(&mut rng, writer);
                    let mut session = session(db, None);
                    if let Err(error) = session.execute_batch(&sql) {
                        assert!(
                            matches!(error, Error::WriteConflict { .. }),
                            "{sql}: {error}"
                        );
                    }
                    if writer == 0 && step % 10 == 5 {
                        // Rights that change nothing for the others.
                        db.sql(
                            "GRANT SELECT ON old TO bystander; REVOKE SELECT ON old FROM bystander",
                        );
                    }
                }
            });
        }
        let mut last = false;
        while !last {
            last = running.load(Ordering::Acquire) == 0;
            for (name, pair, seen) in &mut readers {
                for (reader, seen) in pair.iter_mut().zip(seen) {
                    seen.extend(changes(reader).unwrap_or_else(|e| panic!("{name}: {e}")));
                }
            }
        }
    });
    let mut compared = 0;
    for (name, _, [full, none]) in &readers {
        assert!(full.len() > steps as usize / 2, "{name}: {}", full.len());
        for (full, none) in full.iter().zip(none) {
            assert_eq!(full, none, "{name}");
        }
        assert_eq!(full.len(), none.len(), "{name}");
        assert!(none.iter().all(|(_, sum)| !sum.is_empty()), "{name}");
        compared += full.len();
        let stats = stats(&db, &format!("{name}_none"));
        assert_eq!((stats.state_bytes, stats.runs), (0, 0), "{name}");
    }
    println!("compared {compared} changes");
}

#[test]
fn random_changes_equal_those_of_an_ordinary_view_with_group_commit() {
    same_changes_as_an_ordinary_view(true);
}

#[test]
fn random_changes_equal_those_of_an_ordinary_view_without_group_commit() {
    same_changes_as_an_ordinary_view(false);
}

#[test]
fn a_session_tells_the_commit_that_its_transaction_reads() {
    let db = store("nc_read_ts", grouping(true));
    db.sql("CREATE USER app; GRANT SELECT ON tasks TO app");
    let mut app = session(&db, Some("app"));
    assert_eq!(app.read_ts(), None);
    app.execute("BEGIN").unwrap();
    let first = app.read_ts().unwrap();
    assert_eq!(first, db.latest_commit_ts());

    // It stays, with commits of others and after a statement that fails.
    db.sql(&insert(0..3));
    app.execute("SELECT 1 / 0").unwrap_err();
    assert_eq!(app.read_ts(), Some(first));
    assert!(rows_of(&mut app, "SELECT id FROM tasks").is_empty());
    app.execute("COMMIT").unwrap();
    assert_eq!(app.read_ts(), None);

    // Its own changes get a commit of their own, later.
    let mut host = session(&db, None);
    host.execute("BEGIN").unwrap();
    let second = host.read_ts().unwrap();
    assert!(second > first);
    host.execute(&insert(3..4)).unwrap();
    assert_eq!(host.read_ts(), Some(second));
    host.execute("COMMIT").unwrap();
    assert!(db.latest_commit_ts() > second);
    host.execute("BEGIN").unwrap();
    assert_eq!(host.read_ts(), Some(db.latest_commit_ts()));
    host.execute("ROLLBACK").unwrap();
    assert_eq!(host.read_ts(), None);
}

/// Opening at any moment, then a query and the changes after it give the rows of every later
/// query.
#[test]
fn a_query_and_the_changes_after_it_equal_every_later_query() {
    for group in [true, false] {
        let db = store(&format!("nc_snapshot_{group}"), grouping(group));
        db.sql(
            "CREATE USER app; GRANT SELECT (id, list, title, done) ON tasks TO app WHERE list <> 2;
            GRANT CREATE VIEW ON DATABASE TO app",
        );
        db.sql(&insert(0..500));
        create(&db, Some("app"), "v", OPEN);
        // `(contents)` for comparison, since the reader is new for these too.
        try_run(
            &db,
            Some("app"),
            &format!("CREATE MATERIALIZED VIEW full AS {OPEN}"),
        )
        .unwrap();
        let stop = AtomicBool::new(false);
        let rounds = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for writer in 0..2 {
                let (db, stop) = (&db, &stop);
                scope.spawn(move || {
                    let mut rng = Rng(99 + writer as u64);
                    while !stop.load(Ordering::Relaxed) {
                        _ = session(db, None).execute_batch(&transaction(&mut rng, writer));
                    }
                });
            }
            let followers: Vec<_> = ["v", "full", "v"]
                .into_iter()
                .map(|view| {
                    let (db, rounds) = (&db, &rounds);
                    scope.spawn(move || {
                        let until = Instant::now() + Duration::from_secs(6);
                        while Instant::now() < until {
                            let mut reader = follow(db, Some("app"), view).unwrap();
                            let position = reader.position();
                            assert!(db.begin_txn().read_ts() >= position);
                            let (read_ts, mut sum) = snapshot(db, Some("app"), OPEN);
                            assert!(read_ts >= position);
                            let mut pending = Vec::new();
                            for _ in 0..5 {
                                let (later, expected) = snapshot(db, Some("app"), OPEN);
                                // Waits until all readers have the changes up to it.
                                assert!(db.latest_commit_ts() >= later);
                                pending.extend(changes(&mut reader).unwrap());
                                let after = pending.iter().position(|(ts, _)| *ts > later);
                                let rest = pending.split_off(after.unwrap_or(pending.len()));
                                for (ts, change) in std::mem::replace(&mut pending, rest) {
                                    if ts > read_ts {
                                        for (row, weight) in change {
                                            *sum.entry(row).or_default() += weight;
                                        }
                                    }
                                }
                                sum.retain(|_, weight| *weight != 0);
                                assert_eq!(sum, expected, "{view}: {read_ts} to {later}");
                                rounds.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    })
                })
                .collect();
            let results: Vec<_> = followers.into_iter().map(|f| f.join()).collect();
            stop.store(true, Ordering::Relaxed);
            results.into_iter().for_each(|r| r.unwrap());
        });
        println!("group commit {group}: {} comparisons", rounds.into_inner());
    }
}

#[test]
fn rights_are_those_of_an_ordinary_view() {
    let db = store("nc_rights", config());
    db.sql(
        "CREATE USER first; CREATE USER second; CREATE USER more; CREATE USER none;
        GRANT CREATE VIEW ON DATABASE TO first;
        GRANT SELECT (id, list, title) ON tasks TO first WHERE list = 1;
        GRANT SELECT (id, list, title) ON tasks TO second WHERE list = 1;
        GRANT SELECT ON tasks TO more",
    );
    create(&db, Some("first"), "m", "SELECT id, title FROM tasks");
    for user in ["more", "none"] {
        let error = follow(&db, Some(user), "m").err().unwrap();
        assert!(
            matches!(error, Error::TableNotFound(_)),
            "{user}: {error:?}"
        );
    }
    // A right to the view itself does not help.
    db.sql("GRANT SELECT ON m TO more");
    let error = follow(&db, Some("more"), "m").err().unwrap();
    assert!(matches!(error, Error::AccessDenied { .. }), "{error:?}");
    // Now it may know that the view exists, and what it cannot do.
    let error = try_run(&db, Some("more"), "SELECT * FROM m").unwrap_err();
    assert!(matches!(error, Error::ViewWithoutContents(_)), "{error:?}");

    let mut first = follow(&db, Some("first"), "m").unwrap();
    let mut second = follow(&db, Some("second"), "m").unwrap();
    let mut host = follow(&db, None, "m").unwrap();
    db.sql("INSERT INTO tasks VALUES (1, 1, 'mine', FALSE, 1), (2, 2, 'hidden', FALSE, 1)");
    for reader in [&mut first, &mut second, &mut host] {
        let changed = changes(reader).unwrap();
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].1, Sum::from([("1|mine".into(), 1)]));
    }

    // One change is read but not its rows, and one is queued.
    db.sql("INSERT INTO tasks VALUES (3, 1, 'three', FALSE, 1)");
    let mut unread = second.next_batch().unwrap().unwrap().rows;
    db.sql("INSERT INTO tasks VALUES (4, 1, 'four', FALSE, 1)");
    db.sql("REVOKE SELECT ON tasks FROM second");
    assert!(matches!(unread.next_batch(), Err(Error::RightsChanged(_))));
    assert!(matches!(second.next_batch(), Err(Error::RightsChanged(_))));
    assert_eq!(changes(&mut first).unwrap().len(), 2);

    // The view goes with the rights of its creator.
    db.sql("REVOKE SELECT ON tasks FROM first");
    assert!(matches!(first.next_batch(), Err(Error::RightsChanged(_))));
    assert!(host.next_batch().and_then(|_| host.next_batch()).is_err());
    assert!(db.get_view("m").is_none());
    drop((first, second, host, unread));
    assert_eq!(db.stats().in_memory_views.claimed_bytes, 0);
}

#[test]
fn a_view_whose_query_fails_is_given_up_and_the_commit_succeeds() {
    for (group, user) in [
        (true, None),
        (false, None),
        (true, Some("app")),
        (false, Some("app")),
    ] {
        let db = store(
            &format!("nc_fails_{group}_{}", user.is_some()),
            grouping(group),
        );
        db.sql(
            "CREATE USER app; GRANT SELECT ON tasks TO app; GRANT CREATE VIEW ON DATABASE TO app",
        );
        create(&db, user, "q", "SELECT id, 10 / n AS q FROM tasks");
        create(&db, user, "v", OPEN);
        let mut failing = follow(&db, user, "q").unwrap();
        let mut other = follow(&db, user, "v").unwrap();
        db.sql("INSERT INTO tasks VALUES (1, 1, 'x', FALSE, 0)");
        let failed = |error: Option<Error>| {
            assert!(
                matches!(&error, Some(Error::ViewEvicted {
                    view, reason: EvictionReason::Failed(text), ..
                }) if view == "q" && text.contains("division by zero")),
                "{error:?}"
            );
        };
        failed(failing.next_batch().err());
        failed(follow(&db, user, "q").err());
        failed(db.view_applied_commit_ts("q").err());
        failed(db.get_view("q").unwrap().snapshot_output().err());
        assert_eq!(changes(&mut other).unwrap().len(), 1);
        drop(failing);
        assert_eq!(stats(&db, "q").used_bytes, 0);

        // It can be created again, although the row is still there.
        db.sql("DROP MATERIALIZED VIEW q");
        create(&db, user, "q", "SELECT id, 10 / n AS q FROM tasks");
        let mut again = follow(&db, user, "q").unwrap();
        db.sql("INSERT INTO tasks VALUES (2, 1, 'x', FALSE, 5)");
        assert_eq!(changes(&mut again).unwrap().len(), 1);
    }
}

/// A missing change must not go unnoticed, so the view ends if it cannot keep one.
#[test]
fn steps_and_unread_rows_that_do_not_fit_end_the_view() {
    for group in [true, false] {
        for pool in [false, true] {
            let mut config = grouping(group);
            if pool {
                config.exec.in_memory_view_user_budget_bytes = 2 * MIB;
            }
            let db = store(&format!("nc_memory_{group}_{pool}"), config);
            db.sql("CREATE USER app; GRANT SELECT ON tasks TO app; GRANT CREATE VIEW ON DATABASE TO app");
            let limit = if pool { 2 * MIB } else { MIB };
            let options = if pool { "" } else { ", limit_bytes = 1048576" };
            let create = || try_create(&db, Some("app"), "v", options, OPEN).unwrap();
            let evicted = |error: Option<Error>| {
                assert!(
                    matches!(&error, Some(Error::ViewEvicted {
                        reason: EvictionReason::OutOfMemory { limit: shown, .. }, ..
                    }) if *shown == limit),
                    "{error:?}"
                );
            };
            create();
            // Without a reader, any number of rows goes through.
            for first in (0..20_000).step_by(2000) {
                db.sql(&insert(first..first + 2000));
            }
            assert_eq!(stats(&db, "v").used_bytes, 0);

            // Rows that somebody still holds.
            let mut reader = follow(&db, Some("app"), "v").unwrap();
            let mut held = Vec::new();
            let mut next = 20_000;
            let mut expired = 0;
            // In a pool, readers end before they take the room for steps.
            while stats(&db, "v").evicted_at.is_none() && !(pool && expired == 3) {
                assert!(next < 200_000, "{:?}", stats(&db, "v"));
                db.sql(&insert(next..next + 2000));
                match reader.next_batch() {
                    Ok(change) => held.extend(change),
                    // One reader alone gets no more than a part of the memory.
                    Err(Error::CdcSlotExpired { .. }) => {
                        expired += 1;
                        reader = follow(&db, Some("app"), "v").unwrap();
                    }
                    Err(error) => evicted(Some(error)),
                }
                next += 2000;
            }
            assert!(!held.is_empty());
            if !pool {
                evicted(changes(&mut reader).err());
                evicted(follow(&db, Some("app"), "v").err());
            }
            drop((reader, held));
            let after = stats(&db, "v");
            assert_eq!((after.used_bytes, after.state_bytes), (0, 0));

            // One commit that is too large.
            db.sql("DROP MATERIALIZED VIEW v");
            assert_eq!(db.stats().in_memory_views.claimed_bytes, 0);
            create();
            let mut reader = follow(&db, Some("app"), "v").unwrap();
            db.sql(
                "INSERT INTO tasks SELECT 1000000 + i, i, 'title of ' || i, FALSE, 1
                 FROM generate_series(1, 60000) AS s(i)",
            );
            evicted(changes(&mut reader).err());
            drop(reader);
            assert_eq!(stats(&db, "v").used_bytes, 0);
        }
    }
}

#[test]
fn a_slow_view_is_given_up() {
    if !cfg!(target_os = "linux") {
        return;
    }
    for group in [true, false] {
        for of_user in [false, true] {
            let mut config = grouping(group);
            if of_user {
                config.exec.in_memory_view_user_limit_step_ms = 20;
            }
            let db = store(&format!("nc_slow_{group}_{of_user}"), config);
            db.sql("CREATE USER app; GRANT SELECT ON tasks TO app; GRANT CREATE VIEW ON DATABASE TO app");
            // Every row is searched many times.
            let terms: Vec<_> = (0..300)
                .map(|i| format!("title LIKE '%a%a%a%a%a%a%b{i}%a%'"))
                .collect();
            let query = &format!(
                "SELECT id FROM tasks WHERE {} OR id < 0",
                terms.join(" OR ")
            );
            let options = if of_user { "" } else { ", limit_step_ms = 20" };
            try_create(&db, Some("app"), "v", options, query).unwrap();
            let mut reader = follow(&db, Some("app"), "v").unwrap();
            db.sql("INSERT INTO tasks VALUES (-1, 1, 'x', FALSE, 1)");
            assert_eq!(changes(&mut reader).unwrap().len(), 1);
            db.sql(
                "CREATE TABLE long AS SELECT STRING_AGG('a', '') AS l
                 FROM generate_series(1, 3000) AS s(i);
                 INSERT INTO tasks SELECT i, 1, l, FALSE, 1
                 FROM generate_series(1, 3000) AS s(i), long",
            );
            let error = changes(&mut reader).unwrap_err();
            let right = |error: &Error| match error {
                Error::ViewEvicted { reason, .. } => match reason {
                    EvictionReason::TooSlow { .. } => !of_user,
                    EvictionReason::UserTooSlow { .. } => of_user,
                    _ => false,
                },
                _ => false,
            };
            assert!(right(&error), "{error:?}");
            assert_eq!(
                rows_of(&mut session(&db, None), "SELECT COUNT(*) FROM tasks").len(),
                1
            );
        }
    }
}

/// Only the reader ends.
#[test]
fn a_reader_that_is_too_slow_learns_it_and_the_view_stays() {
    let db = store("nc_reader", config());
    create(&db, None, "v", OPEN);
    let mut slow = follow(&db, None, "v").unwrap();
    let mut fast = follow(&db, None, "v").unwrap();
    let mut session = session(&db, None);
    let insert = session
        .prepare("INSERT INTO tasks VALUES ($1, 1, 'x', FALSE, 1)")
        .unwrap();
    let mut seen = 0;
    for id in 0..5000 {
        session.execute_prepared(&insert, &[int(id)]).unwrap();
        if id % 100 == 99 {
            seen += changes(&mut fast).unwrap().len();
        }
    }
    assert_eq!(seen, 5000);
    let error = changes(&mut slow).unwrap_err();
    assert!(matches!(error, Error::CdcSlotExpired { .. }), "{error:?}");
    let mut again = follow(&db, None, "v").unwrap();
    db.sql("INSERT INTO tasks VALUES (6000, 1, 'x', FALSE, 1)");
    assert_eq!(changes(&mut again).unwrap().len(), 1);
}

#[test]
fn memory_does_not_depend_on_the_table_and_returns_after_an_import() {
    let mut at_rest = Vec::new();
    for rows in [0, 50_000] {
        let db = store(&format!("nc_import_{rows}"), config());
        for first in (0..rows).step_by(10_000) {
            db.sql(&insert(first..first + 10_000));
        }
        create(&db, None, "v", OPEN);
        assert_eq!(stats(&db, "v").used_bytes, 0);
        let mut reader = follow(&db, None, "v").unwrap();
        let before = stats(&db, "v").used_bytes;
        db.sql(
            "INSERT INTO tasks SELECT 1000000 + i, i % 9, 'title of ' || i, FALSE, 1
             FROM generate_series(1, 100000) AS s(i)",
        );
        assert!(stats(&db, "v").used_bytes > before + MIB);
        let changed = changes(&mut reader).unwrap();
        assert_eq!((changed.len(), changed[0].1.len()), (1, 100_000));
        let after = stats(&db, "v");
        assert_eq!(after.used_bytes, before);
        assert_eq!((after.state_bytes, after.runs), (0, 0));
        at_rest.push(before);
    }
    assert_eq!(at_rest[0], at_rest[1]);
}

#[test]
fn sources_can_change_and_the_view_can_be_dropped_or_expire() {
    let db = store("nc_life", config());
    db.sql(&insert(0..10));
    create(&db, None, "v", OPEN);
    let mut reader = follow(&db, None, "v").unwrap();
    db.sql("ALTER TABLE tasks ADD COLUMN extra BIGINT DEFAULT 5");
    db.sql("INSERT INTO tasks (id, list, title, done, n) VALUES (20, 1, 'x', FALSE, 1)");
    assert_eq!(changes(&mut reader).unwrap().len(), 1);
    assert!(try_run(&db, None, "DROP TABLE tasks").is_err());
    db.sql("TRUNCATE tasks");
    let changed = changes(&mut reader).unwrap();
    assert_eq!(changed.len(), 1);
    // Three of the first ten are done.
    assert_eq!(changed[0].1.len(), 8);
    assert!(changed[0].1.values().all(|weight| *weight == -1));
    db.sql("DROP MATERIALIZED VIEW v");
    let blocking = reader.next_batch_blocking(Some(Duration::from_secs(10)));
    assert!(blocking.unwrap().is_none());
    assert!(follow(&db, None, "v").is_err());

    db.sql(&format!(
        "CREATE MATERIALIZED VIEW v IN MEMORY (contents = none) WITH (ttl_secs = 1) AS {OPEN}"
    ));
    let reader = follow(&db, None, "v").unwrap();
    std::thread::sleep(Duration::from_millis(2500));
    assert!(db.get_view("v").is_some(), "a reader keeps it");
    drop(reader);
    let until = Instant::now() + Duration::from_secs(20);
    while db.get_view("v").is_some() {
        assert!(Instant::now() < until, "never expired");
        std::thread::sleep(Duration::from_millis(50));
    }
    db.sql("DROP TABLE tasks");
}

/// It is gone like every in-memory view, and leaves nothing in the files.
#[test]
fn nothing_is_left_after_a_restart() {
    let mut db = store("nc_restart", config());
    create(&db, None, "v", OPEN);
    db.sql(&insert(0..10));
    db.reopen();
    assert!(db.get_view("v").is_none());
    create(&db, None, "v", OPEN);
    let mut reader = db.open_view_cdc_reader("v").unwrap();
    assert_eq!(reader.position(), db.latest_commit_ts());
    db.sql(&insert(10..20));
    assert!(reader.next_batch().unwrap().is_some());
    let mode = db.get_view("v").unwrap().refresh_mode();
    assert_eq!(mode, ViewRefreshMode::Sync);
}
