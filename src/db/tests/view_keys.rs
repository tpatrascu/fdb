//! The unique keys of materialized views (ST-18). Plans leave out joins and `DISTINCT` because of them, so
//! a key that does not hold in every state of a view gives wrong rows.

use std::collections::BTreeSet;

use super::*;
use crate::sql::opt::stats::{PlanRule, TableStatsProvider};
use crate::{SqlResult, SqlSession};

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("fdb_view_keys_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, Self::config()).unwrap());
        let fx = Self { dir, db };
        fx.sql(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, k BIGINT, f DOUBLE, s VARCHAR, n BIGINT NOT NULL);
             CREATE TABLE o (id BIGINT PRIMARY KEY, k BIGINT, f DOUBLE, s VARCHAR)",
        );
        fx
    }

    fn config() -> DbConfig {
        let mut config = DbConfig {
            sync_on_commit: false,
            ..DbConfig::default()
        };
        config.exec.view_checkpoint_delta_bytes = 0;
        config
    }

    fn reopen(self) -> Self {
        let Self { dir, db } = self;
        assert!(Arc::into_inner(db).is_some(), "still shared");
        let db = Arc::new(Database::open(&dir, Self::config()).unwrap());
        Self { dir, db }
    }

    fn sql(&self, sql: &str) {
        (SqlSession::new(Arc::clone(&self.db)).execute_batch(sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// The values that can be confusing as keys: `NULL`, both zeros and `NaN`.
    fn fill(&self, rows: std::ops::Range<i64>) {
        let (from, to) = (rows.start, rows.end - 1);
        let float =
            "CASE i % 6 WHEN 0 THEN CAST('0.0' AS DOUBLE) WHEN 1 THEN CAST('-0.0' AS DOUBLE)
                     WHEN 2 THEN CAST('NaN' AS DOUBLE) WHEN 3 THEN NULL ELSE i % 5 + 0.5 END";
        let key = "CASE WHEN i % 7 = 0 THEN NULL ELSE i % 11 END";
        self.sql(&format!(
            "INSERT INTO t SELECT i, {key}, {float}, 's' || (i % 4), i % 3
             FROM generate_series({from}, {to}) AS g(i);
             INSERT INTO o SELECT i, {key}, {float}, 's' || (i % 5)
             FROM generate_series({from}, {to}) AS g(i)"
        ));
    }

    /// Fails if two rows of the view are equal in one of its keys.
    fn check(&self, name: &str) {
        let view = self.db.get_view(name).unwrap();
        check_keys(name, &view.keys().unique, &view.materialize_rows().unwrap());
    }

    fn close(self) {
        drop(self.db);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn check_keys(name: &str, keys: &[Vec<usize>], rows: &[Vec<Value>]) {
    for key in keys {
        let mut seen = BTreeSet::new();
        for row in rows {
            let values = key.iter().map(|&at| &row[at]).collect::<Vec<_>>();
            let values = format!("{values:?}");
            assert!(seen.insert(values.clone()), "{name}: {values} twice");
        }
    }
}

fn rows_of(result: Result<SqlResult>) -> Result<Vec<String>> {
    let SqlResult::Query { rows, .. } = result? else {
        panic!("expected rows")
    };
    let mut rows: Vec<_> = rows.iter().map(|row| format!("{row:?}")).collect();
    rows.sort();
    Ok(rows)
}

/// The rows of `sql` with the plan that the planner makes, which must be those of a plan without any
/// rewrites.
fn checked_rows(session: &mut SqlSession, sql: &str) -> Vec<String> {
    let plain = session.prepare_unoptimized(sql).unwrap();
    let plain = rows_of(session.execute_prepared(&plain, &[])).unwrap();
    let chosen = rows_of(session.execute(sql)).unwrap();
    assert_eq!(chosen, plain, "{sql}");
    chosen
}

fn explain(session: &mut SqlSession, sql: &str) -> String {
    let SqlResult::Query { rows, .. } = session.execute(&format!("EXPLAIN {sql}")).unwrap() else {
        panic!("expected rows")
    };
    format!("{rows:?}")
}

/// With keys from groups of each type, several columns, `DISTINCT`, joins, the first rows, windows and a
/// recursion.
const KEYED: [(&str, &str); 11] = [
    (
        "by_k",
        "SELECT k, COUNT(*) AS n, SUM(n) AS s FROM t GROUP BY k",
    ),
    (
        "by_f",
        "SELECT f, COUNT(*) AS n, MAX(k) AS k FROM t GROUP BY f",
    ),
    (
        "by_s",
        "SELECT MIN(f) AS f, s, COUNT(DISTINCT k) AS n FROM t GROUP BY s",
    ),
    ("by_f_k", "SELECT f, k, COUNT(*) AS n FROM t GROUP BY f, k"),
    ("one_row", "SELECT COUNT(*) AS n, SUM(n) AS s FROM t"),
    ("pairs", "SELECT DISTINCT f, k FROM t"),
    ("united", "SELECT f FROM t UNION SELECT f FROM o"),
    (
        "joined",
        "SELECT a.k, a.n, b.n AS m FROM (SELECT k, COUNT(*) AS n FROM t GROUP BY k) AS a
         LEFT JOIN (SELECT k, COUNT(*) AS n FROM o GROUP BY k) AS b ON b.k = a.k",
    ),
    (
        "first",
        "SELECT k, COUNT(*) AS n FROM t GROUP BY k ORDER BY n DESC, k LIMIT 4",
    ),
    (
        "ranked",
        "SELECT k, n, ROW_NUMBER() OVER (ORDER BY n, k) AS place
         FROM (SELECT k, COUNT(*) AS n FROM t GROUP BY k) AS g",
    ),
    (
        "reached",
        "WITH RECURSIVE r(x) AS (SELECT k FROM t WHERE n = 0 UNION SELECT (x * 2) % 11 FROM r)
         SELECT x FROM r",
    ),
];

#[test]
fn only_definitions_that_group_have_unique_keys() {
    let fx = Fixture::new("definitions");
    fx.sql("CREATE MATERIALIZED VIEW below AS SELECT k, COUNT(*) AS n FROM t GROUP BY k");
    let none: &[&[usize]] = &[];
    let grouped = "(SELECT k, COUNT(*) AS n FROM t GROUP BY k) AS g";
    for (number, (sql, keys)) in [
        (
            "SELECT k, COUNT(*) AS n FROM t GROUP BY k".into(),
            &[&[0][..]][..],
        ),
        ("SELECT COUNT(*) AS n, k FROM t GROUP BY k".into(), &[&[1]]),
        (
            "SELECT s, SUM(n) AS n, k FROM t GROUP BY k, s".into(),
            &[&[2, 0]],
        ),
        ("SELECT DISTINCT k, s FROM t".into(), &[&[0, 1]]),
        ("SELECT k FROM t UNION SELECT k FROM o".into(), &[&[0]]),
        (
            format!("SELECT g.n, g.k, o.s FROM {grouped} JOIN o ON o.id = g.k"),
            none,
        ),
        (
            format!("SELECT k, n + 1 AS n FROM {grouped} WHERE n > 1"),
            &[&[0]],
        ),
        // Without a column of the key, or with another value.
        ("SELECT k, SUM(n) AS n FROM t GROUP BY k, s".into(), none),
        (format!("SELECT k + 1 AS k, n FROM {grouped}"), none),
        (format!("SELECT k % 2 AS k FROM {grouped}"), none),
        // The plan still has the whole key, to sort by it.
        (
            "SELECT k, SUM(n) AS n FROM t GROUP BY k, s ORDER BY s, k LIMIT 9".into(),
            none,
        ),
        // Each row of a group can come several times.
        (
            format!("SELECT g.k, t.s FROM {grouped} JOIN t ON t.k = g.k"),
            none,
        ),
        (
            format!("SELECT g.k, t.s FROM {grouped} LEFT JOIN t ON t.k = g.k"),
            none,
        ),
        (
            format!("SELECT k, n FROM {grouped} UNION ALL SELECT k, n FROM {grouped}"),
            none,
        ),
        // The index of the primary key is not part of the definition, and neither is the view below.
        ("SELECT id, k FROM t".into(), none),
        ("SELECT k, n FROM below".into(), none),
    ]
    .into_iter()
    .enumerate()
    {
        fx.sql(&format!("CREATE MATERIALIZED VIEW v{number} AS {sql}"));
        let view = fx.db.get_view(&format!("v{number}")).unwrap();
        assert_eq!(view.keys().unique, keys, "{sql}");
    }

    let table = fx.db.table_id("t").unwrap();
    let origins = |name: &str| fx.db.get_view(name).unwrap().keys().origins.clone();
    assert_eq!(origins("v2"), [Some((table, 3)), None, Some((table, 1))]);
    assert_eq!(origins("v8"), [None, None]);
    // From two tables.
    assert_eq!(origins("v4"), [None]);
    fx.close();
}

/// A query matches `0.0`, `-0.0`, `NaN` and `NULL` just like the groups of a view.
#[test]
fn a_view_groups_values_like_a_query() {
    let fx = Fixture::new("values");
    for (name, sql) in KEYED {
        fx.sql(&format!("CREATE MATERIALIZED VIEW {name} AS {sql}"));
    }
    fx.fill(1..400);
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    for (name, sql) in KEYED {
        fx.check(name);
        let view = checked_rows(&mut session, &format!("SELECT * FROM {name}"));
        assert_eq!(view, rows_of(session.execute(sql)).unwrap(), "{name}");
    }
    let mut removed = 0;
    for (view, on) in [
        ("by_k", "v.k = o.k"),
        ("by_k", "v.k IS NOT DISTINCT FROM o.k"),
        ("by_f", "v.f = o.f"),
        ("by_f", "v.f IS NOT DISTINCT FROM o.f"),
        ("by_f", "v.f = o.k"),
        ("by_s", "v.s = o.s"),
        ("by_f_k", "v.f = o.f AND v.k = o.k"),
        ("by_f_k", "v.f = o.f"),
        ("by_f_k", "v.f = o.f AND v.k = 3"),
        ("pairs", "v.k = o.k AND v.f = o.f"),
        ("united", "v.f = o.f"),
        ("joined", "v.k = o.k"),
        ("joined", "v.n = o.k"),
        ("first", "v.k = o.k"),
        ("ranked", "v.k = o.k"),
        ("reached", "v.x = o.k"),
    ] {
        let join = format!("SELECT o.id FROM o LEFT JOIN {view} AS v ON {on}");
        let rows = checked_rows(&mut session, &join);
        if !explain(&mut session, &join).contains(view) {
            removed += 1;
            assert_eq!(rows.len(), 399, "{join}");
        }
        for sql in [
            format!("SELECT o.id, v.* FROM o JOIN {view} AS v ON {on}"),
            format!("SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM {view} AS v WHERE {on})"),
            format!("SELECT DISTINCT v.* FROM {view} AS v"),
            format!(
                "SELECT COUNT(*) FROM (SELECT DISTINCT o.id, v.* FROM o JOIN {view} AS v ON {on}) AS d"
            ),
        ] {
            checked_rows(&mut session, &sql);
        }
    }
    // All but `by_f` with an integer, `by_f_k` with only one column, and `joined` with `n`.
    assert_eq!(removed, 13);
    drop(session);
    fx.close();
}

/// In each way to keep a view up to date, after every step, and while a reader sees it between two of them.
#[test]
fn every_state_of_a_view_has_its_keys() {
    const KINDS: [(&str, &str); 4] = [
        ("sync", "REFRESH SYNC"),
        ("async", "REFRESH ASYNC"),
        ("memory", "IN MEMORY"),
        ("memory_async", "IN MEMORY REFRESH ASYNC"),
    ];
    let mut fx = Fixture::new("states");
    let names = || {
        KINDS
            .iter()
            .flat_map(|(kind, _)| (KEYED.iter()).map(move |(name, _)| format!("{name}_{kind}")))
    };
    for (kind, options) in KINDS {
        for (name, sql) in KEYED {
            fx.sql(&format!(
                "CREATE MATERIALIZED VIEW {name}_{kind} {options} AS {sql}"
            ));
        }
    }
    let stop = AtomicBool::new(false);
    let states = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut states = 0;
            while !stop.load(AtomicOrdering::Relaxed) {
                for name in names() {
                    fx.check(&name);
                    states += 1;
                }
            }
            states
        });
        for step in 0..30 {
            let from = 1 + step * 60;
            fx.fill(from..from + 60);
            // Rows change their groups, and groups end and come back.
            fx.sql(&format!(
                "UPDATE t SET k = (k + 1) % 11, f = CASE WHEN f = 0.5 THEN NULL ELSE f END
                 WHERE id % 13 = {0};
                 DELETE FROM t WHERE k = {0} % 11 OR id % 5 = {0} % 5;
                 DELETE FROM o WHERE id % 4 = {0} % 4",
                step % 13
            ));
            if step == 20 {
                fx.sql("DELETE FROM t");
            }
            names().for_each(|name| fx.check(&name));
        }
        stop.store(true, AtomicOrdering::Relaxed);
        reader.join().unwrap()
    });
    assert!(states > 100, "{states}");

    let keys = |fx: &Fixture, name: &str| Arc::clone(fx.db.get_view(name).unwrap().keys());
    let before: Vec<_> = KEYED
        .map(|(name, _)| keys(&fx, &format!("{name}_sync")))
        .into();
    for reopened in [false, true] {
        if reopened {
            fx = fx.reopen();
            // In-memory views are gone.
            fx.fill(5000..5100);
        } else {
            fx.sql("CHECKPOINT");
        }
        let mut session = SqlSession::new(Arc::clone(&fx.db));
        for ((name, _), before) in KEYED.iter().zip(&before) {
            assert!(!before.unique.is_empty(), "{name}");
            for kind in ["sync", "async"] {
                let name = format!("{name}_{kind}");
                assert_eq!(keys(&fx, &name), *before, "{name}");
                fx.check(&name);
            }
            let name = format!("{name}_sync");
            checked_rows(&mut session, &format!("SELECT DISTINCT * FROM {name}"));
        }
        let unused = "SELECT o.id FROM o LEFT JOIN by_k_sync AS v ON v.k = o.k";
        assert!(!explain(&mut session, unused).contains("by_k_sync"));
        checked_rows(&mut session, unused);
    }
    fx.close();
}

/// A transaction sees the rows that a table had when it began, but those that a view has now.
#[test]
fn a_transaction_gets_the_same_rows_with_and_without_keys() {
    let fx = Fixture::new("transaction");
    fx.fill(1..200);
    fx.sql("CREATE MATERIALIZED VIEW by_k AS SELECT k, COUNT(*) AS n FROM t GROUP BY k");
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    let queries = [
        "SELECT o.id FROM o LEFT JOIN by_k AS v ON v.k = o.k",
        "SELECT DISTINCT k, n FROM by_k",
        "SELECT o.id, v.n FROM o JOIN by_k AS v ON v.k = o.k WHERE o.s = 's1'",
    ];
    session.execute("BEGIN").unwrap();
    let before = queries.map(|sql| checked_rows(&mut session, sql));
    for step in 0..3 {
        fx.sql(&format!(
            "UPDATE t SET k = k + 20 WHERE id % 3 = {step}; DELETE FROM o WHERE id % 9 = {step}"
        ));
        let now = queries.map(|sql| checked_rows(&mut session, sql));
        // Each row of `o` once, whatever the view has.
        assert_eq!(now[0], before[0]);
        assert_ne!(now[1], before[1]);
        fx.check("by_k");
    }
    // Its own changes, which the view does not have yet.
    session
        .execute("INSERT INTO t VALUES (9000, 3, 1.0, 'x', 1), (9001, 3, 1.0, 'x', 1)")
        .unwrap();
    session
        .execute("INSERT INTO o VALUES (9000, 3, 1.0, 'x')")
        .unwrap();
    let own = checked_rows(&mut session, queries[0]);
    assert!(own.iter().any(|row| row.contains("9000")), "{own:?}");
    session.execute("ROLLBACK").unwrap();
    drop(session);
    fx.close();
}

/// A plan without the join depends on the key of a view that it does not even name.
#[test]
fn a_statement_notices_that_its_view_has_lost_the_key() {
    let fx = Fixture::new("replaced");
    fx.fill(1..200);
    let keyed = "CREATE MATERIALIZED VIEW v AS SELECT k, COUNT(*) AS n FROM t GROUP BY k";
    let repeated = "CREATE MATERIALIZED VIEW v AS SELECT k, id AS n FROM t";
    fx.sql(keyed);
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    let unused = "SELECT o.id FROM o LEFT JOIN v ON v.k = o.k";
    let distinct = "SELECT DISTINCT v.k FROM v";

    let prepared = [unused, distinct].map(|sql| session.prepare(sql).unwrap());
    let few = prepared
        .each_ref()
        .map(|stmt| rows_of(session.execute_prepared(stmt, &[])).unwrap());
    // These plans are kept for their text.
    assert_eq!(
        [unused, distinct].map(|sql| checked_rows(&mut session, sql)),
        few
    );
    assert!(!explain(&mut session, unused).contains("ViewScan"));
    assert!(!explain(&mut session, distinct).contains("Distinct"));
    // Without the column of the key, rows can be equal.
    let counts = "SELECT DISTINCT n FROM v";
    assert!(explain(&mut session, counts).contains("Distinct"));
    checked_rows(&mut session, counts);
    fx.db.switch_off_for_tests(Some(PlanRule::ViewKeys));
    assert!(explain(&mut session, unused).contains('v'));
    fx.db.switch_off_for_tests(None);

    let registration = fx.db.get_view("v").unwrap().registration_id();
    assert_eq!(fx.db.view_keys("v", registration).unwrap().unique, [[0]]);
    fx.sql(&format!("DROP MATERIALIZED VIEW v; {keyed}"));
    // A statement that is just being planned was bound to the first one.
    assert_eq!(fx.db.view_keys("v", registration), None);

    fx.sql(&format!("DROP MATERIALIZED VIEW v; {repeated}"));
    for (stmt, sql) in prepared.iter().zip([unused, distinct]) {
        let now = checked_rows(&mut session, sql);
        match rows_of(session.execute_prepared(stmt, &[])) {
            Ok(rows) => assert_eq!(rows, now, "{sql}"),
            Err(Error::StatementInvalidated(_)) => {}
            Err(error) => panic!("{sql}: {error}"),
        }
    }
    assert!(checked_rows(&mut session, unused).len() > few[0].len());
    assert_eq!(checked_rows(&mut session, distinct), few[1]);
    drop((prepared, session));
    fx.close();
}
