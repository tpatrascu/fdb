//! Prepared statements while indexes and other objects come and go, and while tables change.

use std::path::PathBuf;
use std::sync::Arc;

use fdb::{Database, DbConfig, Error, PreparedStatement, SqlResult, SqlSession, Value};

struct TestDb {
    dir: PathBuf,
    db: Arc<Database>,
}

impl TestDb {
    fn new(name: &str) -> Self {
        let name = format!("fdb_prepared_{name}_{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        Self { dir, db }
    }

    fn session(&self) -> SqlSession {
        SqlSession::new(Arc::clone(&self.db))
    }

    fn close(self) {
        drop(self.db);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The rows, or the number of changed rows, without an order.
fn run(s: &mut SqlSession, stmt: &PreparedStatement, params: &[i64]) -> Vec<Vec<i64>> {
    let params: Vec<_> = params.iter().map(|&n| Value::Int64(n)).collect();
    let mut rows = match s.execute_prepared(stmt, &params).unwrap() {
        SqlResult::Query { rows, .. } => rows,
        SqlResult::Mutation { rows_affected } => vec![vec![Value::Int64(rows_affected as i64)]],
        other => panic!("{other:?}"),
    }
    .into_iter()
    .map(|row| {
        let numbers = row.into_iter().map(|value| match value {
            Value::Int64(n) => n,
            other => panic!("{other:?}"),
        });
        numbers.collect()
    })
    .collect::<Vec<Vec<_>>>();
    rows.sort();
    rows
}

#[test]
fn distinct_is_correct_after_its_unique_index_is_dropped() {
    for temp in ["", "TEMP "] {
        for (n, before) in ["", "TRUNCATE d; INSERT INTO d VALUES (1, 7), (2, 7);"]
            .into_iter()
            .enumerate()
        {
            let db = TestDb::new(&format!("distinct_{n}{}", temp.len()));
            let mut s = db.session();
            s.execute_batch(&format!(
                "CREATE {temp}TABLE d (k BIGINT NOT NULL, v BIGINT);
                 CREATE UNIQUE INDEX d_k ON d (k);
                 INSERT INTO d VALUES (1, 7), (2, 7);"
            ))
            .unwrap();
            let distinct = s.prepare("SELECT DISTINCT k FROM d WHERE v = $1").unwrap();
            let clone = distinct.clone();
            // The plan relies on the index, and does not read it.
            let plan = distinct.plan().explain();
            assert!(
                !plan.contains("Distinct") && !plan.contains("d_k"),
                "{plan}"
            );
            assert_eq!(run(&mut s, &distinct, &[7]), [[1], [2]]);
            let change = format!("{before} DROP INDEX d_k; INSERT INTO d VALUES (1, 7);");
            if temp.is_empty() {
                db.session().execute_batch(&change).unwrap();
            } else {
                s.execute_batch(&change).unwrap();
            }
            let stream = s.execute_prepared_stream(&distinct, &[Value::Int64(7)]);
            let rows: usize = stream.unwrap().map(|batch| batch.unwrap().num_rows()).sum();
            assert_eq!(rows, 2);
            assert_eq!(run(&mut s, &distinct, &[7]), [[1], [2]]);
            assert!(Arc::ptr_eq(&distinct.plan(), &clone.plan()));
            drop(s);
            db.close();
        }
    }
}

#[test]
fn a_statement_uses_a_new_index_and_goes_on_without_a_dropped_one() {
    for temp in ["", "TEMP "] {
        let db = TestDb::new(&format!("new_index{}", temp.len()));
        let mut s = db.session();
        s.execute_batch(&format!(
            "CREATE {temp}TABLE t (id BIGINT, other BIGINT, votes BIGINT);
             CREATE {temp}TABLE u (id BIGINT);
             INSERT INTO t SELECT g, g % 500, 0 FROM generate_series(1, 5000) AS g;
             INSERT INTO u VALUES (3), (4);"
        ))
        .unwrap();
        let statements = [
            (
                "SELECT id FROM t WHERE other = $1 AND id < 600",
                vec![vec![3], vec![503]],
            ),
            (
                "UPDATE t SET votes = votes + 1 WHERE other = $1",
                vec![vec![10]],
            ),
            (
                "DELETE FROM t WHERE other = $1 AND votes < 0",
                vec![vec![0]],
            ),
            (
                "SELECT COUNT(*) FROM u JOIN t ON t.other = u.id WHERE u.id = $1",
                vec![vec![10]],
            ),
        ];
        let prepared = statements.map(|(sql, rows)| (s.prepare(sql).unwrap(), rows));
        let check = |s: &mut SqlSession, with_index: bool| {
            for (statement, rows) in &prepared {
                assert_eq!(&run(s, statement, &[3]), rows);
                let plan = statement.plan().explain();
                assert_eq!(plan.contains("t_other"), with_index, "{plan}");
            }
        };
        check(&mut s, false);
        s.execute("CREATE INDEX t_other ON t (other)").unwrap();
        check(&mut s, true);
        s.execute("DROP INDEX t_other").unwrap();
        check(&mut s, false);
        s.execute("CREATE UNIQUE INDEX t_other ON t (other, id)")
            .unwrap();
        check(&mut s, true);
        if !temp.is_empty() {
            // A rollback brings an index back, or takes it away.
            s.execute("BEGIN").unwrap();
            s.execute("DROP INDEX t_other").unwrap();
            check(&mut s, false);
            s.execute("ROLLBACK").unwrap();
            check(&mut s, true);
        }
        drop(s);
        db.close();
    }
}

#[test]
fn a_transaction_goes_on_without_an_index_that_others_dropped() {
    let db = TestDb::new("open_transaction");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE d (k BIGINT NOT NULL, v BIGINT); CREATE UNIQUE INDEX d_k ON d (k);
         INSERT INTO d VALUES (1, 7), (2, 7);",
    )
    .unwrap();
    let distinct = s.prepare("SELECT DISTINCT k FROM d WHERE v = $1").unwrap();
    let by_key = s.prepare("SELECT v FROM d WHERE k = $1").unwrap();
    s.execute("BEGIN").unwrap();
    assert_eq!(run(&mut s, &distinct, &[7]), [[1], [2]]);
    assert_eq!(run(&mut s, &by_key, &[1]), [[7]]);
    db.session()
        .execute_batch("DROP INDEX d_k; INSERT INTO d VALUES (2, 7)")
        .unwrap();
    // Its own duplicate, which the index would have refused.
    s.execute("INSERT INTO d VALUES (1, 7)").unwrap();
    assert_eq!(run(&mut s, &distinct, &[7]), [[1], [2]]);
    assert_eq!(run(&mut s, &by_key, &[1]), [[7], [7]]);
    assert_eq!(run(&mut s, &by_key, &[2]), [[7]]);
    s.execute("COMMIT").unwrap();
    assert_eq!(run(&mut s, &by_key, &[2]), [[7], [7]]);
    drop(s);
    db.close();
}

/// Every change comes together with one of an index, so that the statement would be planned again.
#[test]
fn errors_for_other_changes_stay() {
    // The user, the statement, and what changes. `#` stands for a new number.
    let cases = [
        (
            None,
            "SELECT * FROM t WHERE v = 10",
            "ALTER TABLE t ADD COLUMN c# BIGINT",
        ),
        (
            None,
            "SELECT id FROM plain WHERE v = 10",
            "DROP VIEW plain; CREATE VIEW plain AS SELECT id, v FROM t",
        ),
        (
            None,
            "SELECT t.id FROM t JOIN sums ON sums.id = t.id WHERE t.v = 10",
            "DROP MATERIALIZED VIEW sums;
             CREATE MATERIALIZED VIEW sums AS SELECT id, COUNT(*) AS n FROM t GROUP BY id",
        ),
        (
            None,
            "UPDATE plain SET v = v WHERE v = 10",
            "CREATE TRIGGER plain_# INSTEAD OF UPDATE ON plain FOR EACH ROW BEGIN
                 UPDATE t SET v = NEW.v WHERE id = OLD.id; END",
        ),
        (
            Some("app"),
            "SELECT id FROM t WHERE v = 10",
            "REVOKE SELECT ON t FROM app; GRANT SELECT ON t TO app",
        ),
    ];
    let db = TestDb::new("other_changes");
    let mut host = db.session();
    host.execute_batch(
        "CREATE TABLE t (id BIGINT, v BIGINT);
         INSERT INTO t VALUES (1, 10), (2, 20);
         CREATE VIEW plain AS SELECT id, v FROM t;
         CREATE MATERIALIZED VIEW sums AS SELECT id, COUNT(*) AS n FROM t GROUP BY id;
         CREATE USER app;
         GRANT SELECT ON t TO app;",
    )
    .unwrap();
    for (n, (user, sql, change)) in cases.into_iter().enumerate() {
        for (m, index) in ["CREATE INDEX t_v ON t (v)", "DROP INDEX t_v"]
            .into_iter()
            .enumerate()
        {
            if m == 1 && change.contains("TRIGGER") {
                host.execute(index).unwrap();
                continue;
            }
            let mut s = db.session();
            s.set_user(user).unwrap();
            let stmt = s.prepare(sql).unwrap();
            s.execute_prepared(&stmt, &[]).unwrap();
            host.execute(index).unwrap();
            host.execute_batch(&change.replace('#', &format!("{n}{m}")))
                .unwrap();
            let table = db.db.table_id("t").unwrap();
            db.db.refresh_statistics(table).unwrap();
            let error = s.execute_prepared(&stmt, &[]).unwrap_err();
            let expected = match user {
                Some(_) => matches!(error, Error::RightsChanged(_)),
                None => matches!(error, Error::StatementInvalidated(_)),
            };
            assert!(expected, "{sql}, {change}: {error:?}");
        }
    }
    drop(host);
    db.close();
}

#[test]
fn clones_and_sessions_share_the_new_plan() {
    let db = TestDb::new("shared");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT, v BIGINT);
         INSERT INTO t SELECT g, g FROM generate_series(1, 1000) AS g;",
    )
    .unwrap();
    let stmt = s.prepare("SELECT id FROM t WHERE v = $1").unwrap();
    let clone = stmt.clone();
    s.execute("CREATE INDEX t_v ON t (v)").unwrap();
    assert_eq!(run(&mut db.session(), &clone, &[5]), [[5]]);
    let plan = stmt.plan();
    assert!(plan.explain().contains("t_v"));
    assert_eq!(run(&mut s, &stmt, &[6]), [[6]]);
    assert!(Arc::ptr_eq(&plan, &stmt.plan()));
    // An index of another table changes nothing.
    s.execute_batch("CREATE TABLE u (id BIGINT); CREATE INDEX u_id ON u (id)")
        .unwrap();
    assert_eq!(run(&mut s, &stmt, &[7]), [[7]]);
    assert!(Arc::ptr_eq(&plan, &stmt.plan()));
    drop(s);
    db.close();
}

/// `tasks` with the given rows added. Nine of ten have the state 1, and a list has 20.
fn add_tasks(s: &mut SqlSession, from: i64, to: i64) {
    s.execute(&format!(
        "INSERT INTO tasks SELECT g % 10, g, CASE WHEN g % 10 = 3 THEN 2 ELSE 1 END, g / 20, g % 1000
         FROM generate_series({from}, {to}) AS g"
    ))
    .unwrap();
}

/// FI-52: the plan is always that of a statement prepared at that moment. Without a new plan, these
/// would go on reading most of the table.
#[test]
fn statements_follow_a_table_that_grows() {
    for temp in ["", "TEMP "] {
        let db = TestDb::new(&format!("grows{}", temp.len()));
        let mut s = db.session();
        s.execute_batch(&format!(
            "CREATE {temp}TABLE tasks (space BIGINT, id BIGINT, state BIGINT, list BIGINT, votes BIGINT,
                                       PRIMARY KEY (space, id));
             CREATE INDEX tasks_state ON tasks (state);
             CREATE INDEX tasks_list ON tasks (list);"
        ))
        .unwrap();
        let cases = [
            ("SELECT id FROM tasks WHERE state = $1 AND list = $2", 1, 3),
            (
                "SELECT id FROM tasks WHERE state = $1 AND votes > $2",
                2,
                990,
            ),
            (
                "SELECT SUM(votes) FROM tasks WHERE state = $1 AND votes >= $2",
                2,
                0,
            ),
            (
                "UPDATE tasks SET votes = votes WHERE state = $1 AND list = $2",
                1,
                3,
            ),
            (
                "DELETE FROM tasks WHERE state = $1 AND list = $2 AND votes < 0",
                1,
                3,
            ),
        ];
        let early = cases.map(|(sql, a, b)| (sql, s.prepare(sql).unwrap(), [a, b]));
        let mut rows = 0;
        // Nobody refreshes a temporary table, and up to 128 rows count as few.
        let sizes = [100, 400, 1600, 6400, 25_600, 100_000];
        for &size in &sizes[usize::from(!temp.is_empty())..] {
            add_tasks(&mut s, rows + 1, size);
            rows = size;
            if temp.is_empty() {
                let table = db.db.table_id("tasks").unwrap();
                db.db.refresh_statistics(table).unwrap();
            }
            for (sql, early, params) in &early {
                let expected = {
                    let new = s.prepare(sql).unwrap();
                    let rows = run(&mut s, &new, params);
                    (new.plan().explain(), rows, s.last_exec_stats().rows_scanned)
                };
                let found = run(&mut s, early, params);
                let scanned = s.last_exec_stats().rows_scanned;
                let found = (early.plan().explain(), found, scanned);
                assert_eq!(found, expected, "{size} rows: {sql}");
            }
        }
        let plan = early[0].1.plan().explain();
        assert!(plan.contains("tasks_list"), "{plan}");
        let renewed = db.db.stats().statistics;
        assert_eq!(renewed.plans_renewed_for_indexes, 0);
        assert!(
            (5..=60).contains(&renewed.plans_renewed_for_data),
            "{renewed:?}"
        );
        drop(s);
        db.close();
    }
}

/// An index is useless while all rows have the same value.
#[test]
fn a_statement_follows_an_update_of_all_rows() {
    let db = TestDb::new("other_values");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT, w BIGINT);
         INSERT INTO t SELECT g, 5, g FROM generate_series(1, 20000) AS g;
         CREATE INDEX t_v ON t (v);",
    )
    .unwrap();
    let by_v = s.prepare("SELECT w FROM t WHERE v = $1").unwrap();
    let plan = by_v.plan().explain();
    assert!(!plan.contains("IndexScan"), "{plan}");
    s.execute("UPDATE t SET v = id").unwrap();
    s.execute("VACUUM t").unwrap();
    db.db
        .refresh_statistics(db.db.table_id("t").unwrap())
        .unwrap();
    assert_eq!(run(&mut s, &by_v, &[77]), [[77]]);
    let plan = by_v.plan().explain();
    assert!(plan.contains("IndexScan"), "{plan}");
    assert!(s.last_exec_stats().rows_scanned <= 2);
    drop(s);
    db.close();
}

#[test]
fn a_growing_table_gives_one_plan_for_each_doubling_at_most() {
    let db = TestDb::new("doublings");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT);
         CREATE TABLE u (v BIGINT); INSERT INTO u VALUES (1), (2);",
    )
    .unwrap();
    let insert = s.prepare("INSERT INTO t VALUES ($1, $2)").unwrap();
    let read = s.prepare("SELECT v FROM t WHERE id = $1").unwrap();
    // These keep their plan for now.
    let others = [
        "SELECT t.id FROM t JOIN u ON u.v = t.v WHERE t.id = $1",
        "WITH RECURSIVE r(n) AS (SELECT CAST($1 AS BIGINT) UNION SELECT t.v FROM t JOIN r ON t.id = r.n) SELECT n FROM r",
    ]
    .map(|sql| s.prepare(sql).unwrap());
    let first = [&insert, &others[0], &others[1]].map(|statement| statement.plan());
    let mut plans = 0;
    let mut last = read.plan();
    s.execute("BEGIN").unwrap();
    for id in 0..5000 {
        run(&mut s, &insert, &[id, id % 7]);
        assert_eq!(run(&mut s, &read, &[id]), [[id % 7]]);
        if !Arc::ptr_eq(&last, &read.plan()) {
            last = read.plan();
            plans += 1;
        }
        if id % 100 == 0 {
            run(&mut s, &others[0], &[id]);
            run(&mut s, &others[1], &[id]);
        }
    }
    s.execute("COMMIT").unwrap();
    // The thread can be late, but does not give two editions for one doubling.
    assert!((1..=8).contains(&plans), "{plans}");
    for (statement, first) in [&insert, &others[0], &others[1]].iter().zip(&first) {
        assert!(Arc::ptr_eq(&statement.plan(), first));
    }
    assert_eq!(db.db.stats().statistics.plans_renewed_for_data, plans);
    drop(s);
    db.close();
}
