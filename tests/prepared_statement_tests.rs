//! Prepared statements while indexes and other objects come and go.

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
