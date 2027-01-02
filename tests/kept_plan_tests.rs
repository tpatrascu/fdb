//! The plans that a session keeps for SQL text (PL-22).

use std::path::PathBuf;
use std::sync::Arc;

use fdb::{Database, DbConfig, Error, SqlResult, SqlSession, StatementKind, Value};

struct TestDb {
    dir: PathBuf,
    db: Arc<Database>,
}

impl TestDb {
    fn new(name: &str) -> Self {
        let name = format!("fdb_kept_plans_{name}_{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig {
            sync_on_commit: false,
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, config).unwrap());
        Self { dir, db }
    }

    fn session(&self) -> SqlSession {
        SqlSession::new(Arc::clone(&self.db))
    }

    fn close(self) {
        drop(self.db);
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

fn numbers(params: &[i64]) -> Vec<Value> {
    params.iter().map(|&n| Value::Int64(n)).collect()
}

/// The rows in some fixed order, the number of changed rows, or the error.
fn outcome(s: &mut SqlSession, sql: &str, params: &[i64]) -> String {
    match s.execute_params(sql, &numbers(params)) {
        Ok(SqlResult::Query { columns, rows }) => {
            let names: Vec<_> = columns.iter().map(|c| (&c.name, c.data_type)).collect();
            let mut rows: Vec<_> = rows.iter().map(|row| format!("{row:?}")).collect();
            rows.sort();
            format!("{names:?} {rows:?}")
        }
        Ok(other) => format!("{other:?}"),
        // Two transactions have two numbers.
        Err(Error::TxnNeedsAbort(_)) => "must abort".into(),
        Err(error) => format!("{error}"),
    }
}

/// Whether the session used a kept plan for this statement.
fn reuses(s: &mut SqlSession, sql: &str, params: &[i64]) -> bool {
    let before = s.reused_plans();
    s.execute_params(sql, &numbers(params)).unwrap();
    s.reused_plans() > before
}

#[test]
fn the_second_execution_of_a_text_reuses_its_plan() {
    let db = TestDb::new("second");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT); CREATE TABLE log (v BIGINT);
         CREATE VIEW doubled AS SELECT id, v * 2 AS v FROM t;
         INSERT INTO t SELECT g, g FROM generate_series(1, 500) AS g",
    )
    .unwrap();
    for (sql, params) in [
        ("SELECT v FROM t WHERE id = $1", &[5][..]),
        ("SELECT * FROM t WHERE v = 7", &[]),
        (
            "SELECT a.id FROM t a JOIN t b ON a.id = b.v WHERE b.id < 10",
            &[],
        ),
        ("SELECT v FROM doubled WHERE id = $1", &[3]),
        ("INSERT INTO log VALUES (1)", &[]),
        ("INSERT INTO log SELECT v FROM t WHERE id < 5", &[]),
        ("UPDATE t SET v = v + 1 WHERE id = $1", &[4]),
        ("UPDATE t SET v = v + 1 WHERE v < 3", &[]),
        ("DELETE FROM t WHERE id = $1", &[400]),
        ("DELETE FROM t WHERE v = 450", &[]),
    ] {
        assert!(!reuses(&mut s, sql, params), "{sql}");
        assert!(reuses(&mut s, sql, params), "{sql}");
        // Another session has its own.
        assert!(!reuses(&mut db.session(), sql, params), "{sql}");
    }
    // Streams share them, and other text is another statement.
    let used = s.reused_plans();
    let read = |s: &SqlSession, sql: &str| {
        let mut stream = s.execute_stream_params(sql, &numbers(&[9])).unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.next_batch() {
            rows += batch.unwrap().num_rows();
        }
        rows
    };
    assert_eq!(read(&s, "SELECT v FROM t WHERE id = $1"), 1);
    assert_eq!(s.reused_plans(), used + 1);
    assert_eq!(read(&s, "SELECT v FROM t WHERE id  = $1"), 1);
    assert_eq!(s.reused_plans(), used + 1);
    // These show or change something else than rows.
    for sql in [
        "EXPLAIN SELECT v FROM t",
        "SHOW TABLES",
        "BEGIN",
        "COMMIT",
        "CHECKPOINT",
    ] {
        assert!(!reuses(&mut s, sql, &[]), "{sql}");
    }
    for sql in [
        "EXPLAIN SELECT v FROM t",
        "SHOW TABLES",
        "BEGIN",
        "COMMIT",
        "CHECKPOINT",
    ] {
        assert!(!reuses(&mut s, sql, &[]), "{sql}");
    }
    drop(s);
    db.close();
}

#[test]
fn the_last_64_are_kept() {
    let db = TestDb::new("last");
    let mut s = db.session();
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    let sql = |n: usize| format!("SELECT v FROM t WHERE v = {n}");
    for n in 0..64 {
        assert!(!reuses(&mut s, &sql(n), &[]));
    }
    for n in 0..64 {
        assert!(reuses(&mut s, &sql(n), &[]), "{n}");
    }
    // The first one was used again, so the second is the oldest.
    assert!(reuses(&mut s, &sql(0), &[]));
    assert!(!reuses(&mut s, &sql(64), &[]));
    assert!(reuses(&mut s, &sql(0), &[]));
    assert!(reuses(&mut s, &sql(2), &[]));
    assert!(!reuses(&mut s, &sql(1), &[]));
    // Long texts are not kept.
    let long = format!("SELECT v FROM t WHERE v = 1 {}", " ".repeat(9000));
    assert!(!reuses(&mut s, &long, &[]));
    assert!(!reuses(&mut s, &long, &[]));
    drop(s);
    db.close();
}

/// `execute_params` plans for its values. Others that need another plan have to get it.
#[test]
fn a_plan_is_only_reused_for_values_that_it_is_good_for() {
    let db = TestDb::new("values");
    let mut s = db.session();
    // Customer 1 has 20,000 orders and all others 5.
    s.execute_batch(
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR);
         CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT, day BIGINT);
         CREATE INDEX orders_customer ON orders (customer);
         INSERT INTO customers SELECT g, 'c' || g FROM generate_series(1, 5000) AS g;
         INSERT INTO orders SELECT g, CASE WHEN g <= 20000 THEN 1 ELSE g / 5 - 3998 END, g
             FROM generate_series(1, 40000) AS g",
    )
    .unwrap();
    let of_customer = "SELECT day FROM orders WHERE customer = $1";
    let plan = |s: &SqlSession, params: &[i64]| {
        let statement = s.prepare_for_values(of_customer, &numbers(params)).unwrap();
        statement.plan().explain()
    };
    assert_ne!(plan(&s, &[1]), plan(&s, &[7]));
    assert!(!reuses(&mut s, of_customer, &[7]));
    assert!(reuses(&mut s, of_customer, &[8]));
    assert!(s.last_exec_stats().rows_scanned < 100);
    assert!(!reuses(&mut s, of_customer, &[1]));
    let scanned = s.last_exec_stats().rows_scanned;
    s.execute_prepared(
        &s.prepare_for_values(of_customer, &numbers(&[1])).unwrap(),
        &numbers(&[1]),
    )
    .unwrap();
    assert_eq!(s.last_exec_stats().rows_scanned, scanned);
    assert!(reuses(&mut s, of_customer, &[1]));
    // That one replaced the first plan.
    assert!(!reuses(&mut s, of_customer, &[7]));

    // The number of rows after `LIMIT` decides about the plan, so only the same one has it too.
    let newest = "SELECT id FROM orders WHERE day > 10 ORDER BY customer LIMIT $1";
    assert!(!reuses(&mut s, newest, &[5]));
    assert!(reuses(&mut s, newest, &[5]));
    assert!(!reuses(&mut s, newest, &[30_000]));
    // No estimate depends on a complete key.
    let by_key = "SELECT day FROM orders WHERE id = $1";
    assert!(!reuses(&mut s, by_key, &[5]));
    assert!((6..50).all(|id| reuses(&mut s, by_key, &[id])));
    // Values of another type and `NULL` are planned for on their own, with the same errors.
    for value in [Value::Null, Value::VarChar("x".into()), Value::Float64(5.0)] {
        let mut fresh = db.session();
        let params = [value];
        let [kept, fresh] =
            [&mut s, &mut fresh].map(|s| format!("{:?}", s.execute_params(by_key, &params)));
        assert_eq!(kept, fresh);
    }
    assert!(s.execute_params(by_key, &[]).is_err());
    drop(s);
    db.close();
}

/// A transaction does not get rows that are wrong for its snapshot, and others not because of it.
#[test]
fn a_kept_plan_does_not_rely_on_a_unique_index_that_a_snapshot_does_not_have() {
    let db = TestDb::new("snapshot");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, k BIGINT NOT NULL);
         INSERT INTO t VALUES (1, 7), (2, 7), (3, 8)",
    )
    .unwrap();
    let distinct = "SELECT DISTINCT k FROM t";
    let count = |s: &mut SqlSession| match s.execute(distinct).unwrap() {
        SqlResult::Query { rows, .. } => rows.len(),
        other => panic!("{other:?}"),
    };
    let mut old = db.session();
    old.execute("BEGIN").unwrap();
    assert_eq!(count(&mut old), 2);
    s.execute_batch("DELETE FROM t WHERE id = 2; CREATE UNIQUE INDEX t_k ON t (k)")
        .unwrap();
    assert_eq!(count(&mut s), 2);
    assert_eq!(count(&mut old), 2);
    old.execute("COMMIT").unwrap();
    assert_eq!(count(&mut old), 2);
    // Now the plans rely on the index, which goes away again.
    s.execute_batch("DROP INDEX t_k; INSERT INTO t VALUES (4, 7), (5, 8)")
        .unwrap();
    assert_eq!([count(&mut old), count(&mut s)], [2, 2]);
    drop((s, old));
    db.close();
}

/// A session with kept plans always answers like one that plans each statement, whatever happens
/// in between.
#[test]
fn kept_plans_never_change_an_answer() {
    const READS: &[(&str, bool)] = &[
        ("SELECT * FROM t", false),
        ("SELECT * FROM t WHERE id = $1", true),
        ("SELECT DISTINCT k FROM t", false),
        ("SELECT id FROM t WHERE k = $1", true),
        ("SELECT id FROM t WHERE k > $1 AND id < 40", true),
        ("SELECT t.id, u.name FROM t JOIN u ON u.id = t.k", false),
        (
            "SELECT t.id, u.name FROM t LEFT JOIN u ON u.id = t.k WHERE t.id < $1",
            true,
        ),
        ("SELECT * FROM v", false),
        ("SELECT COUNT(*) FROM v WHERE id > $1", true),
        ("SELECT * FROM m", false),
        ("SELECT m.k, u.name FROM m JOIN u ON u.id = m.k", false),
        ("SELECT id, k FROM t ORDER BY k, id LIMIT $1", true),
        ("SELECT * FROM renamed", false),
        ("SELECT MIN(k), MAX(k) FROM t", false),
        (
            "WITH RECURSIVE r(n) AS (SELECT CAST($1 AS BIGINT) UNION SELECT t.k FROM r JOIN t ON t.id = r.n) SELECT n FROM r",
            true,
        ),
    ];
    // These run in both sessions, each in a transaction that is rolled back.
    const WRITES: &[&str] = &[
        "UPDATE t SET k = 0 WHERE id < 10",
        "UPDATE t SET k = 0 WHERE id = 3",
        "DELETE FROM t WHERE k = 3",
        "INSERT INTO t SELECT id + 1000, k FROM t WHERE id < 5",
        "INSERT INTO t (id, k) VALUES (5000, 1)",
        "INSERT INTO t (id, k) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET k = 9",
        "DELETE FROM v WHERE id = 2",
        "UPDATE v SET k = 5 WHERE id = 4",
    ];
    const CHANGES: &[&str] = &[
        "INSERT INTO t (id, k) SELECT (SELECT COALESCE(MAX(id), 0) FROM t) + g, g % 9 FROM generate_series(1, 30) AS g",
        "DELETE FROM t WHERE id % 3 = 1",
        "UPDATE t SET k = k + 1",
        "TRUNCATE t",
        "DELETE FROM t WHERE id > 9",
        "CREATE UNIQUE INDEX t_unique ON t (k)",
        "DROP INDEX t_unique",
        "CREATE INDEX t_k ON t (k)",
        "DROP INDEX t_k",
        "CREATE INDEX t_k ON t (k, id)",
        "ALTER TABLE t ADD COLUMN extra BIGINT DEFAULT 5",
        "ALTER TABLE t RENAME TO renamed",
        "ALTER TABLE renamed RENAME TO t",
        "CREATE TABLE t (id BIGINT PRIMARY KEY, k BIGINT NOT NULL)",
        "CREATE TABLE t (k BIGINT NOT NULL, id BIGINT PRIMARY KEY, other VARCHAR)",
        "DROP TABLE t",
        "DROP TABLE renamed",
        "INSERT INTO u SELECT (SELECT COALESCE(MAX(id), 0) FROM u) + g, 'u' || g FROM generate_series(1, 5) AS g",
        "DROP TABLE u",
        "CREATE TABLE u (id BIGINT PRIMARY KEY, name VARCHAR)",
        "CREATE VIEW v AS SELECT id, k FROM t WHERE id > 3",
        "CREATE VIEW v AS SELECT k, id FROM t WHERE k > 1",
        "DROP VIEW v",
        "CREATE MATERIALIZED VIEW m AS SELECT k, COUNT(*) AS n FROM t GROUP BY k",
        "CREATE MATERIALIZED VIEW m AS SELECT k FROM t WHERE id > 5",
        "DROP MATERIALIZED VIEW m",
        "CREATE TRIGGER keep INSTEAD OF DELETE ON v FOR EACH ROW BEGIN UPDATE t SET k = 77 WHERE id = OLD.id; END",
        "DROP TRIGGER keep ON v",
        "GRANT SELECT ON t TO ada",
        "GRANT SELECT ON t TO ada WHERE k < 4",
        "GRANT SELECT (id) ON t TO ada",
        "GRANT SELECT ON v TO ada",
        "GRANT SELECT ON u TO ada",
        "GRANT INSERT, UPDATE, DELETE ON t TO ada",
        "REVOKE SELECT ON t FROM ada",
        "REVOKE INSERT, UPDATE, DELETE ON t FROM ada",
        "DROP USER ada",
        "CREATE USER ada",
        "VACUUM t",
    ];
    // Only the session itself sees these. With the temporary table that has to exist.
    const OWN: &[(&str, Option<&str>)] = &[
        (
            "CREATE TEMP TABLE t (id BIGINT PRIMARY KEY, k BIGINT NOT NULL)",
            None,
        ),
        ("INSERT INTO t (id, k) VALUES (1, 100), (2, 200)", Some("t")),
        ("CREATE TEMP TABLE u (id BIGINT, name VARCHAR)", None),
        ("CREATE UNIQUE INDEX temp_k ON t (k)", Some("t")),
        ("DROP TABLE t", Some("t")),
        ("DROP TABLE u", Some("u")),
        ("SET multiway_join = 'on'", None),
        ("SET multiway_join = 'off'", None),
        ("RESET multiway_join", None),
    ];
    let db = TestDb::new("random");
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut pick = move |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed >> 20) as usize % n
    };
    let mut host = db.session();
    host.execute_batch(
        "CREATE USER ada; CREATE TABLE t (id BIGINT PRIMARY KEY, k BIGINT NOT NULL);
         CREATE TABLE u (id BIGINT PRIMARY KEY, name VARCHAR);",
    )
    .unwrap();
    let mut worked = vec![0; CHANGES.len() + OWN.len()];
    let mut reused = 0;
    // Each session has a twin with the same state, which plans each statement.
    for round in 0..40 {
        let mut kept = db.session();
        let mut twin = db.session();
        let mut temporary = Vec::new();
        let mut user = None;
        for _ in 0..60 {
            for _ in 0..pick(3) {
                match pick(10) {
                    0..7 => {
                        let at = pick(CHANGES.len());
                        worked[at] += u32::from(host.execute(CHANGES[at]).is_ok());
                    }
                    7 | 8 => {
                        let at = pick(OWN.len());
                        let (sql, needs) = OWN[at];
                        // Otherwise it would change a permanent table, and twice.
                        if user.is_some() || needs.is_some_and(|name| !temporary.contains(&name)) {
                            continue;
                        }
                        let results = [
                            outcome(&mut kept, sql, &[]),
                            planned_now(&mut twin, sql, &[]),
                        ];
                        assert_eq!(results[0], results[1], "{sql}");
                        let has_worked = ["CommandOk", "Mutation"]
                            .iter()
                            .any(|ok| results[0].starts_with(ok));
                        worked[CHANGES.len() + at] += u32::from(has_worked);
                        match sql.split(' ').collect::<Vec<_>>()[..] {
                            ["CREATE", "TEMP", _, name, ..] if has_worked => temporary.push(name),
                            ["DROP", _, name] => temporary.retain(|&other| other != name),
                            _ => {}
                        }
                    }
                    _ => {
                        let new = [None, Some("ada")][pick(2)];
                        let results = [&mut kept, &mut twin].map(|s| s.set_user(new).is_ok());
                        assert_eq!(results[0], results[1]);
                        if results[0] {
                            user = new;
                        }
                    }
                }
            }
            if pick(4) == 0 {
                let sql = WRITES[pick(WRITES.len())];
                let mut found = Vec::new();
                for (is_twin, s) in [(false, &mut kept), (true, &mut twin)] {
                    // Fails if the user is gone.
                    let begun = outcome(s, "BEGIN", &[]);
                    let changed = match is_twin {
                        false => outcome(s, sql, &[]),
                        true => planned_now(s, sql, &[]),
                    };
                    let rows = planned_now(s, "SELECT * FROM t", &[]);
                    let _ = s.execute("ROLLBACK");
                    found.push((begun, changed, rows));
                }
                assert_eq!(found[0], found[1], "round {round}: {sql}");
                continue;
            }
            let (sql, has_param) = READS[pick(READS.len())];
            let params = [pick(30) as i64];
            let params = &params[..usize::from(has_param)];
            let found = outcome(&mut kept, sql, params);
            let expected = planned_now(&mut twin, sql, params);
            assert_eq!(found, expected, "round {round}: {sql} {params:?}");
        }
        reused += kept.reused_plans();
        assert_eq!(twin.reused_plans(), 0);
    }
    assert!(reused > 200, "{reused}");
    let names = CHANGES.iter().chain(OWN.iter().map(|(sql, _)| sql));
    let idle: Vec<_> = names.zip(&worked).filter(|(_, n)| **n == 0).collect();
    assert!(idle.is_empty(), "never worked: {idle:#?}");
    drop(host);
    db.close();
}

/// Like [`outcome`], but never with a kept plan.
fn planned_now(s: &mut SqlSession, sql: &str, params: &[i64]) -> String {
    // Each length of white space is another text.
    let text = format!("{sql}{}", " ".repeat(9000));
    outcome(s, &text, params)
}

#[test]
fn a_kept_plan_does_not_get_around_limits_of_the_session() {
    let db = TestDb::new("limits");
    let mut s = db.session();
    s.execute_batch("CREATE USER ada; CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    let insert = "INSERT INTO t SELECT COUNT(*), 1 FROM t";
    s.execute(insert).unwrap();
    s.set_allowed(&[StatementKind::Query]);
    let error = s.execute(insert).unwrap_err();
    assert!(matches!(error, Error::StatementNotAllowed(..)), "{error:?}");
    s.set_allowed(&StatementKind::ALL);
    s.execute("SELECT v FROM t").unwrap();
    s.set_user(Some("ada")).unwrap();
    assert!(s.execute("SELECT v FROM t").is_err());
    s.set_user(None).unwrap();
    // The host gets its plan back.
    assert!(reuses(&mut s, "SELECT v FROM t", &[]));
    let token = fdb::CancelToken::new();
    token.cancel();
    s.set_cancel_token(Some(token));
    assert!(matches!(
        s.execute("SELECT v FROM t"),
        Err(Error::Cancelled)
    ));
    drop(s);
    db.close();
}

/// ST-16: a plan for a short series is not used for a long one.
#[test]
fn a_plan_is_kept_for_series_of_about_the_same_length() {
    let db = TestDb::new("series");
    let mut s = db.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT);
         INSERT INTO t SELECT g, g FROM generate_series(1, 20000) AS g",
    )
    .unwrap();
    let sql = "SELECT SUM(t.v) FROM generate_series(1, $1) AS g(n) JOIN t ON t.id = g.n";
    for (n, reused) in [
        (10, false),
        (60, true),
        (20_000, false),
        (19_000, true),
        (10, false),
    ] {
        assert_eq!(reuses(&mut s, sql, &[n]), reused, "{n}");
        let sum = n * (n + 1) / 2;
        assert!(
            outcome(&mut s, sql, &[n]).contains(&format!("Int64({sum})")),
            "{n}"
        );
    }
    // Nothing is known about these arguments, so their plan is only kept for the same ones.
    let sql = "SELECT COUNT(*) FROM generate_series(1, 5, $1) AS g(n) JOIN t ON t.id = g.n";
    for _ in 0..2 {
        assert!(outcome(&mut s, sql, &[0]).contains("cannot be zero"));
    }
    assert!(!reuses(&mut s, sql, &[1]));
    drop(s);
    db.close();
}
