use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fdb::{Database, DbConfig, Error, SqlResult, SqlSession, Value};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "fdb_sql_transaction_{}_{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        )))
    }

    fn open(&self) -> Arc<Database> {
        Arc::new(Database::open(&self.0, DbConfig::default()).unwrap())
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rows(result: SqlResult) -> Vec<Vec<Value>> {
    match result {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected query result, got {other:?}"),
    }
}

#[test]
fn failed_dml_with_mutations_requires_rollback_and_never_commits() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut session = SqlSession::new(Arc::clone(&db));
    let mut observer = SqlSession::new(Arc::clone(&db));
    session
        .execute_batch(
            "CREATE TABLE t (x INT NOT NULL);
             CREATE TABLE input (x INT);
             INSERT INTO t VALUES (1), (2);
             INSERT INTO input VALUES (10), (NULL);
             CREATE MATERIALIZED VIEW live AS SELECT DISTINCT x FROM t;",
        )
        .unwrap();

    for (sql, prepared) in [
        ("INSERT INTO t VALUES (10), (NULL)", false),
        (
            "INSERT INTO t SELECT x FROM input ORDER BY x NULLS LAST",
            false,
        ),
        ("UPDATE t SET x = x + 1 RETURNING 1 / (3 - x)", false),
        ("DELETE FROM t RETURNING 1 / (2 - x)", true),
        (
            "UPDATE t SET x = 5 WHERE _row_id = 1 RETURNING 1 / (x - 5)",
            true,
        ),
        (
            "DELETE FROM t WHERE _row_id = 1 RETURNING 1 / (x - 1)",
            false,
        ),
    ] {
        session.execute("BEGIN").unwrap();
        session.execute("INSERT INTO t VALUES (99)").unwrap();
        let result = if prepared {
            let stmt = session.prepare(sql).unwrap();
            session.execute_prepared(&stmt, &[])
        } else {
            session.execute(sql)
        };
        assert!(result.is_err(), "{sql}");
        assert!(
            matches!(session.execute("COMMIT"), Err(Error::TxnNeedsAbort(_))),
            "{sql}"
        );
        assert!(session.in_transaction(), "{sql}");
        for blocked in [
            "SELECT 1",
            "SELECT x FROM live",
            "INSERT INTO t VALUES (20)",
        ] {
            assert!(matches!(
                session.execute(blocked),
                Err(Error::TxnNeedsAbort(_))
            ));
        }
        assert_eq!(
            rows(observer.execute("SELECT x FROM live ORDER BY x").unwrap()),
            vec![vec![Value::Int32(1)], vec![Value::Int32(2)]],
        );
        session.execute("ROLLBACK").unwrap();
    }
    drop(session);
    drop(observer);
    drop(db);

    let mut session = SqlSession::new(dir.open());
    assert_eq!(
        rows(session.execute("SELECT x FROM t ORDER BY x").unwrap()),
        vec![vec![Value::Int32(1)], vec![Value::Int32(2)]],
    );
}

#[test]
fn dml_error_before_mutation_preserves_previous_explicit_writes() {
    let dir = TestDir::new();
    let mut session = SqlSession::new(dir.open());
    session
        .execute_batch("CREATE TABLE t (x INT NOT NULL); BEGIN; INSERT INTO t VALUES (7);")
        .unwrap();
    assert!(matches!(
        session.execute("INSERT INTO t VALUES (NULL)"),
        Err(Error::NotNullViolation { .. })
    ));
    session.execute("COMMIT").unwrap();
    assert_eq!(
        rows(session.execute("SELECT x FROM t").unwrap()),
        vec![vec![Value::Int32(7)]],
    );
}

#[test]
fn prepared_view_queries_pin_the_binding_across_commits_but_reject_replacement() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut query = SqlSession::new(Arc::clone(&db));
    let mut ddl = SqlSession::new(db);
    ddl.execute_batch(
        "CREATE TABLE base (k INT, v BIGINT);
         CREATE TABLE sink (x INT);
         INSERT INTO base VALUES (1, 200);
         CREATE MATERIALIZED VIEW live AS SELECT DISTINCT k AS key FROM base;",
    )
    .unwrap();

    let select = query
        .prepare("SELECT key FROM live WHERE key >= $1 ORDER BY key")
        .unwrap();
    let insert = query
        .prepare("INSERT INTO sink SELECT live.key FROM live JOIN base ON live.key = base.k")
        .unwrap();
    let explain = query.prepare("EXPLAIN SELECT * FROM live").unwrap();

    ddl.execute("INSERT INTO base VALUES (2, 300)").unwrap();
    assert_eq!(
        rows(query.execute_prepared(&select, &[Value::Int32(1)]).unwrap()),
        vec![vec![Value::Int32(1)], vec![Value::Int32(2)]],
    );
    ddl.execute("DROP MATERIALIZED VIEW live").unwrap();
    assert!(matches!(
        query.execute_prepared(&select, &[Value::Int32(1)]),
        Err(Error::SqlExec(message)) if message.contains("invalidated")
    ));

    // Replacing a registration invalidates plans even when the schema is unchanged.
    ddl.execute("CREATE MATERIALIZED VIEW live AS SELECT DISTINCT k AS key FROM base")
        .unwrap();
    for (stmt, params) in [
        (&select, &[Value::Int32(1)][..]),
        (&insert, &[]),
        (&explain, &[]),
    ] {
        assert!(matches!(
            query.execute_prepared(stmt, params),
            Err(Error::SqlExec(message)) if message.contains("invalidated")
        ));
    }
    assert!(rows(query.execute("SELECT * FROM sink").unwrap()).is_empty());

    let first_definition = query.prepare("SELECT key FROM live").unwrap();
    ddl.execute_batch(
        "DROP MATERIALIZED VIEW live;
         CREATE MATERIALIZED VIEW live AS SELECT k, MAX(v) AS peak FROM base GROUP BY k;",
    )
    .unwrap();
    assert!(matches!(
        query.execute_prepared(&first_definition, &[]),
        Err(Error::SqlExec(message)) if message.contains("invalidated")
    ));
    assert_eq!(
        rows(
            query
                .execute("SELECT k, peak FROM live ORDER BY k")
                .unwrap()
        ),
        vec![
            vec![Value::Int32(1), Value::Int64(200)],
            vec![Value::Int32(2), Value::Int64(300)],
        ],
    );
}

#[test]
fn materialized_view_shape_and_retractions_survive_alter_table() {
    let dir = TestDir::new();
    let mut session = SqlSession::new(dir.open());
    session
        .execute_batch(
            "CREATE TABLE a (a_key INT, x INT);
             CREATE TABLE b (b_key INT, y INT);
             INSERT INTO a VALUES (1, 10);
             INSERT INTO b VALUES (1, 20);
             CREATE MATERIALIZED VIEW distinct_a AS SELECT DISTINCT * FROM a;
             CREATE MATERIALIZED VIEW joined AS SELECT * FROM a JOIN b ON a.a_key = b.b_key;",
        )
        .unwrap();
    let select_distinct = session
        .prepare("SELECT * FROM distinct_a ORDER BY a_key")
        .unwrap();
    let select_joined = session
        .prepare("SELECT * FROM joined ORDER BY a_key")
        .unwrap();
    let create_before_alter = session
        .prepare("CREATE MATERIALIZED VIEW alternate AS SELECT DISTINCT * FROM a")
        .unwrap();
    session
        .execute_batch(
            "ALTER TABLE a ADD COLUMN a_new INT NOT NULL DEFAULT 99;
             ALTER TABLE b ADD COLUMN b_new VARCHAR NOT NULL DEFAULT 'a';
             UPDATE a SET x = 15 WHERE a_key = 1;
             INSERT INTO a VALUES (2, 30, 100);
             INSERT INTO b VALUES (2, 40, 'b');",
        )
        .unwrap();
    assert!(matches!(
        session.execute_prepared(&create_before_alter, &[]),
        Err(Error::SqlExec(message)) if message.contains("invalidated")
    ));

    let distinct = vec![
        vec![Value::Int32(1), Value::Int32(15)],
        vec![Value::Int32(2), Value::Int32(30)],
    ];
    let joined = vec![
        vec![
            Value::Int32(1),
            Value::Int32(15),
            Value::Int32(1),
            Value::Int32(20),
        ],
        vec![
            Value::Int32(2),
            Value::Int32(30),
            Value::Int32(2),
            Value::Int32(40),
        ],
    ];
    assert_eq!(
        rows(session.execute_prepared(&select_distinct, &[]).unwrap()),
        distinct
    );
    assert_eq!(
        rows(
            session
                .execute("SELECT * FROM distinct_a ORDER BY a_key")
                .unwrap()
        ),
        distinct
    );
    assert_eq!(
        rows(session.execute_prepared(&select_joined, &[]).unwrap()),
        joined
    );
    assert_eq!(
        rows(
            session
                .execute("SELECT * FROM joined ORDER BY a_key")
                .unwrap()
        ),
        joined
    );
}

#[test]
fn prepared_statements_can_share_a_database_handle() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut origin = SqlSession::new(Arc::clone(&db));
    origin.execute("CREATE TABLE t (x INT)").unwrap();
    let insert = origin.prepare("INSERT INTO t VALUES (1)").unwrap();

    let mut same_db = SqlSession::new(db);
    same_db.execute_prepared(&insert, &[]).unwrap();

    let other_dir = TestDir::new();
    let mut other_db = SqlSession::new(other_dir.open());
    other_db.execute("CREATE TABLE t (x INT)").unwrap();
    assert!(matches!(
        other_db.execute_prepared(&insert, &[]),
        Err(Error::SqlExec(message)) if message.contains("different database")
    ));
    assert!(rows(other_db.execute("SELECT * FROM t").unwrap()).is_empty());
}

#[test]
fn sql_materialized_equi_join_preserves_numeric_and_null_semantics() {
    let dir = TestDir::new();
    let mut session = SqlSession::new(dir.open());
    session
        .execute_batch(
            "CREATE TABLE a (a_key BIGINT, a_value TEXT);
             CREATE TABLE b (b_key UINT64, b_value TEXT);
             INSERT INTO a VALUES (1, 'match'), (-1, 'negative'), (NULL, 'missing');
             INSERT INTO b VALUES (1, 'one'), (18446744073709551615, 'large'), (NULL, 'missing');
             CREATE MATERIALIZED VIEW live AS SELECT * FROM a JOIN b ON a.a_key = b.b_key;",
        )
        .unwrap();

    let assert_view_matches = |session: &mut SqlSession| {
        let live = rows(
            session
                .execute("SELECT * FROM live ORDER BY a_value, b_value")
                .unwrap(),
        );
        let ordinary = rows(
            session
                .execute("SELECT * FROM a JOIN b ON a.a_key = b.b_key ORDER BY a_value, b_value")
                .unwrap(),
        );
        assert_eq!(live, ordinary);
    };
    assert_view_matches(&mut session);
    session
        .execute_batch(
            "UPDATE b SET b_key = 2 WHERE b_value = 'one';
         INSERT INTO a VALUES (2, 'new');
         DELETE FROM a WHERE a_value = 'missing';",
        )
        .unwrap();
    assert_view_matches(&mut session);
    // Phase 5 composable DBSP engine supports arbitrary projected joins in materialized views.
    session
        .execute(
            "CREATE MATERIALIZED VIEW subset AS SELECT a_value FROM a JOIN b ON a.a_key = b.b_key",
        )
        .unwrap();
    assert_eq!(
        rows(
            session
                .execute("SELECT a_value FROM subset ORDER BY a_value")
                .unwrap()
        ),
        rows(
            session
                .execute("SELECT a_value FROM a JOIN b ON a.a_key = b.b_key ORDER BY a_value")
                .unwrap()
        )
    );
    // Unbounded ORDER BY without LIMIT remains non-incremental.
    assert!(matches!(
        session.execute(
            "CREATE MATERIALIZED VIEW bad_order AS SELECT a_value FROM a ORDER BY a_value"
        ),
        Err(Error::ViewNotIncremental(_))
    ));
    assert!(session.db().get_view("bad_order").is_none());
}

#[test]
fn prepared_alter_rejects_changed_or_dropped_table() {
    let dir = TestDir::new();
    let mut session = SqlSession::new(dir.open());
    session.execute("CREATE TABLE t (x INT)").unwrap();
    let alter = session.prepare("ALTER TABLE t ADD COLUMN y INT").unwrap();
    session.execute("ALTER TABLE t ADD COLUMN z INT").unwrap();
    assert!(matches!(
        session.execute_prepared(&alter, &[]),
        Err(Error::SqlExec(message)) if message.contains("invalidated")
    ));
    assert_eq!(
        session
            .db()
            .table_schema(session.db().table_id("t").unwrap())
            .unwrap()
            .columns
            .len(),
        2
    );

    let alter = session.prepare("ALTER TABLE t ADD COLUMN y INT").unwrap();
    session.execute_prepared(&alter, &[]).unwrap();
    assert!(matches!(
        session.execute_prepared(&alter, &[]),
        Err(Error::SqlExec(message)) if message.contains("invalidated")
    ));

    let stale = session.prepare("ALTER TABLE t ADD COLUMN w INT").unwrap();
    session.execute("DROP TABLE t").unwrap();
    session.execute("CREATE TABLE t (replacement INT)").unwrap();
    assert!(matches!(
        session.execute_prepared(&stale, &[]),
        Err(Error::SqlExec(message)) if message.contains("invalidated")
    ));
    assert_eq!(
        session
            .db()
            .table_schema(session.db().table_id("t").unwrap())
            .unwrap()
            .columns
            .len(),
        1
    );
}
