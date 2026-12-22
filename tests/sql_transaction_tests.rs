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

#[test]
fn temporary_catalog_shadows_permanent_relations_without_wal_or_cross_session_plans() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut s = SqlSession::new(db.clone());
    let mut other = SqlSession::new(db.clone());
    s.execute_batch("CREATE TABLE t (p BIGINT); INSERT INTO t VALUES (9); CREATE MATERIALIZED VIEW live AS SELECT p FROM t").unwrap();
    assert!(s.execute("ALTER TABLE t RENAME TO blocked").is_err());
    let permanent = s.prepare("SELECT p FROM t").unwrap();
    let capture = s.prepare("ALTER TABLE t ENABLE CDC").unwrap();
    let before = db.stats().current_lsn;
    let baseline = db.memory_manager().used_bytes();
    s.execute_batch(
        "CREATE TEMP TABLE t (v BIGINT PRIMARY KEY, label TEXT UNIQUE, a BIGINT[]);
       CREATE TEMP TABLE IF NOT EXISTS t (ignored INT);
       INSERT INTO t VALUES (1,'one',ARRAY[1,NULL,3]);
       CREATE TEMPORARY TABLE live (v) AS SELECT v FROM t WITH NO DATA;
       INSERT INTO live SELECT v FROM t;
       CREATE INDEX labels ON t(label)",
    )
    .unwrap();
    assert_eq!(
        rows(s.execute("SELECT v FROM live").unwrap()),
        vec![vec![Value::Int64(1)]]
    );
    assert!(s.execute_prepared(&permanent, &[]).is_err());
    assert!(s.execute_prepared(&capture, &[]).is_err());
    let describe = s.prepare("DESCRIBE t").unwrap();
    assert!(other.execute_prepared(&describe, &[]).is_err());
    assert_eq!(
        rows(other.execute_prepared(&permanent, &[]).unwrap()),
        vec![vec![Value::Int64(9)]]
    );
    assert!(rows(s.execute("SHOW TABLES").unwrap()).contains(&vec![
        Value::VarChar("t".into()),
        Value::VarChar("TEMPORARY TABLE".into())
    ]));
    assert_eq!(
        rows(s.execute("DESCRIBE t").unwrap())[0][0],
        Value::VarChar("v".into())
    );
    assert_eq!(rows(s.execute("INSERT INTO t VALUES (1,'two',ARRAY[4]) ON CONFLICT (v) DO UPDATE SET label=excluded.label RETURNING v").unwrap()),vec![vec![Value::Int64(1)]]);
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW bad AS SELECT v FROM t"),
        Err(Error::ViewNotIncremental(_))
    ));
    assert!(s.execute("ALTER TABLE t ENABLE CDC").is_err());
    assert!(
        s.execute("ALTER DATABASE SET CDC CAPTURE TABLES (t)")
            .is_err()
    );
    let prepared = s.prepare("SELECT a[3] FROM t WHERE label='two'").unwrap();
    assert!(other.execute_prepared(&prepared, &[]).is_err());
    assert_eq!(
        rows(s.execute_prepared(&prepared, &[]).unwrap()),
        vec![vec![Value::Int64(3)]]
    );
    assert_eq!(
        s.execute_prepared_stream(&prepared, &[])
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .num_rows(),
        1
    );
    s.execute("ALTER TABLE t RENAME TO local_data").unwrap();
    assert!(s.execute_prepared(&prepared, &[]).is_err());
    assert_eq!(
        rows(s.execute("SELECT p FROM t").unwrap()),
        vec![vec![Value::Int64(9)]]
    );
    s.execute_batch("DROP TABLE local_data; DROP TABLE live")
        .unwrap();
    assert_eq!(db.stats().current_lsn, before);
    assert_eq!(db.spill_manager().active_file_count(), 0);
    assert_eq!(db.memory_manager().used_bytes(), baseline);
}

#[test]
fn temporary_ddl_dml_rollback_and_commit_actions_restore_rows_and_indexes() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut s = SqlSession::new(db.clone());
    s.execute_batch(
        "CREATE TABLE permanent (a BIGINT);
        BEGIN; CREATE TEMP TABLE doomed AS SELECT 1 AS a; ROLLBACK",
    )
    .unwrap();
    assert!(s.execute("SELECT * FROM doomed").is_err());
    s.execute_batch("CREATE TEMP TABLE t (k BIGINT PRIMARY KEY, v BIGINT UNIQUE) ON COMMIT PRESERVE ROWS;
        INSERT INTO t VALUES (1,10),(2,20);
        BEGIN; INSERT INTO permanent VALUES (1);
        UPDATE t SET v=30 WHERE k=1; DELETE FROM t WHERE k=2; INSERT INTO t VALUES (3,40);
        CREATE INDEX ix ON t(v); ALTER TABLE t RENAME TO renamed; TRUNCATE renamed;
        INSERT INTO renamed VALUES (1,10); DROP TABLE renamed; CREATE TEMP TABLE t (other INT); ROLLBACK").unwrap();
    let expected = vec![
        vec![Value::Int64(1), Value::Int64(10)],
        vec![Value::Int64(2), Value::Int64(20)],
    ];
    assert_eq!(
        rows(s.execute("SELECT * FROM t ORDER BY k").unwrap()),
        expected
    );
    assert!(rows(s.execute("SELECT * FROM permanent").unwrap()).is_empty());
    assert!(s.execute("INSERT INTO t VALUES (1,11)").is_err());
    assert!(s.execute("INSERT INTO t VALUES (3,30),(4,20)").is_err());
    assert_eq!(
        rows(s.execute("SELECT * FROM t ORDER BY k").unwrap()),
        expected
    );
    s.execute_batch(
        "BEGIN; CREATE INDEX ix ON t(v); INSERT INTO permanent SELECT k FROM t;
        CREATE TEMP TABLE empty_on_commit (v BIGINT) ON COMMIT DELETE ROWS;
        INSERT INTO empty_on_commit SELECT k FROM t;
        CREATE TEMP TABLE one_tx (v BIGINT) ON COMMIT DROP; INSERT INTO one_tx VALUES (1)",
    )
    .unwrap();
    assert_eq!(
        rows(s.execute("SELECT v FROM empty_on_commit").unwrap()).len(),
        2
    );
    s.execute("COMMIT").unwrap();
    assert!(s.execute("SELECT * FROM one_tx").is_err());
    assert!(rows(s.execute("SELECT * FROM empty_on_commit").unwrap()).is_empty());
    assert_eq!(rows(s.execute("SELECT * FROM permanent").unwrap()).len(), 2);
    s.execute_batch("BEGIN; DROP INDEX ix; TRUNCATE t,empty_on_commit; ROLLBACK; DROP INDEX ix")
        .unwrap();
    assert_eq!(
        rows(s.execute("SELECT * FROM t ORDER BY k").unwrap()),
        expected
    );
    s.execute_batch("BEGIN; TRUNCATE t; ALTER TABLE t RENAME TO kept; COMMIT")
        .unwrap();
    assert!(rows(s.execute("SELECT * FROM kept").unwrap()).is_empty());
    s.execute_batch("INSERT INTO kept VALUES(1,1); TRUNCATE kept, permanent")
        .unwrap();
    assert!(rows(s.execute("SELECT * FROM kept").unwrap()).is_empty());
    assert!(rows(s.execute("SELECT * FROM permanent").unwrap()).is_empty());
}

#[test]
fn prepared_name_resolved_ddl_survives_its_own_effects_and_unrelated_schema_changes() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut s = SqlSession::new(db.clone());
    s.execute_batch("CREATE TABLE t (a BIGINT); CREATE INDEX t_a ON t (a)")
        .unwrap();
    let drop_table = s.prepare("DROP TABLE IF EXISTS t").unwrap();
    let drop_index = s.prepare("DROP INDEX IF EXISTS t_a").unwrap();
    for _ in 0..3 {
        s.execute_prepared(&drop_index, &[]).unwrap();
        assert!(db.index_by_name("t_a").is_err());
        s.execute_prepared(&drop_table, &[]).unwrap();
        assert!(db.table_id("t").is_err());
        // Running again with nothing to drop is a no-op, as for unprepared IF EXISTS.
        s.execute_prepared(&drop_table, &[]).unwrap();
        s.execute_batch("CREATE TABLE t (a BIGINT); CREATE INDEX t_a ON t (a)")
            .unwrap();
    }

    s.execute("INSERT INTO t VALUES (1)").unwrap();
    let truncate = s.prepare("TRUNCATE t").unwrap();
    let vacuum = s.prepare("VACUUM t").unwrap();
    let describe = s.prepare("DESCRIBE t").unwrap();
    let show = s.prepare("SHOW INDEXES ON t").unwrap();
    s.execute("ALTER TABLE t ADD COLUMN b BIGINT").unwrap();
    s.execute_prepared(&truncate, &[]).unwrap();
    assert!(rows(s.execute("SELECT a FROM t").unwrap()).is_empty());
    s.execute_prepared(&vacuum, &[]).unwrap();
    assert_eq!(rows(s.execute_prepared(&describe, &[]).unwrap()).len(), 2);
    assert_eq!(rows(s.execute_prepared(&show, &[]).unwrap()).len(), 1);
}

#[test]
fn prepared_name_resolved_ddl_never_crosses_between_temporary_and_permanent_names() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut s = SqlSession::new(db.clone());
    s.execute_batch("CREATE TABLE t (a BIGINT); INSERT INTO t VALUES (1)")
        .unwrap();

    // Prepared against the permanent table: a temp table of that name now shadows it.
    let drop_permanent = s.prepare("DROP TABLE IF EXISTS t").unwrap();
    s.execute("CREATE TEMP TABLE t (v BIGINT)").unwrap();
    assert!(matches!(
        s.execute_prepared(&drop_permanent, &[]),
        Err(Error::SqlExec(m)) if m.contains("invalidated")
    ));
    assert!(s.execute("SELECT v FROM t").is_ok());

    // Prepared against the temp table: once it is gone, the name would reach the permanent
    // table instead.
    let drop_temp = s.prepare("DROP TABLE t").unwrap();
    let truncate_temp = s.prepare("TRUNCATE t").unwrap();
    s.execute_prepared(&drop_temp, &[]).unwrap();
    for stmt in [&drop_temp, &truncate_temp] {
        assert!(matches!(
            s.execute_prepared(stmt, &[]),
            Err(Error::SqlExec(m)) if m.contains("invalidated")
        ));
    }
    assert_eq!(
        rows(s.execute("SELECT a FROM t").unwrap()),
        vec![vec![Value::Int64(1)]]
    );

    // A recreated temp table is the same namespace, so the statement runs again.
    s.execute("CREATE TEMP TABLE t (v BIGINT)").unwrap();
    s.execute_prepared(&drop_temp, &[]).unwrap();
    assert_eq!(
        rows(s.execute("SELECT a FROM t").unwrap()),
        vec![vec![Value::Int64(1)]]
    );

    // Index names follow the same rule.
    s.execute_batch("CREATE INDEX ix ON t (a); CREATE TEMP TABLE l (v BIGINT)")
        .unwrap();
    let drop_index = s.prepare("DROP INDEX IF EXISTS ix").unwrap();
    s.execute("DROP INDEX ix").unwrap();
    s.execute("CREATE INDEX ix ON l (v)").unwrap();
    assert!(matches!(
        s.execute_prepared(&drop_index, &[]),
        Err(Error::SqlExec(m)) if m.contains("invalidated")
    ));
    assert_eq!(
        rows(s.execute("SHOW INDEXES ON l").unwrap()).len(),
        1,
        "the temp index must survive"
    );
}

#[test]
fn temporary_objects_created_and_dropped_in_one_transaction_roll_back_and_commit_cleanly() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut s = SqlSession::new(db.clone());
    let baseline = db.memory_manager().used_bytes();
    s.execute_batch("CREATE TEMP TABLE keep (v BIGINT); INSERT INTO keep VALUES (1)")
        .unwrap();
    let scripts = [
        // Created, renamed and dropped: the rename has nothing left to undo.
        "CREATE TEMP TABLE a (v BIGINT); ALTER TABLE a RENAME TO b; DROP TABLE b",
        // An index built and dropped on a table that is then dropped.
        "CREATE TEMP TABLE c (v BIGINT); INSERT INTO c VALUES (1);
         CREATE INDEX c_v ON c (v); DROP INDEX c_v; DROP TABLE c",
        // An index left on a table that is truncated twice, then dropped.
        "CREATE TEMP TABLE d (v BIGINT); CREATE INDEX d_v ON d (v);
         TRUNCATE d; INSERT INTO d VALUES (2); TRUNCATE d; DROP TABLE d",
        // Truncating, renaming and truncating a table that existed before.
        "TRUNCATE keep; INSERT INTO keep VALUES (5); ALTER TABLE keep RENAME TO kept;
         TRUNCATE kept; INSERT INTO kept VALUES (6); CREATE INDEX kept_v ON kept (v);
         TRUNCATE kept",
    ];
    for script in scripts {
        s.execute_batch(&format!("BEGIN; {script}; ROLLBACK"))
            .unwrap();
        assert_eq!(
            rows(s.execute("SELECT v FROM keep").unwrap()),
            vec![vec![Value::Int64(1)]],
            "{script}"
        );
        for gone in ["a", "b", "c", "d", "kept"] {
            assert!(
                s.execute(&format!("SELECT * FROM {gone}")).is_err(),
                "{script}"
            );
        }
        assert!(rows(s.execute("SHOW INDEXES ON keep").unwrap()).is_empty());
    }
    for script in &scripts[..3] {
        s.execute_batch(&format!("BEGIN; {script}; COMMIT"))
            .unwrap();
    }
    s.execute_batch(&format!("BEGIN; {}; COMMIT", scripts[3]))
        .unwrap();
    assert!(rows(s.execute("SELECT v FROM kept").unwrap()).is_empty());
    assert_eq!(rows(s.execute("SHOW INDEXES ON kept").unwrap()).len(), 1);
    s.execute("DROP TABLE kept").unwrap();
    assert_eq!(db.spill_manager().active_file_count(), 0);
    assert_eq!(db.memory_manager().used_bytes(), baseline);
}

const VIEW_ROUTES: &str = "CREATE TABLE t (id INT PRIMARY KEY, x INT NOT NULL);
    CREATE TABLE log (x INT NOT NULL);
    INSERT INTO t VALUES (1, 10), (2, 20);
    CREATE VIEW plain AS SELECT id, x FROM t WHERE x < 100 WITH CHECK OPTION;
    CREATE VIEW fired AS SELECT id, x FROM t;
    CREATE TRIGGER change INSTEAD OF UPDATE ON fired FOR EACH ROW BEGIN
        UPDATE t SET x = NEW.x WHERE id = OLD.id;
        INSERT INTO log VALUES (100 / (NEW.x - 21));
    END;
    CREATE TRIGGER add INSTEAD OF INSERT ON fired FOR EACH ROW BEGIN
        INSERT INTO log VALUES (NEW.x);
    END;";

#[test]
fn a_view_write_is_all_or_nothing_on_both_routes() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut session = SqlSession::new(Arc::clone(&db));
    session.execute_batch(VIEW_ROUTES).unwrap();
    let state = |s: &mut SqlSession| {
        [
            "SELECT * FROM t ORDER BY id",
            "SELECT x FROM log ORDER BY x",
        ]
        .map(|sql| rows(s.execute(sql).unwrap()))
    };
    let before = state(&mut session);

    // Each fails before it has changed anything.
    let early = [
        "UPDATE plain SET x = x * 6",
        "UPDATE plain SET x = 1 / (x - 20)",
        "INSERT INTO plain VALUES (3, 1), (4, 1000)",
        "INSERT INTO plain SELECT id + 2, x * 6 FROM plain",
        "INSERT INTO fired VALUES (3, 1), (4, 1 / 0)",
        "UPDATE fired SET x = 1 / (x - 20)",
        "INSERT INTO fired VALUES (3, NULL)",
    ];
    // In order: a duplicate key on the second row, `RETURNING` on either row, a later action of
    // the first row, an action of the second row, and `RETURNING` after all actions.
    let late = [
        "INSERT INTO plain VALUES (3, 1), (2, 1)",
        "UPDATE plain SET x = x + 1 RETURNING 1 / (x - 11)",
        "DELETE FROM plain RETURNING 1 / (x - 20)",
        "UPDATE fired SET x = 21 WHERE id = 1",
        "UPDATE fired SET x = x + 1",
        "INSERT INTO fired VALUES (3, 1), (4, 5) RETURNING 1 / (x - 5)",
    ];
    for sql in early.iter().chain(&late) {
        assert!(session.execute(sql).is_err(), "{sql}");
        assert_eq!(state(&mut session), before, "{sql}");
    }
    for sql in early {
        session.execute("BEGIN").unwrap();
        session.execute("INSERT INTO log VALUES (7)").unwrap();
        assert!(session.execute(sql).is_err(), "{sql}");
        session
            .execute("DELETE FROM log WHERE x = 7")
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        session.execute("COMMIT").unwrap();
        assert_eq!(state(&mut session), before, "{sql}");
    }
    for sql in late {
        session.execute("BEGIN").unwrap();
        session.execute("INSERT INTO log VALUES (7)").unwrap();
        let stmt = session.prepare(sql).unwrap();
        assert!(session.execute_prepared(&stmt, &[]).is_err(), "{sql}");
        for blocked in ["SELECT 1", "COMMIT"] {
            assert!(
                matches!(session.execute(blocked), Err(Error::TxnNeedsAbort(_))),
                "{sql}"
            );
        }
        session.execute("ROLLBACK").unwrap();
        assert_eq!(state(&mut session), before, "{sql}");
    }
    assert_eq!(db.memory_manager().used_bytes(), 0);
}

#[test]
fn view_writes_read_their_own_transaction_and_keep_write_conflicts() {
    let dir = TestDir::new();
    let db = dir.open();
    let mut a = SqlSession::new(Arc::clone(&db));
    let mut b = SqlSession::new(db);
    a.execute_batch(VIEW_ROUTES).unwrap();
    for (mine, theirs) in [("plain", "fired"), ("fired", "plain"), ("fired", "t")] {
        a.execute("BEGIN").unwrap();
        b.execute("BEGIN").unwrap();
        let x = rows(b.execute("SELECT x FROM fired WHERE id = 1").unwrap());
        a.execute(&format!("UPDATE {mine} SET x = x + 1 WHERE id = 1"))
            .unwrap();
        let seen = rows(a.execute("SELECT x FROM plain WHERE id = 1").unwrap());
        assert_ne!(seen, x);
        assert_eq!(
            rows(b.execute("SELECT x FROM fired WHERE id = 1").unwrap()),
            x
        );
        a.execute("COMMIT").unwrap();
        let conflict = b
            .execute(&format!("UPDATE {theirs} SET x = x + 1 WHERE id = 1"))
            .and_then(|_| b.execute("COMMIT"));
        assert!(
            matches!(conflict, Err(Error::WriteConflict { .. })),
            "{mine} against {theirs}: {conflict:?}"
        );
        if b.in_transaction() {
            b.execute("ROLLBACK").unwrap();
        }
        assert_eq!(
            rows(b.execute("SELECT x FROM fired WHERE id = 1").unwrap()),
            seen
        );
    }
}
