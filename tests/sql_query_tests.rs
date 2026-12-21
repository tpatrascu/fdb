use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fdb::{Database, DbConfig, Error, ExecutionConfig, RowId, SqlResult, SqlSession, Value};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let dir = std::env::temp_dir().join(format!("fdb_sql_query_{pid}_{id}"));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }

    fn session(&self) -> SqlSession {
        let db = Database::open(&self.0, DbConfig::default())
            .unwrap_or_else(|err| panic!("open {} failed: {err:?}", self.0.display()));
        SqlSession::new(Arc::new(db))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn query_rows(result: SqlResult) -> Vec<Vec<Value>> {
    let SqlResult::Query { rows, .. } = result else {
        panic!("expected query result, got {result:?}");
    };
    rows
}

#[test]
fn count_star_preserves_rows_across_zero_column_batches() {
    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                exec: ExecutionConfig {
                    cursor_chunk_leaves: 2,
                    target_batch_size: 32,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (tag VARCHAR NOT NULL)")
        .unwrap();
    let table = db.table_id("t").unwrap();
    let mut writer = db.begin_txn();
    let value = Value::VarChar("x".repeat(900));
    let rows: Vec<_> = (0..256)
        .map(|_| writer.insert(table, vec![value.clone()]).unwrap())
        .collect();
    writer.commit().unwrap();

    let mut writer = db.begin_txn();
    for &row in rows.iter().step_by(8) {
        assert!(writer.delete(table, row).unwrap());
    }
    writer.commit().unwrap();
    let reader = db.begin_txn();
    let batches = reader.scan_all_arrow(table, Some(&[])).unwrap();
    assert_eq!(batches.len(), 7);
    for batch in batches {
        assert_eq!(batch.batch().num_columns(), 0);
        assert_eq!(batch.batch().num_rows(), 32);
    }
    drop(reader);

    assert_eq!(
        query_rows(session.execute("SELECT COUNT(*) FROM t").unwrap()),
        vec![vec![Value::Int64(224)]]
    );
}

#[test]
fn small_pax_scan_limits_stop_after_enough_qualifying_rows() {
    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                page_size: 8192,
                avg_varlen_budget: 64,
                sync_on_commit: false,
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (a BIGINT NOT NULL, b VARCHAR NOT NULL)")
        .unwrap();
    let table = db.table_id("t").unwrap();
    let pad = Value::VarChar("x".repeat(200));
    let mut writer = db.begin_txn();
    for a in 0..2400 {
        writer
            .insert(table, vec![Value::Int64(a), pad.clone()])
            .unwrap();
    }
    writer.commit().unwrap();
    db.checkpoint().unwrap();
    let leaf_count = db
        .split_table_morsels(table, RowId(0)..RowId(u64::MAX), 1)
        .unwrap()
        .est_leaf_count;
    assert!(leaf_count > db.config().exec.cursor_chunk_leaves);

    let snapshots = || db.stats().buffer_pool.arrow_snapshots;
    let prepared = session.prepare("SELECT a FROM t LIMIT $1").unwrap();
    let before = snapshots();
    assert_eq!(
        query_rows(
            session
                .execute_prepared(&prepared, &[Value::Int64(1)])
                .unwrap()
        ),
        vec![vec![Value::Int64(0)]]
    );
    let fetched = snapshots() - before;
    assert!(
        (1..=4).contains(&fetched),
        "LIMIT 1 fetched {fetched} of {leaf_count} leaves"
    );

    let before = snapshots();
    assert!(
        query_rows(
            session
                .execute_prepared(&prepared, &[Value::Int64(0)])
                .unwrap()
        )
        .is_empty()
    );
    assert_eq!(snapshots(), before);

    let before = snapshots();
    assert_eq!(
        query_rows(
            session
                .execute("SELECT a FROM t WHERE a >= 300 AND a % 3 = 1 LIMIT 2")
                .unwrap()
        ),
        vec![vec![Value::Int64(301)], vec![Value::Int64(304)]]
    );
    let fetched = snapshots() - before;
    assert!(
        fetched < leaf_count as u64,
        "filtered LIMIT fetched {fetched} of {leaf_count} leaves"
    );

    assert_eq!(
        query_rows(session.execute("SELECT a FROM t LIMIT 2 OFFSET 5").unwrap()),
        vec![vec![Value::Int64(5)], vec![Value::Int64(6)]]
    );
    assert_eq!(
        query_rows(
            session
                .execute("SELECT a FROM t ORDER BY a DESC LIMIT 2 OFFSET 3")
                .unwrap()
        ),
        vec![vec![Value::Int64(2396)], vec![Value::Int64(2395)]]
    );
}

#[test]
fn left_join_metadata_marks_null_padded_columns() {
    let dir = TestDir::new();
    let mut session = dir.session();
    session
        .execute_batch(
            "CREATE TABLE a (a_id INT NOT NULL);
             CREATE TABLE b (b_id INT NOT NULL);
             INSERT INTO a VALUES (1), (2);
             INSERT INTO b VALUES (1);",
        )
        .unwrap();

    let SqlResult::Query { columns, rows } = session
        .execute(
            "SELECT a.*, b.*, b._row_id, b.b_id + 1
             FROM a LEFT JOIN b ON a.a_id = b.b_id ORDER BY a.a_id",
        )
        .unwrap()
    else {
        panic!("expected query result");
    };
    assert_eq!(
        columns
            .iter()
            .map(|column| column.nullable)
            .collect::<Vec<_>>(),
        vec![false, true, true, true]
    );
    assert_eq!(
        rows[1],
        vec![Value::Int32(2), Value::Null, Value::Null, Value::Null,]
    );

    let SqlResult::Query { columns, .. } = session
        .execute("SELECT * FROM a INNER JOIN b ON a.a_id = b.b_id")
        .unwrap()
    else {
        panic!("expected query result");
    };
    assert!(columns.iter().all(|column| !column.nullable));
}

/// `COUNT(x)` becomes `COUNT(*)` only for a column that is never NULL. A NOT NULL column that
/// an outer join, a scalar subquery or another expression pads with NULLs keeps its argument.
#[test]
fn count_of_not_null_columns_still_skips_padded_nulls() {
    let dir = TestDir::new();
    let mut session = dir.session();
    session
        .execute("CREATE TABLE o (k BIGINT NOT NULL)")
        .unwrap();
    session
        .execute("CREATE TABLE t (k BIGINT NOT NULL, p VARCHAR NOT NULL)")
        .unwrap();
    session
        .execute("INSERT INTO o VALUES (1), (2), (3)")
        .unwrap();
    session.execute("INSERT INTO t VALUES (2, 'x')").unwrap();
    for (sql, expected) in [
        ("SELECT COUNT(k) FROM o", 3),
        ("SELECT COUNT(k) FROM o WHERE k > 1", 2),
        ("SELECT COUNT(DISTINCT k) FROM o", 3),
        ("SELECT COUNT(7) FROM o", 3),
        ("SELECT COUNT(NULL) FROM o", 0),
        ("SELECT COUNT(t.p) FROM o LEFT JOIN t ON t.k = o.k", 1),
        (
            "SELECT COUNT(x) FROM (SELECT t.k AS x FROM o LEFT JOIN t ON t.k = o.k) d",
            1,
        ),
        (
            "WITH c AS (SELECT t.k AS x FROM o LEFT JOIN t ON t.k = o.k) SELECT COUNT(x) FROM c",
            1,
        ),
        (
            "SELECT COUNT((SELECT t.k FROM t WHERE t.k = o.k)) FROM o",
            1,
        ),
        (
            "SELECT COUNT(x) FROM (SELECT (SELECT t.p FROM t WHERE t.k = 9) AS x FROM o) d",
            0,
        ),
        (
            "SELECT COUNT(x) FROM (SELECT SUM(k) AS x FROM t WHERE k > 5) d",
            0,
        ),
        (
            "SELECT COUNT(x) FROM (SELECT k AS x FROM t UNION ALL SELECT NULL) d",
            1,
        ),
        (
            "SELECT COUNT(x) FROM (SELECT CASE WHEN k > 1 THEN k END AS x FROM o) d",
            2,
        ),
        (
            "SELECT COUNT(x) FROM (SELECT LAG(k) OVER (ORDER BY k) AS x FROM o) d",
            2,
        ),
    ] {
        let rows = query_rows(session.execute(sql).unwrap());
        assert_eq!(rows, [vec![Value::Int64(expected)]], "{sql}");
    }
}

#[test]
fn avg_accumulates_integer_values_before_converting_to_float() {
    let dir = TestDir::new();
    let mut session = dir.session();
    session
        .execute_batch(
            "CREATE TABLE t (x BIGINT, y UINT64, z DOUBLE);
             INSERT INTO t VALUES (9007199254740993, 18446744073709551615, 2.5),
                                  (-9007199254740992, 18446744073709551615, 4.5),
                                  (NULL, NULL, NULL);",
        )
        .unwrap();

    assert_eq!(
        query_rows(
            session
                .execute("SELECT AVG(x), SUM(x)::DOUBLE / COUNT(x), AVG(y), AVG(z) FROM t")
                .unwrap()
        ),
        vec![vec![
            Value::Float64(0.5),
            Value::Float64(0.5),
            Value::Float64(u64::MAX as f64),
            Value::Float64(3.5),
        ]]
    );
    assert_eq!(
        query_rows(
            session
                .execute("SELECT AVG(x) FROM t WHERE x IS NULL")
                .unwrap()
        ),
        vec![vec![Value::Null]]
    );
}

#[test]
fn incremental_avg_preserves_large_integer_weights_and_retractions() {
    let dir = TestDir::new();
    let mut session = dir.session();
    session
        .execute_batch(
            "CREATE TABLE t (g INT, x BIGINT, y UINT64);
             INSERT INTO t VALUES (1, 9007199254740993, 17);
             CREATE MATERIALIZED VIEW v AS SELECT g, AVG(x), AVG(y) FROM t GROUP BY g;
             INSERT INTO t VALUES (1, -9007199254740992, 11);",
        )
        .unwrap();

    let avg = |session: &mut SqlSession| query_rows(session.execute("SELECT * FROM v").unwrap());
    assert_eq!(
        avg(&mut session),
        vec![vec![
            Value::Int32(1),
            Value::Float64(0.5),
            Value::Float64(14.0)
        ]]
    );

    let db = session.db();
    let tid = db.table_id("t").unwrap();
    let mut txn = db.begin_txn();
    for _ in 0..2 {
        txn.insert(
            tid,
            vec![Value::Int32(1), Value::Int64(2), Value::UInt64(4)],
        )
        .unwrap();
    }
    txn.commit().unwrap();
    assert_eq!(
        avg(&mut session),
        vec![vec![
            Value::Int32(1),
            Value::Float64(1.25),
            Value::Float64(9.0)
        ]]
    );

    session.execute("DELETE FROM t WHERE x = 2").unwrap();
    assert_eq!(
        avg(&mut session),
        vec![vec![
            Value::Int32(1),
            Value::Float64(0.5),
            Value::Float64(14.0)
        ]]
    );
}

#[test]
fn grouped_order_by_can_sort_on_unprojected_aggregates() {
    let dir = TestDir::new();
    let mut session = dir.session();
    session
        .execute_batch(
            "CREATE TABLE sales (dept TEXT, amount INT);
             INSERT INTO sales VALUES ('a', 1), ('b', 4), ('b', 7), ('c', 1);",
        )
        .unwrap();

    let SqlResult::Query { columns, rows } = session
        .execute(
            "SELECT dept AS d FROM sales GROUP BY dept
             ORDER BY SUM(amount) DESC, d DESC LIMIT 2",
        )
        .unwrap()
    else {
        panic!("expected query result");
    };
    assert_eq!(columns.len(), 1);
    assert_eq!(
        rows,
        vec![
            vec![Value::VarChar("b".into())],
            vec![Value::VarChar("c".into())]
        ]
    );
    assert_eq!(
        query_rows(
            session
                .execute("SELECT 1 FROM sales ORDER BY COUNT(*)")
                .unwrap()
        ),
        vec![vec![Value::Int64(1)]]
    );
    assert!(matches!(
        session.execute("SELECT DISTINCT dept FROM sales GROUP BY dept ORDER BY SUM(amount)"),
        Err(Error::SqlPlan(_))
    ));
    assert_eq!(
        query_rows(
            session.execute("SELECT DISTINCT SUM(amount) AS total FROM sales GROUP BY dept ORDER BY SUM(amount)")
                .unwrap()
        ),
        vec![vec![Value::Int64(1)], vec![Value::Int64(11)]]
    );
    assert!(matches!(
        session.execute("SELECT dept FROM sales GROUP BY dept ORDER BY amount"),
        Err(Error::SqlPlan(_))
    ));
    session
        .execute_batch(
            "CREATE TABLE winners (dept TEXT);
             INSERT INTO winners SELECT dept FROM sales GROUP BY dept ORDER BY SUM(amount) DESC LIMIT 1;",
        )
        .unwrap();
    assert_eq!(
        query_rows(session.execute("SELECT dept FROM winners").unwrap()),
        vec![vec![Value::VarChar("b".into())]]
    );
}

#[test]
fn sql_scripts_split_comments_and_quoted_semicolons() {
    let dir = TestDir::new();
    let mut session = dir.session();
    let results = session
        .execute_batch(
            "/* don't split; \"quoted\" /* inner ; ' */ here */\r\n
             CREATE TABLE t (x TEXT); -- '; ignored\r\n
             INSERT INTO t VALUES ('ű;it''s ok'); /* separator ; */
             SELECT x FROM t; /* trailing only */",
        )
        .unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(
        query_rows(results.into_iter().last().unwrap()),
        vec![vec![Value::VarChar("ű;it's ok".into())]]
    );

    let err = session.execute_batch("INSERT INTO t VALUES ('earlier'); /* unclosed comment");
    assert!(matches!(err, Err(Error::SqlParse(_))));
    assert_eq!(
        query_rows(session.execute("SELECT COUNT(*) FROM t").unwrap()),
        vec![vec![Value::Int64(2)]]
    );
}

#[test]
fn sql_cli_accepts_block_comments_around_statements_and_across_lines() {
    let dir = TestDir::new();
    let bin = env!("CARGO_BIN_EXE_fdb-sql");
    let command = Command::new(bin)
        .arg(&dir.0)
        .args([
            "-c",
            "/* don't; */ CHECKPOINT /* still ' ; */; SELECT 'ok';",
        ])
        .output()
        .unwrap();
    assert!(
        command.status.success(),
        "{}",
        String::from_utf8_lossy(&command.stderr)
    );
    assert!(String::from_utf8_lossy(&command.stdout).contains("CHECKPOINT (lsn="));
    assert!(String::from_utf8_lossy(&command.stdout).contains("| ok "));

    let mut child = Command::new(bin)
        .arg(&dir.0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(
        b"/* this is just a comment */\nSELECT 'first' /* do not end at ;\n nested /* ' */ and done */;\nSELECT 'second'; -- ignored ;\n"
    ).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("| first "));
    assert!(stdout.contains("| second "));
}

#[test]
fn materialized_view_counts_only_non_null_argument_weights() {
    let dir = TestDir::new();
    let mut session = dir.session();
    session
        .execute_batch(
            "CREATE TABLE t (g INT, x INT);
             INSERT INTO t VALUES (1, NULL), (2, NULL), (2, 7);
             CREATE MATERIALIZED VIEW counted AS
             SELECT g, COUNT(*) AS all_rows, COUNT(x) AS valued_rows FROM t GROUP BY g;",
        )
        .unwrap();
    let counts = |session: &mut SqlSession| {
        query_rows(session.execute("SELECT * FROM counted ORDER BY g").unwrap())
    };
    assert_eq!(
        counts(&mut session),
        vec![
            vec![Value::Int32(1), Value::Int64(1), Value::Int64(0)],
            vec![Value::Int32(2), Value::Int64(2), Value::Int64(1)],
        ]
    );
    // Phase 5 composable DBSP engine supports expression arguments inside aggregates.
    session
        .execute(
            "CREATE MATERIALIZED VIEW expr_agg AS SELECT g, COUNT(x + 1) AS n FROM t GROUP BY g",
        )
        .unwrap();
    assert_eq!(
        query_rows(
            session
                .execute("SELECT * FROM expr_agg ORDER BY g")
                .unwrap()
        ),
        vec![
            vec![Value::Int32(1), Value::Int64(0)],
            vec![Value::Int32(2), Value::Int64(1)],
        ]
    );
    // Unbounded ORDER BY without LIMIT is rejected as non-incremental.
    assert!(matches!(
        session.execute("CREATE MATERIALIZED VIEW invalid AS SELECT g FROM t ORDER BY g"),
        Err(Error::ViewNotIncremental(_))
    ));

    let db = session.db();
    let tid = db.table_id("t").unwrap();
    let mut txn = db.begin_txn();
    for _ in 0..3 {
        txn.insert(tid, vec![Value::Int32(1), Value::Int32(9)])
            .unwrap();
    }
    txn.commit().unwrap();
    assert_eq!(
        counts(&mut session)[0],
        vec![Value::Int32(1), Value::Int64(4), Value::Int64(3)]
    );

    session
        .execute("UPDATE t SET x = NULL WHERE x = 9")
        .unwrap();
    assert_eq!(
        counts(&mut session)[0],
        vec![Value::Int32(1), Value::Int64(4), Value::Int64(0)]
    );
    session.execute("DELETE FROM t WHERE g = 1").unwrap();
    assert_eq!(
        counts(&mut session),
        vec![vec![Value::Int32(2), Value::Int64(2), Value::Int64(1)]]
    );
}

#[test]
fn materialized_view_sum_overflow_aborts_the_table_write_before_commit() {
    let dir = TestDir::new();
    {
        let mut session = dir.session();
        session
            .execute_batch(
                "CREATE TABLE t (g INT, x BIGINT);
                 INSERT INTO t VALUES (1, 9223372036854775807);
                 CREATE MATERIALIZED VIEW totals AS SELECT g, SUM(x) AS total FROM t GROUP BY g;
                 CREATE MATERIALIZED VIEW visible AS SELECT DISTINCT x FROM t;",
            )
            .unwrap();
        assert!(matches!(
            session.execute("INSERT INTO t VALUES (1, 1)"),
            Err(Error::SqlExec(message)) if message.contains("SUM(INT64) overflow")
        ));
        assert_eq!(
            query_rows(session.execute("SELECT total FROM totals").unwrap()),
            vec![vec![Value::Int64(i64::MAX)]]
        );
        assert_eq!(
            query_rows(session.execute("SELECT x FROM visible").unwrap()),
            vec![vec![Value::Int64(i64::MAX)]]
        );
        session.execute("INSERT INTO t VALUES (1, -1)").unwrap();
        assert_eq!(
            query_rows(session.execute("SELECT total FROM totals").unwrap()),
            vec![vec![Value::Int64(i64::MAX - 1)]]
        );
    }

    let mut session = dir.session();
    assert_eq!(
        query_rows(session.execute("SELECT x FROM t ORDER BY x").unwrap()),
        vec![vec![Value::Int64(-1)], vec![Value::Int64(i64::MAX)]]
    );
}

#[test]
fn materialized_view_sum_accepts_a_commit_with_cancelling_integer_weights() {
    let dir = TestDir::new();
    let mut session = dir.session();
    session
        .execute_batch(
            "CREATE TABLE t (g INT, x BIGINT);
             INSERT INTO t VALUES (1, -9223372036854775803);
             CREATE MATERIALIZED VIEW totals AS SELECT g, SUM(x) AS total FROM t GROUP BY g;
             INSERT INTO t VALUES (1, -10), (1, 30);",
        )
        .unwrap();
    assert_eq!(
        query_rows(session.execute("SELECT total FROM totals").unwrap()),
        vec![vec![Value::Int64(i64::MIN + 25)]]
    );
}

/// P6D.7 Gate: Comprehensive SQL CDC DDL & inspection coverage — `ALTER DATABASE SET/RESET CDC`,
/// `CAPTURE AUTO|ALL TABLES|TABLES (...)`, `ALTER TABLE ENABLE/DISABLE CDC`, per-table and
/// per-view `SET/RESET CDC RETENTION` (with `DEFAULT` clearing), `SHOW CDC CONFIG`,
/// `SHOW CDC OBJECTS`, quoted/mixed-case identifiers, validation errors, transaction rejection,
/// `EXPLAIN`, `execute_stream`, `DROP TABLE` / `DROP MATERIALIZED VIEW` cleanup, and reopen
/// persistence.
#[test]
fn phase6d_sql_cdc_ddl_retention_and_inspection() {
    use fdb::{CdcCaptureMode, CdcRecordingScope};

    let dir = TestDir::new();
    {
        let mut s = dir.session();
        s.execute_batch(
            r#"CREATE TABLE "MixedCase" (id BIGINT NOT NULL);
               CREATE TABLE plain (id BIGINT NOT NULL);
               CREATE MATERIALIZED VIEW "MvCase" AS SELECT id FROM "MixedCase";"#,
        )
        .unwrap();

        // 1. `ALTER DATABASE SET CDC (...)` and `SHOW CDC CONFIG` (both execute & execute_stream).
        s.execute(
            "ALTER DATABASE SET CDC (segment_size_bytes = 8192, min_retention_secs = 30, max_retention_secs = 3600, max_retention_bytes = 1048576, view_min_retention_secs = 10, view_max_retention_secs = 7200, view_max_retention_bytes = 2097152, sync_on_append = true)",
        )
        .unwrap();
        let cfg_rows = query_rows(s.execute("SHOW CDC CONFIG").unwrap());
        let get_setting = |rows: &[Vec<Value>], key: &str| -> String {
            rows.iter()
                .find_map(|r| match (&r[0], &r[1]) {
                    (Value::VarChar(k), Value::VarChar(v)) if k == key => Some(v.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("missing setting {key} in {rows:?}"))
        };
        assert_eq!(get_setting(&cfg_rows, "capture"), "AUTO");
        assert_eq!(get_setting(&cfg_rows, "segment_size_bytes"), "8192");
        assert_eq!(get_setting(&cfg_rows, "min_retention_secs"), "30");
        assert_eq!(get_setting(&cfg_rows, "max_retention_secs"), "3600");
        assert_eq!(get_setting(&cfg_rows, "sync_on_append"), "true");

        // `execute_stream` supports both `SHOW CDC CONFIG` and `SHOW CDC OBJECTS`.
        let mut stream_cfg_rows = 0usize;
        let mut stream = s.execute_stream("SHOW CDC CONFIG").unwrap();
        while let Some(batch) = stream.next_batch() {
            stream_cfg_rows += batch.unwrap().num_rows();
        }
        assert_eq!(stream_cfg_rows, cfg_rows.len());

        // `EXPLAIN` works for all CDC DDL and SHOW statements.
        for stmt in [
            "EXPLAIN ALTER DATABASE SET CDC (segment_size_bytes = 8192)",
            "EXPLAIN ALTER TABLE plain ENABLE CDC",
            "EXPLAIN ALTER TABLE plain SET CDC RETENTION (max_retention_secs = 60)",
            r#"EXPLAIN ALTER MATERIALIZED VIEW "MvCase" SET CDC RETENTION (max_retention_secs = 60)"#,
            "EXPLAIN SHOW CDC CONFIG",
            "EXPLAIN SHOW CDC OBJECTS",
        ] {
            let rows = query_rows(s.execute(stmt).unwrap());
            assert!(!rows.is_empty(), "{stmt} must produce EXPLAIN output");
        }

        // 2. Quoted/mixed-case identifiers, ENABLE/DISABLE CDC, CAPTURE modes.
        s.execute("ALTER TABLE plain ENABLE CDC").unwrap();
        assert_eq!(
            s.db().cdc_config().capture,
            CdcCaptureMode::Tables(vec![s.db().table_id("plain").unwrap()])
        );
        s.execute(r#"ALTER DATABASE SET CDC CAPTURE TABLES ("MixedCase", plain)"#)
            .unwrap();
        s.execute("ALTER DATABASE SET CDC CAPTURE ALL TABLES")
            .unwrap();
        assert_eq!(s.db().cdc_config().capture, CdcCaptureMode::AllTables);

        // `DISABLE CDC` under `ALL TABLES` must be rejected with `Error::SqlPlan`.
        assert!(matches!(
            s.execute("ALTER TABLE plain DISABLE CDC"),
            Err(Error::SqlPlan(_))
        ));

        s.execute("ALTER DATABASE SET CDC CAPTURE TABLES (plain)")
            .unwrap();
        s.execute("ALTER TABLE plain DISABLE CDC").unwrap();
        // Removing the last explicit table normalizes back to `Auto`.
        assert_eq!(s.db().cdc_config().capture, CdcCaptureMode::Auto);

        // 3. Per-table and per-view retention with `DEFAULT` clearing & cross-default validation.
        s.execute(
            r#"ALTER TABLE "MixedCase" SET CDC RETENTION (min_retention_secs = 60, max_retention_secs = 7200, max_retention_bytes = 524288)"#,
        )
        .unwrap();
        // Clearing one field via `DEFAULT` keeps the other overrides intact.
        s.execute(r#"ALTER TABLE "MixedCase" SET CDC RETENTION (min_retention_secs = DEFAULT)"#)
            .unwrap();
        let mixed_id = s.db().table_id("MixedCase").unwrap();
        let ov = s.db().cdc_config().table_retention[&mixed_id];
        assert_eq!(ov.min_retention_secs, None);
        assert_eq!(ov.max_retention_secs, Some(7200));
        assert_eq!(ov.max_retention_bytes, Some(524288));

        // Cross-default `min > max` (DB default `max_retention_secs = 3600`, table override `min = 5000`) fails!
        assert!(matches!(
            s.execute("ALTER TABLE plain SET CDC RETENTION (min_retention_secs = 5000)"),
            Err(Error::InvalidConfig(_))
        ));

        s.execute(
            r#"ALTER MATERIALIZED VIEW "MvCase" SET CDC RETENTION (min_retention_secs = 120, max_retention_secs = 14400)"#,
        )
        .unwrap();

        // 4. `SHOW CDC OBJECTS` returns rows for both base tables and materialized views.
        let obj_rows = query_rows(s.execute("SHOW CDC OBJECTS").unwrap());
        assert_eq!(obj_rows.len(), 3, "2 tables + 1 view: {obj_rows:?}");
        let mut stream_obj_rows = 0usize;
        let mut obj_stream = s.execute_stream("SHOW CDC OBJECTS").unwrap();
        while let Some(batch) = obj_stream.next_batch() {
            stream_obj_rows += batch.unwrap().num_rows();
        }
        assert_eq!(stream_obj_rows, 3);

        // 5. Reject invalid keys, empty lists, duplicates, trailing tokens, and open transactions.
        for bad in [
            "ALTER DATABASE SET CDC ()",
            "ALTER DATABASE SET CDC (unknown_key = 1)",
            "ALTER DATABASE SET CDC (segment_size_bytes = 8192, segment_size_bytes = 8192)",
            "ALTER DATABASE SET CDC (segment_size_bytes = 100)",
            "ALTER DATABASE SET CDC CAPTURE TABLES ()",
            "ALTER DATABASE SET CDC CAPTURE TABLES (plain, plain)",
            "ALTER DATABASE SET CDC CAPTURE TABLES (does_not_exist)",
            "ALTER TABLE plain SET CDC RETENTION ()",
            "ALTER TABLE plain SET CDC RETENTION (max_retention_bytes = 0)",
            "ALTER MATERIALIZED VIEW nope SET CDC RETENTION (max_retention_secs = 60)",
            "SHOW CDC CONFIG extra_token",
        ] {
            assert!(s.execute(bad).is_err(), "expected failure for: {bad}");
        }

        s.execute("BEGIN").unwrap();
        for in_txn in [
            "ALTER DATABASE SET CDC (segment_size_bytes = 16384)",
            "ALTER DATABASE SET CDC CAPTURE AUTO",
            "ALTER DATABASE RESET CDC",
            "ALTER TABLE plain ENABLE CDC",
            "ALTER TABLE plain SET CDC RETENTION (max_retention_secs = 60)",
            r#"ALTER MATERIALIZED VIEW "MvCase" RESET CDC RETENTION"#,
        ] {
            assert!(
                s.execute(in_txn).is_err(),
                "CDC DDL inside explicit transaction must fail: {in_txn}"
            );
        }
        s.execute("ROLLBACK").unwrap();
    }

    // 6. Reopen persistence + cleanup on `DROP MATERIALIZED VIEW` / `DROP TABLE` + `RESET CDC`.
    {
        let mut s = dir.session();
        let mixed_id = s.db().table_id("MixedCase").unwrap();
        let mv_id = s.db().get_view("MvCase").unwrap().view_id();
        assert_eq!(s.db().cdc_config().segment_size_bytes, 8192);
        assert_eq!(s.db().cdc_config().max_retention_secs, 3600);
        assert_eq!(
            s.db()
                .cdc_config()
                .effective_table_retention(mixed_id)
                .max_retention_secs,
            7200
        );
        assert_eq!(
            s.db()
                .cdc_config()
                .effective_view_retention(mv_id)
                .max_retention_secs,
            14400
        );

        s.execute(r#"DROP MATERIALIZED VIEW "MvCase""#).unwrap();
        assert!(!s.db().cdc_config().view_retention.contains_key(&mv_id));
        assert_eq!(s.db().cdc_recording_scope(), CdcRecordingScope::None);

        s.execute(r#"DROP TABLE "MixedCase""#).unwrap();
        assert!(!s.db().cdc_config().table_retention.contains_key(&mixed_id));
        let remaining = query_rows(s.execute("SHOW CDC OBJECTS").unwrap());
        assert_eq!(remaining.len(), 1);

        s.execute("ALTER DATABASE RESET CDC").unwrap();
        assert_eq!(s.db().cdc_config(), fdb::CdcConfig::default());
    }
}

#[test]
fn g1_math_functions_and_greatest_least() {
    let dir = TestDir::new();
    let mut s = dir.session();

    s.execute("CREATE TABLE nums (id INT, x DOUBLE, n BIGINT, u UINT64)")
        .unwrap();
    s.execute(
        "INSERT INTO nums VALUES
            (1, 9.0, 1234, CAST(0 AS UINT64)),
            (2, -2.5, -1234, CAST(42 AS UINT64)),
            (3, NULL, NULL, NULL)",
    )
    .unwrap();

    // FN-1: scalar math functions on constants and columns.
    let rows = query_rows(
        s.execute(
            "SELECT
                POWER(2, 10),
                POW(9.0, 0.5),
                SQRT(81),
                CBRT(-27),
                ROUND(EXP(0), 6),
                ROUND(LN(EXP(2.0)), 6),
                LOG(1000.0),
                LOG10(1000.0),
                LOG2(1024),
                ROUND(LOG(2, 8), 6),
                FLOOR(2.7),
                FLOOR(-2.7),
                CEIL(2.1),
                CEILING(-2.1),
                ROUND(2.5),
                ROUND(-2.5),
                ROUND(1234, -2),
                ROUND(12.3456, 2),
                TRUNC(2.9),
                TRUNC(-2.9),
                TRUNC(1289, -2),
                TRUNC(12.3456, 2),
                SIGN(-5),
                SIGN(0),
                SIGN(7),
                MOD(17, 5),
                MOD(-9223372036854775807 - 1, -1),
                ROUND(DEGREES(PI()), 6),
                ROUND(RADIANS(180.0) - PI(), 9)",
        )
        .unwrap(),
    );
    assert_eq!(
        rows,
        vec![vec![
            Value::Float64(1024.0),
            Value::Float64(3.0),
            Value::Float64(9.0),
            Value::Float64(-3.0),
            Value::Float64(1.0),
            Value::Float64(2.0),
            Value::Float64(3.0),
            Value::Float64(3.0),
            Value::Float64(10.0),
            Value::Float64(3.0),
            Value::Float64(2.0),
            Value::Float64(-3.0),
            Value::Float64(3.0),
            Value::Float64(-2.0),
            Value::Float64(3.0),
            Value::Float64(-3.0),
            Value::Int64(1200),
            Value::Float64(12.35),
            Value::Float64(2.0),
            Value::Float64(-2.0),
            Value::Int64(1200),
            Value::Float64(12.34),
            Value::Int64(-1),
            Value::Int64(0),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(0),
            Value::Float64(180.0),
            Value::Float64(0.0),
        ]]
    );

    // Table evaluation including UINT64 SIGN, NULL propagation, and post-aggregate FLOOR/CEIL.
    let tbl_rows = query_rows(
        s.execute(
            "SELECT id, FLOOR(x), CEIL(x), SIGN(u), ROUND(n, -2), TRUNC(n, -2)
             FROM nums ORDER BY id",
        )
        .unwrap(),
    );
    assert_eq!(
        tbl_rows,
        vec![
            vec![
                Value::Int32(1),
                Value::Float64(9.0),
                Value::Float64(9.0),
                Value::UInt64(0),
                Value::Int64(1200),
                Value::Int64(1200),
            ],
            vec![
                Value::Int32(2),
                Value::Float64(-3.0),
                Value::Float64(-2.0),
                Value::UInt64(1),
                Value::Int64(-1200),
                Value::Int64(-1200),
            ],
            vec![
                Value::Int32(3),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ]
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT FLOOR(AVG(x)), CEIL(AVG(x)) FROM nums")
                .unwrap()
        ),
        vec![vec![Value::Float64(3.0), Value::Float64(4.0)]]
    );

    // Domain errors and unsupported forms.
    for bad in [
        "SELECT SQRT(-1)",
        "SELECT LN(0)",
        "SELECT LN(-2)",
        "SELECT LOG(0)",
        "SELECT LOG10(-1)",
        "SELECT LOG2(0)",
        "SELECT LOG(1, 10)",
        "SELECT LOG(-2, 8)",
        "SELECT LOG(2, 0)",
        "SELECT MOD(5, 0)",
        "SELECT POWER(-2.0, 0.5)",
        "SELECT POWER(0.0, -1.0)",
        "SELECT FLOOR(x TO DAY) FROM nums",
        "SELECT GREATEST()",
        "SELECT LEAST()",
        "SELECT GREATEST(1, 'a')",
    ] {
        assert!(s.execute(bad).is_err(), "expected error for: {bad}");
    }

    // FN-2: GREATEST / LEAST ignore NULLs, return NULL iff all args are NULL, use CASE/COALESCE
    // lossless type unification (INT32+FLOAT64 -> FLOAT64, INT64+INT32 -> INT64, strings -> VARCHAR).
    let gl_rows = query_rows(
        s.execute(
            "SELECT
                GREATEST(NULL, CAST(1 AS INT32), 2.5, CAST(-3 AS INT32)),
                LEAST(NULL, CAST(1 AS INT32), 2.5, CAST(-3 AS INT32)),
                GREATEST(NULL, 1, CAST(10 AS INT32), -3),
                LEAST(NULL, 1, CAST(10 AS INT32), -3),
                GREATEST(NULL, NULL),
                LEAST(NULL, NULL),
                GREATEST('apple', NULL, 'zebra', 'mango'),
                LEAST('apple', NULL, 'zebra', 'mango')",
        )
        .unwrap(),
    );
    assert_eq!(
        gl_rows,
        vec![vec![
            Value::Float64(2.5),
            Value::Float64(-3.0),
            Value::Int64(10),
            Value::Int64(-3),
            Value::Null,
            Value::Null,
            Value::VarChar("zebra".into()),
            Value::VarChar("apple".into()),
        ]]
    );
}

#[test]
fn g1_aggregate_filter_and_arg_min_max() {
    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 4,
                    target_batch_size: 16,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute(
        "CREATE TABLE ev (
            g INT NOT NULL,
            k INT,
            v VARCHAR,
            x INT NOT NULL
        )",
    )
    .unwrap();
    s.execute(
        "INSERT INTO ev VALUES
            (1, 10, 'b', 2),
            (1, 10, 'a', 0),
            (1, 10, NULL, 4),
            (1, NULL, 'z', 5),
            (1, 20, 'd', 2),
            (1, 20, 'c', 2),
            (2, 5, 'only', 0),
            (3, NULL, 'no_key', 1)",
    )
    .unwrap();

    // AGG-1: FILTER (WHERE ...) grouped + ungrouped, empty filtered sets, COUNT(DISTINCT),
    // short-circuiting error avoidance (10 / x skipped when x = 0), and COUNT(NOT NULL col) FILTER.
    let filter_rows = query_rows(
        s.execute(
            "SELECT
                g,
                COUNT(*) FILTER (WHERE x > 0),
                COUNT(x) FILTER (WHERE x > 0),
                COUNT(DISTINCT k) FILTER (WHERE x > 0),
                SUM(10 / x) FILTER (WHERE x > 0),
                MIN(v) FILTER (WHERE x > 100)
             FROM ev
             GROUP BY g
             ORDER BY g",
        )
        .unwrap(),
    );
    assert_eq!(
        filter_rows,
        vec![
            vec![
                Value::Int32(1),
                Value::Int64(5),
                Value::Int64(5),
                Value::Int64(2),
                Value::Int64(5 + 2 + 2 + 5 + 5),
                Value::Null,
            ],
            vec![
                Value::Int32(2),
                Value::Int64(0),
                Value::Int64(0),
                Value::Int64(0),
                Value::Null,
                Value::Null,
            ],
            vec![
                Value::Int32(3),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(10),
                Value::Null,
            ],
        ]
    );

    // Ungrouped empty match: COUNT -> 0, SUM -> NULL.
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT
                    COUNT(*) FILTER (WHERE g > 99),
                    SUM(x) FILTER (WHERE g > 99)
                 FROM ev",
            )
            .unwrap()
        ),
        vec![vec![Value::Int64(0), Value::Null]]
    );

    // AGG-2: ARG_MIN / ARG_MAX / MIN_BY / MAX_BY deterministic smallest-arg (NULL last) tie-breaking.
    let arg_rows = query_rows(
        s.execute(
            "SELECT
                g,
                ARG_MIN(v, k),
                MIN_BY(v, k),
                ARG_MAX(v, k),
                MAX_BY(v, k),
                ARG_MIN(v, k) FILTER (WHERE v IS NOT NULL AND v <> 'a')
             FROM ev
             GROUP BY g
             ORDER BY g",
        )
        .unwrap(),
    );
    assert_eq!(
        arg_rows,
        vec![
            vec![
                Value::Int32(1),
                Value::VarChar("a".into()),
                Value::VarChar("a".into()),
                Value::VarChar("c".into()),
                Value::VarChar("c".into()),
                Value::VarChar("b".into()),
            ],
            vec![
                Value::Int32(2),
                Value::VarChar("only".into()),
                Value::VarChar("only".into()),
                Value::VarChar("only".into()),
                Value::VarChar("only".into()),
                Value::VarChar("only".into()),
            ],
            vec![
                Value::Int32(3),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ]
    );

    // NULL arg wins only when no non-NULL arg shares the extreme key.
    s.execute("CREATE TABLE ties (g INT, k INT, a VARCHAR)")
        .unwrap();
    s.execute(
        "INSERT INTO ties VALUES (1, 5, NULL), (1, 10, 'hi'), (2, 5, NULL), (2, 5, 'non_null')",
    )
    .unwrap();
    assert_eq!(
        query_rows(
            s.execute("SELECT g, ARG_MIN(a, k) FROM ties GROUP BY g ORDER BY g")
                .unwrap()
        ),
        vec![
            vec![Value::Int32(1), Value::Null],
            vec![Value::Int32(2), Value::VarChar("non_null".into())],
        ]
    );

    // Parallel (worker_threads=4) & forced-spill parity on larger grouped ARG_MIN/ARG_MAX with ties.
    s.execute("CREATE TABLE big_arg (g BIGINT, k BIGINT, payload VARCHAR)")
        .unwrap();
    let tid = db.table_id("big_arg").unwrap();
    let mut tx = db.begin_txn();
    for g in 0..80i64 {
        for j in 0..20i64 {
            // Ties on k = j % 5; payload ordered lexicographically so smallest tie is deterministic.
            let k = j % 5;
            let payload = format!("p_{:02}_{}", j, "x".repeat(64));
            tx.insert(
                tid,
                vec![Value::Int64(g), Value::Int64(k), Value::VarChar(payload)],
            )
            .unwrap();
        }
    }
    tx.commit().unwrap();

    let spill_sql =
        "SELECT g, ARG_MIN(payload, k), ARG_MAX(payload, k) FROM big_arg GROUP BY g ORDER BY g";
    s.execute("SET worker_threads = 1").unwrap();
    let serial = query_rows(s.execute(spill_sql).unwrap());
    s.execute("SET worker_threads = 4").unwrap();
    let parallel = query_rows(s.execute(spill_sql).unwrap());
    s.execute("SET worker_threads = 2").unwrap();
    s.execute("SET statement_memory_limit_bytes = 65536")
        .unwrap();
    let spilled = query_rows(s.execute(spill_sql).unwrap());
    assert_eq!(serial, parallel);
    assert_eq!(serial, spilled);
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);

    // Invalid FILTER / ARG_MIN forms & DBSP view rejections.
    for bad in [
        "SELECT COUNT(*) FILTER (WHERE SUM(x) > 0) FROM ev",
        "SELECT SUM(x) FILTER (WHERE x > 0) OVER () FROM ev",
        "SELECT ARG_MIN(DISTINCT v, k) FROM ev",
        "SELECT ARG_MIN(v) FROM ev",
    ] {
        assert!(s.execute(bad).is_err(), "expected error for: {bad}");
    }
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW mv_f AS SELECT g, COUNT(*) FILTER (WHERE x > 0) FROM ev GROUP BY g"),
        Err(Error::ViewNotIncremental(_))
    ));
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW mv_a AS SELECT g, ARG_MIN(v, k) FROM ev GROUP BY g"),
        Err(Error::ViewNotIncremental(_))
    ));
}

#[test]
fn g1_session_settings_set_show_reset_and_enforcement() {
    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 4,
                    memory_limit_bytes: 8 * 1024 * 1024,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    // SHOW ALL returns sorted (name, value, description).
    let all = query_rows(s.execute("SHOW ALL").unwrap());
    let names: Vec<String> = all
        .iter()
        .map(|r| match &r[0] {
            Value::VarChar(n) => n.clone(),
            other => panic!("expected varchar name, got {other:?}"),
        })
        .collect();
    assert_eq!(
        names,
        vec![
            "max_recursion_rounds",
            "max_recursion_rows",
            "random_seed",
            "statement_memory_limit_bytes",
            "worker_threads",
        ]
    );
    assert_eq!(
        query_rows(s.execute("SHOW worker_threads").unwrap()),
        vec![vec![
            Value::VarChar("worker_threads".into()),
            Value::VarChar("4".into()),
        ]]
    );

    // SET / SET SESSION / TO / = / DEFAULT / RESET / RESET ALL + Rust API.
    s.execute("SET worker_threads = 2").unwrap();
    assert_eq!(s.setting("worker_threads").unwrap(), Value::Int64(2));
    s.execute("SET SESSION max_recursion_rounds TO 25").unwrap();
    assert_eq!(s.setting("max_recursion_rounds").unwrap(), Value::Int64(25));
    s.set_setting("random_seed", Value::Float64(0.5)).unwrap();
    assert_eq!(s.setting("random_seed").unwrap(), Value::Float64(0.5));
    s.execute("SET worker_threads = DEFAULT").unwrap();
    assert_eq!(s.setting("worker_threads").unwrap(), Value::Int64(4));
    s.execute("RESET random_seed").unwrap();
    assert_eq!(s.setting("random_seed").unwrap(), Value::Null);
    s.execute("RESET ALL").unwrap();
    assert_eq!(
        s.setting("max_recursion_rounds").unwrap(),
        Value::Int64(10_000)
    );

    // SET LOCAL reverts on BOTH COMMIT and ROLLBACK; outside explicit txn it validates then no-ops.
    s.execute("SET LOCAL worker_threads = 1").unwrap();
    assert_eq!(s.setting("worker_threads").unwrap(), Value::Int64(4));
    assert!(s.execute("SET LOCAL worker_threads = 999").is_err());

    s.execute("BEGIN").unwrap();
    s.execute("SET LOCAL worker_threads = 1").unwrap();
    s.execute("SET max_recursion_rounds = 42").unwrap();
    assert_eq!(s.setting("worker_threads").unwrap(), Value::Int64(1));
    assert_eq!(s.setting("max_recursion_rounds").unwrap(), Value::Int64(42));
    s.execute("COMMIT").unwrap();
    assert_eq!(s.setting("worker_threads").unwrap(), Value::Int64(4));
    assert_eq!(s.setting("max_recursion_rounds").unwrap(), Value::Int64(42));

    s.execute("BEGIN").unwrap();
    s.execute("SET LOCAL worker_threads = 2").unwrap();
    assert_eq!(s.setting("worker_threads").unwrap(), Value::Int64(2));
    s.execute("ROLLBACK").unwrap();
    assert_eq!(s.setting("worker_threads").unwrap(), Value::Int64(4));

    // 0 means unlimited for max_recursion_rows.
    s.execute("SET max_recursion_rows = 0").unwrap();
    assert_eq!(s.setting("max_recursion_rows").unwrap(), Value::Int64(0));

    // Validation rejections.
    for bad in [
        "SET unknown_knob = 1",
        "SHOW unknown_knob",
        "RESET unknown_knob",
        "SET worker_threads = 0",
        "SET worker_threads = 5",
        "SET max_recursion_rounds = 0",
        "SET max_recursion_rows = -1",
        "SET statement_memory_limit_bytes = 1024",
        "SET statement_memory_limit_bytes = 999999999",
        "SET random_seed = 1.5",
        "SET random_seed = -1.5",
    ] {
        assert!(s.execute(bad).is_err(), "expected failure for: {bad}");
    }

    // Dynamic enforcement of max_recursion_rounds & max_recursion_rows on a PreparedStatement!
    let rec_stmt = s
        .prepare(
            "WITH RECURSIVE cnt(n) AS (
                 SELECT 1
                 UNION ALL
                 SELECT n + 1 FROM cnt WHERE n < 10
             )
             SELECT COUNT(*) FROM cnt",
        )
        .unwrap();
    s.execute("SET max_recursion_rounds = 3").unwrap();
    assert!(matches!(
        s.execute_prepared(&rec_stmt, &[]),
        Err(Error::RecursionLimitExceeded { .. })
    ));
    s.execute("SET max_recursion_rounds = 100").unwrap();
    s.execute("SET max_recursion_rows = 5").unwrap();
    assert!(matches!(
        s.execute_prepared(&rec_stmt, &[]),
        Err(Error::RecursionLimitExceeded {
            kind: fdb::RecursionLimitKind::Rows,
            ..
        })
    ));
    s.execute("RESET ALL").unwrap();
    assert_eq!(
        query_rows(s.execute_prepared(&rec_stmt, &[]).unwrap()),
        vec![vec![Value::Int64(10)]]
    );
    assert_eq!(db.memory_manager().used_bytes(), 0);
}

#[test]
fn g1_permanent_ctas_truncate_and_multi_table_dml() {
    let dir = TestDir::new();
    {
        let mut s = dir.session();
        s.execute("CREATE TABLE src (id BIGINT PRIMARY KEY, grp INT NOT NULL, val BIGINT)")
            .unwrap();
        s.execute("CREATE INDEX src_grp_idx ON src (grp)").unwrap();
        s.execute("INSERT INTO src VALUES (1, 10, 100), (2, 10, 200), (3, 20, 300)")
            .unwrap();

        // SES-3: permanent CTAS with bare aliases, WITH NO DATA, IF NOT EXISTS short-circuit.
        s.execute("CREATE TABLE ctas_a (k, doubled) AS SELECT id, val * 2 FROM src ORDER BY id")
            .unwrap();
        assert_eq!(
            query_rows(
                s.execute("SELECT k, doubled FROM ctas_a ORDER BY k")
                    .unwrap()
            ),
            vec![
                vec![Value::Int64(1), Value::Int64(200)],
                vec![Value::Int64(2), Value::Int64(400)],
                vec![Value::Int64(3), Value::Int64(600)],
            ]
        );
        s.execute("CREATE TABLE ctas_empty (x, y) AS SELECT id, val FROM src WITH NO DATA")
            .unwrap();
        assert_eq!(
            query_rows(s.execute("SELECT COUNT(*) FROM ctas_empty").unwrap()),
            vec![vec![Value::Int64(0)]]
        );
        // IF NOT EXISTS must not even run the query (1/0 would fail if executed).
        s.execute("CREATE TABLE IF NOT EXISTS ctas_a AS SELECT 1 / 0 AS boom")
            .unwrap();

        // CTAS rejections: untyped NULL, TEMP (deferred to G4), explicit txn, failing query leaves no table.
        assert!(
            s.execute("CREATE TABLE bad_null AS SELECT NULL AS x")
                .is_err()
        );
        assert!(
            s.execute("CREATE TEMP TABLE tmp_ctas AS SELECT id FROM src")
                .is_err()
        );
        assert!(
            s.execute("CREATE TABLE bad_div AS SELECT 1 / (id - 1) AS x FROM src")
                .is_err()
        );
        assert!(s.db().table_id("bad_div").is_err());
        s.execute("BEGIN").unwrap();
        assert!(
            s.execute("CREATE TABLE bad_in_txn AS SELECT id FROM src")
                .is_err()
        );
        s.execute("ROLLBACK").unwrap();

        // SES-5: UPDATE ... FROM (join, self-join Halloween protection + post-update RETURNING, multi-match rollback).
        s.execute("CREATE TABLE delta (id BIGINT, add_v BIGINT)")
            .unwrap();
        s.execute("INSERT INTO delta VALUES (1, 5), (3, 15)")
            .unwrap();
        let ret = query_rows(
            s.execute(
                "UPDATE src AS t
                 SET val = t.val + d.add_v
                 FROM delta AS d
                 WHERE t.id = d.id
                 RETURNING t.id, t.val, d.add_v",
            )
            .unwrap(),
        );
        assert_eq!(
            ret,
            vec![
                vec![Value::Int64(1), Value::Int64(105), Value::Int64(5)],
                vec![Value::Int64(3), Value::Int64(315), Value::Int64(15)],
            ]
        );

        // Self-join UPDATE ... FROM (Halloween protection + post-update target in RETURNING).
        let self_ret = query_rows(
            s.execute(
                "UPDATE src AS a
                 SET val = a.val + b.val
                 FROM src AS b
                 WHERE b.id = a.id + 1
                 RETURNING a.id, a.val, b.val",
            )
            .unwrap(),
        );
        assert_eq!(
            self_ret,
            vec![
                vec![Value::Int64(1), Value::Int64(305), Value::Int64(200)],
                vec![Value::Int64(2), Value::Int64(515), Value::Int64(315)],
            ]
        );

        // Multi-match determinism error must roll back the statement atomically!
        s.execute("INSERT INTO delta VALUES (1, 999)").unwrap();
        let before = query_rows(s.execute("SELECT id, val FROM src ORDER BY id").unwrap());
        let err = s
            .execute("UPDATE src SET val = src.val + d.add_v FROM delta d WHERE src.id = d.id")
            .unwrap_err();
        assert!(
            matches!(&err, Error::SqlExec(msg) if msg.contains("matched a target row more than once")),
            "expected multi-match SqlExec error, got {err:?}"
        );
        assert_eq!(
            query_rows(s.execute("SELECT id, val FROM src ORDER BY id").unwrap()),
            before
        );

        // SES-5: DELETE ... USING deduplicates target rows even when multiple source rows match.
        let del_ret = query_rows(
            s.execute("DELETE FROM src USING delta d WHERE src.id = d.id RETURNING src.id")
                .unwrap(),
        );
        assert_eq!(del_ret, vec![vec![Value::Int64(1)], vec![Value::Int64(3)]]);
        assert_eq!(
            query_rows(s.execute("SELECT id, val FROM src ORDER BY id").unwrap()),
            vec![vec![Value::Int64(2), Value::Int64(515)]]
        );

        // SES-4: TRUNCATE on unwatched table resets _row_id to 1 and clears indexes.
        s.execute("TRUNCATE TABLE src, delta").unwrap();
        assert_eq!(
            query_rows(s.execute("SELECT COUNT(*) FROM src").unwrap()),
            vec![vec![Value::Int64(0)]]
        );
        assert_eq!(
            query_rows(
                s.execute("SELECT COUNT(*) FROM src WHERE grp = 10")
                    .unwrap()
            ),
            vec![vec![Value::Int64(0)]]
        );
        assert_eq!(
            query_rows(s.execute("SELECT COUNT(*) FROM delta").unwrap()),
            vec![vec![Value::Int64(0)]]
        );
        let reinserted = query_rows(
            s.execute("INSERT INTO src VALUES (1, 10, 77) RETURNING _row_id, id, val")
                .unwrap(),
        );
        assert_eq!(
            reinserted,
            vec![vec![Value::UInt64(1), Value::Int64(1), Value::Int64(77)]]
        );

        // SES-4: TRUNCATE on watched table (with REFRESH SYNC view & CDC) retracts all rows cleanly.
        s.execute(
            "CREATE MATERIALIZED VIEW mv_src AS SELECT grp, SUM(val) AS s FROM src GROUP BY grp",
        )
        .unwrap();
        assert_eq!(
            query_rows(s.execute("SELECT grp, s FROM mv_src").unwrap()),
            vec![vec![Value::Int32(10), Value::Int64(77)]]
        );
        // Reject TRUNCATE on view and inside explicit txn.
        assert!(s.execute("TRUNCATE mv_src").is_err());
        s.execute("BEGIN").unwrap();
        assert!(s.execute("TRUNCATE src").is_err());
        s.execute("ROLLBACK").unwrap();

        s.execute("TRUNCATE TABLE src").unwrap();
        assert_eq!(
            query_rows(s.execute("SELECT COUNT(*) FROM src").unwrap()),
            vec![vec![Value::Int64(0)]]
        );
        assert_eq!(
            query_rows(s.execute("SELECT COUNT(*) FROM mv_src").unwrap()),
            vec![vec![Value::Int64(0)]]
        );
        s.execute("INSERT INTO src VALUES (9, 20, 50)").unwrap();
        assert_eq!(
            query_rows(s.execute("SELECT grp, s FROM mv_src").unwrap()),
            vec![vec![Value::Int32(20), Value::Int64(50)]]
        );
    }

    // Reopen durability check for permanent CTAS and TRUNCATE.
    {
        let mut s = dir.session();
        assert_eq!(
            query_rows(
                s.execute("SELECT k, doubled FROM ctas_a ORDER BY k")
                    .unwrap()
            ),
            vec![
                vec![Value::Int64(1), Value::Int64(200)],
                vec![Value::Int64(2), Value::Int64(400)],
                vec![Value::Int64(3), Value::Int64(600)],
            ]
        );
        assert_eq!(
            query_rows(s.execute("SELECT id, val FROM src").unwrap()),
            vec![vec![Value::Int64(9), Value::Int64(50)]]
        );
        assert_eq!(
            query_rows(s.execute("SELECT grp, s FROM mv_src").unwrap()),
            vec![vec![Value::Int32(20), Value::Int64(50)]]
        );
    }
}
