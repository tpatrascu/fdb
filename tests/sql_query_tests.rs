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

    // Invalid FILTER / ARG_MIN forms and valid incremental views.
    for bad in [
        "SELECT COUNT(*) FILTER (WHERE SUM(x) > 0) FROM ev",
        "SELECT RANK() FILTER (WHERE x > 0) OVER (ORDER BY x) FROM ev",
        "SELECT ARG_MIN(DISTINCT v, k) FROM ev",
        "SELECT ARG_MIN(v) FROM ev",
    ] {
        assert!(s.execute(bad).is_err(), "expected error for: {bad}");
    }
    s.execute("CREATE MATERIALIZED VIEW mv_f AS SELECT g, COUNT(*) FILTER (WHERE x > 0) FROM ev GROUP BY g").unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_f").unwrap();
    s.execute("CREATE MATERIALIZED VIEW mv_a AS SELECT g, ARG_MIN(v, k) FROM ev GROUP BY g")
        .unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_a").unwrap();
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
            "multiway_join",
            "random_seed",
            "recursive_lazy_build_threshold",
            "statement_memory_limit_bytes",
            "worker_threads",
        ]
    );
    assert_eq!(
        s.setting("recursive_lazy_build_threshold").unwrap(),
        Value::Float64(0.05)
    );
    s.execute("SET recursive_lazy_build_threshold = 1").unwrap();
    assert_eq!(
        s.setting("recursive_lazy_build_threshold").unwrap(),
        Value::Float64(1.0)
    );
    s.execute("RESET recursive_lazy_build_threshold").unwrap();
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
        "SET recursive_lazy_build_threshold = -0.1",
        "SET recursive_lazy_build_threshold = 1.5",
        "SET recursive_lazy_build_threshold = NULL",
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

        // Both CTAS forms reject untyped NULL and leave no table on query failure.
        assert!(
            s.execute("CREATE TABLE bad_null AS SELECT NULL AS x")
                .is_err()
        );
        assert!(
            s.execute("CREATE TEMP TABLE bad_null AS SELECT NULL AS x")
                .is_err()
        );
        s.execute("CREATE TEMP TABLE tmp_ctas AS SELECT id FROM src")
            .unwrap();
        assert_eq!(
            query_rows(s.execute("SELECT id FROM tmp_ctas ORDER BY id").unwrap()),
            vec![
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)]
            ]
        );
        assert!(s.db().table_id("tmp_ctas").is_err());
        s.execute("DROP TABLE tmp_ctas").unwrap();
        assert!(
            s.execute("CREATE TEMP TABLE tmp_ctas AS SELECT 1 / (id - 1) AS x FROM src")
                .is_err()
        );
        assert!(s.execute("SELECT * FROM tmp_ctas").is_err());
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
        let mut self_ret = query_rows(
            s.execute(
                "UPDATE src AS a
                 SET val = a.val + b.val
                 FROM src AS b
                 WHERE b.id = a.id + 1
                 RETURNING a.id, a.val, b.val",
            )
            .unwrap(),
        );
        // The order depends on which side the join reads first.
        self_ret.sort_by_key(|row| format!("{row:?}"));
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

#[test]
fn arrays_literals_operators_quantified_3vl_and_spill_memory_accounting() {
    use fdb::ScalarType;
    use std::num::NonZeroU8;

    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 2,
                    target_batch_size: 16,
                    memory_limit_bytes: 256 * 1024,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    let i64_list = |vals: &[Option<i64>]| Value::List {
        elem: ScalarType::Int64,
        depth: NonZeroU8::new(1).unwrap(),
        values: vals
            .iter()
            .map(|o| o.map_or(Value::Null, Value::Int64))
            .collect(),
    };

    // 1. Constructors, casts, nested depths 1..=4, depth-5 rejection, persisted arrays.
    assert_eq!(
        query_rows(
            s.execute("SELECT ARRAY[1, 2, 3], ARRAY[]::BIGINT[]")
                .unwrap()
        ),
        vec![vec![i64_list(&[Some(1), Some(2), Some(3)]), i64_list(&[]),]]
    );
    assert!(s.execute("SELECT ARRAY[]").is_err());
    s.execute("CREATE TABLE saved_arr (a BIGINT[])").unwrap();

    // Depth 4 succeeds, depth 5 rejected.
    assert!(s.execute("SELECT ARRAY[ARRAY[ARRAY[ARRAY[1, 2]]]]").is_ok());
    assert!(
        s.execute("SELECT ARRAY[ARRAY[ARRAY[ARRAY[ARRAY[1]]]]]")
            .is_err()
    );
    assert!(s.execute("SELECT CAST('{}' AS BIGINT[][][][][])").is_err());

    // PG array string literal casts & List -> List casts.
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT '{1,2,NULL}'::BIGINT[], \
                        '{{1,2},{3,NULL}}'::BIGINT[][], \
                        CAST(ARRAY[1, 2] AS DOUBLE[])"
            )
            .unwrap()
        ),
        vec![vec![
            i64_list(&[Some(1), Some(2), None]),
            Value::List {
                elem: ScalarType::Int64,
                depth: NonZeroU8::new(2).unwrap(),
                values: vec![i64_list(&[Some(1), Some(2)]), i64_list(&[Some(3), None]),],
            },
            Value::List {
                elem: ScalarType::Float64,
                depth: NonZeroU8::new(1).unwrap(),
                values: vec![Value::Float64(1.0), Value::Float64(2.0)],
            },
        ]]
    );

    // 2. Operators: || overloading (concat, append, prepend, string), functions, subscript & slice.
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT ARRAY[1, 2] || ARRAY[3, 4], \
                        ARRAY[1, 2] || 3, \
                        0 || ARRAY[1, 2], \
                        ARRAY[1, 2] || NULL, \
                        CAST(NULL AS BIGINT[]) || 1, \
                        'ab' || 'cd', \
                        array_cat(ARRAY[1], ARRAY[2]), \
                        array_append(ARRAY[1], 2), \
                        array_prepend(0, ARRAY[1])"
            )
            .unwrap()
        ),
        vec![vec![
            i64_list(&[Some(1), Some(2), Some(3), Some(4)]),
            i64_list(&[Some(1), Some(2), Some(3)]),
            i64_list(&[Some(0), Some(1), Some(2)]),
            i64_list(&[Some(1), Some(2), None]),
            Value::Null,
            Value::VarChar("abcd".into()),
            i64_list(&[Some(1), Some(2)]),
            i64_list(&[Some(1), Some(2)]),
            i64_list(&[Some(0), Some(1)]),
        ]]
    );

    // Subscript (1-based, out-of-range NULL, chained 2-D) & slice (1-based inclusive clamped).
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT (ARRAY[10, 20, 30])[2], \
                        (ARRAY[10, 20, 30])[0], \
                        (ARRAY[10, 20, 30])[4], \
                        (ARRAY[ARRAY[1, 2], ARRAY[3, 4]])[2][1], \
                        (ARRAY[10, 20, 30, 40])[2:3], \
                        (ARRAY[10, 20, 30])[0:10], \
                        (ARRAY[10, 20, 30])[3:2]"
            )
            .unwrap()
        ),
        vec![vec![
            Value::Int64(20),
            Value::Null,
            Value::Null,
            Value::Int64(3),
            i64_list(&[Some(20), Some(30)]),
            i64_list(&[Some(10), Some(20), Some(30)]),
            i64_list(&[]),
        ]]
    );

    // Cardinality, array_length, array_position, array_contains, @>, <@, &&.
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT cardinality(ARRAY[1, 2, 3]), \
                        cardinality(ARRAY[]::BIGINT[]), \
                        cardinality(ARRAY[ARRAY[1, 2], ARRAY[3]]), \
                        array_length(ARRAY[1, 2, 3], 1), \
                        array_length(ARRAY[]::BIGINT[], 1), \
                        array_length(ARRAY[ARRAY[1, 2], ARRAY[3, 4]], 2), \
                        array_position(ARRAY[10, NULL, 20], 20), \
                        array_position(ARRAY[10, NULL, 20], NULL), \
                        array_contains(ARRAY[10, 20], 20), \
                        ARRAY[1, 2, 3] @> ARRAY[3, 1], \
                        ARRAY[1, 2] <@ ARRAY[1, 2, 3], \
                        ARRAY[1, 2] && ARRAY[2, 9], \
                        ARRAY[1, 2] && ARRAY[8, 9]"
            )
            .unwrap()
        ),
        vec![vec![
            Value::Int64(3),
            Value::Int64(0),
            Value::Int64(3),
            Value::Int64(3),
            Value::Null,
            Value::Int64(2),
            Value::Int64(3),
            Value::Int64(2),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(false),
        ]]
    );

    // 3. Array comparisons & full ANY/ALL 3VL truth table.
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT ARRAY[1, NULL] = ARRAY[1, NULL], \
                        ARRAY[1] < ARRAY[1, 0], \
                        ARRAY[1, 2] < ARRAY[1, NULL], \
                        1 = ANY (ARRAY[]::BIGINT[]), \
                        1 <> ALL (ARRAY[]::BIGINT[]), \
                        NULL = ANY (ARRAY[]::BIGINT[]), \
                        NULL <> ALL (ARRAY[]::BIGINT[]), \
                        2 = ANY (ARRAY[1, NULL, 2]), \
                        3 = ANY (ARRAY[1, NULL, 2]), \
                        2 <> ALL (ARRAY[1, NULL, 2]), \
                        3 <> ALL (ARRAY[1, NULL, 2]), \
                        3 <> ALL (ARRAY[1, 2])"
            )
            .unwrap()
        ),
        vec![vec![
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(true),
            Value::Bool(true),
            Value::Null,
            Value::Bool(false),
            Value::Null,
            Value::Bool(true),
        ]]
    );

    // 4. GROUP BY, DISTINCT, ORDER BY, JOIN (cross-numeric), and forced-spill memory leak check.
    s.execute("CREATE TABLE nums (k BIGINT PRIMARY KEY, g BIGINT, v BIGINT)")
        .unwrap();
    for i in 1..=200i64 {
        s.execute(&format!(
            "INSERT INTO nums VALUES ({i}, {}, {})",
            i % 25,
            i % 7
        ))
        .unwrap();
    }
    let grouped = query_rows(
        s.execute(
            "WITH arrs AS ( \
                SELECT k, ARRAY[g, v, g + v, k % 5] AS p FROM nums \
             ) \
             SELECT p, COUNT(*) AS cnt \
             FROM arrs \
             GROUP BY p \
             ORDER BY p ASC \
             LIMIT 5",
        )
        .unwrap(),
    );
    assert_eq!(grouped.len(), 5);

    // Hash join on array keys with numeric unification (`BIGINT[]` = `DOUBLE[]`).
    let joined = query_rows(
        s.execute(
            "WITH a AS (SELECT k, ARRAY[k, k + 1] AS p FROM nums WHERE k <= 50), \
                  b AS (SELECT k, CAST(ARRAY[k, k + 1] AS DOUBLE[]) AS p FROM nums WHERE k <= 50) \
             SELECT COUNT(*) FROM a JOIN b ON a.p = b.p",
        )
        .unwrap(),
    );
    assert_eq!(joined, vec![vec![Value::Int64(50)]]);

    // Verify zero leaked memory or active spill files after array sort/group/join under tight cap!
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

#[test]
fn table_functions_and_lateral_joins_including_recursive_top_k() {
    use fdb::ScalarType;
    use std::num::NonZeroU8;

    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 2,
                    target_batch_size: 16,
                    memory_limit_bytes: 512 * 1024,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    // 1. generate_series: integer (asc, desc, step, empty, NULL, zero-step error, WITH ORDINALITY) + timestamp.
    assert_eq!(
        query_rows(
            s.execute("SELECT g FROM generate_series(1, 5) AS g")
                .unwrap()
        ),
        vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)],
            vec![Value::Int64(4)],
            vec![Value::Int64(5)],
        ]
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT x, pos FROM generate_series(10, 4, -3) WITH ORDINALITY AS g(x, pos)")
                .unwrap()
        ),
        vec![
            vec![Value::Int64(10), Value::Int64(1)],
            vec![Value::Int64(7), Value::Int64(2)],
            vec![Value::Int64(4), Value::Int64(3)],
        ]
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT g FROM generate_series(5, 1) AS g")
                .unwrap()
        ),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        query_rows(
            s.execute("SELECT g FROM generate_series(1, CAST(NULL AS BIGINT)) AS g")
                .unwrap()
        ),
        Vec::<Vec<Value>>::new()
    );
    assert!(
        s.execute("SELECT g FROM generate_series(1, 5, 0) AS g")
            .is_err()
    );
    let ts_rows = query_rows(
        s.execute(
            "SELECT t FROM generate_series( \
                TIMESTAMP '2025-01-01 00:00:00', \
                TIMESTAMP '2025-01-03 00:00:00', \
                INTERVAL '1' DAY \
             ) AS t",
        )
        .unwrap(),
    );
    assert_eq!(ts_rows.len(), 3);

    // 2. unnest: single array, multi-array zip-padding, nested 2-D array (peels 1 dim), WITH ORDINALITY.
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT a, b, pos FROM unnest(ARRAY[10, 20, 30], ARRAY['x', 'y']) \
                 WITH ORDINALITY AS u(a, b, pos)"
            )
            .unwrap()
        ),
        vec![
            vec![
                Value::Int64(10),
                Value::VarChar("x".into()),
                Value::Int64(1)
            ],
            vec![
                Value::Int64(20),
                Value::VarChar("y".into()),
                Value::Int64(2)
            ],
            vec![Value::Int64(30), Value::Null, Value::Int64(3)],
        ]
    );
    let i64_list = |vals: &[i64]| Value::List {
        elem: ScalarType::Int64,
        depth: NonZeroU8::new(1).unwrap(),
        values: vals.iter().copied().map(Value::Int64).collect(),
    };
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT r, pos FROM unnest(ARRAY[ARRAY[1, 2], ARRAY[3, 4]]) \
                 WITH ORDINALITY AS u(r, pos)"
            )
            .unwrap()
        ),
        vec![
            vec![i64_list(&[1, 2]), Value::Int64(1)],
            vec![i64_list(&[3, 4]), Value::Int64(2)],
        ]
    );

    // 3. Correlated implicit LATERAL unnest & generate_series + LEFT JOIN LATERAL.
    s.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, n BIGINT)")
        .unwrap();
    s.execute("INSERT INTO items VALUES (1, 2), (2, 0), (3, 3)")
        .unwrap();
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT i.id, g FROM items i, generate_series(1, i.n) AS g \
                 ORDER BY i.id, g"
            )
            .unwrap()
        ),
        vec![
            vec![Value::Int64(1), Value::Int64(1)],
            vec![Value::Int64(1), Value::Int64(2)],
            vec![Value::Int64(3), Value::Int64(1)],
            vec![Value::Int64(3), Value::Int64(2)],
            vec![Value::Int64(3), Value::Int64(3)],
        ]
    );
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT i.id, g FROM items i \
                 LEFT JOIN LATERAL generate_series(1, i.n) AS g ON TRUE \
                 ORDER BY i.id, g"
            )
            .unwrap()
        ),
        vec![
            vec![Value::Int64(1), Value::Int64(1)],
            vec![Value::Int64(1), Value::Int64(2)],
            vec![Value::Int64(2), Value::Null],
            vec![Value::Int64(3), Value::Int64(1)],
            vec![Value::Int64(3), Value::Int64(2)],
            vec![Value::Int64(3), Value::Int64(3)],
        ]
    );

    // Comma-join implicit lateral unnest over array column from CTE.
    assert_eq!(
        query_rows(
            s.execute(
                "WITH paths AS ( \
                    SELECT 1 AS pid, ARRAY[10, 20] AS path \
                    UNION ALL \
                    SELECT 2 AS pid, ARRAY[]::BIGINT[] AS path \
                    UNION ALL \
                    SELECT 3 AS pid, ARRAY[30] AS path \
                 ) \
                 SELECT p.pid, u.v, u.pos \
                 FROM paths p, unnest(p.path) WITH ORDINALITY AS u(v, pos) \
                 ORDER BY p.pid, u.pos"
            )
            .unwrap()
        ),
        vec![
            vec![Value::Int64(1), Value::Int64(10), Value::Int64(1)],
            vec![Value::Int64(1), Value::Int64(20), Value::Int64(2)],
            vec![Value::Int64(3), Value::Int64(30), Value::Int64(1)],
        ]
    );

    // 4. LATERAL derived table with ORDER BY ... LIMIT k (W13 top-k per vertex pattern!).
    s.execute("CREATE TABLE scores (u BIGINT, v BIGINT, w BIGINT)")
        .unwrap();
    s.execute(
        "INSERT INTO scores VALUES \
         (1, 10, 50), (1, 20, 90), (1, 30, 70), \
         (2, 40, 15), \
         (3, 50, 80), (3, 60, 80), (3, 70, 10)",
    )
    .unwrap();
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT i.id, top.v, top.w \
                 FROM items i \
                 CROSS JOIN LATERAL ( \
                    SELECT sc.v, sc.w FROM scores sc \
                    WHERE sc.u = i.id \
                    ORDER BY sc.w DESC, sc.v ASC \
                    LIMIT 2 \
                 ) AS top \
                 ORDER BY i.id, top.w DESC, top.v ASC"
            )
            .unwrap()
        ),
        vec![
            vec![Value::Int64(1), Value::Int64(20), Value::Int64(90)],
            vec![Value::Int64(1), Value::Int64(30), Value::Int64(70)],
            vec![Value::Int64(2), Value::Int64(40), Value::Int64(15)],
            vec![Value::Int64(3), Value::Int64(50), Value::Int64(80)],
            vec![Value::Int64(3), Value::Int64(60), Value::Int64(80)],
        ]
    );

    // 5. REC-2 Mode F recursion with LATERAL (... ORDER BY ... LIMIT 1) (W14 pattern!).
    s.execute("CREATE TABLE edges (src BIGINT, dst BIGINT)")
        .unwrap();
    s.execute("INSERT INTO edges VALUES (1, 2), (1, 3), (2, 4), (3, 4), (4, 5)")
        .unwrap();
    assert_eq!(
        query_rows(
            s.execute(
                "WITH RECURSIVE walk(step, v) AS ( \
                    SELECT CAST(0 AS BIGINT), CAST(1 AS BIGINT) \
                    UNION ALL \
                    SELECT w.step + 1, nxt.dst \
                    FROM walk w \
                    CROSS JOIN LATERAL ( \
                        SELECT e.dst FROM edges e \
                        WHERE e.src = w.v \
                        ORDER BY e.dst DESC \
                        LIMIT 1 \
                    ) AS nxt \
                    WHERE w.step < 3 \
                 ) \
                 SELECT step, v FROM walk ORDER BY step"
            )
            .unwrap()
        ),
        vec![
            vec![Value::Int64(0), Value::Int64(1)],
            vec![Value::Int64(1), Value::Int64(3)],
            vec![Value::Int64(2), Value::Int64(4)],
            vec![Value::Int64(3), Value::Int64(5)],
        ]
    );

    // 6. Constant table functions bootstrap once.
    s.execute("CREATE MATERIALIZED VIEW mv_gs AS SELECT g FROM generate_series(1, 5) AS g")
        .unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_gs").unwrap();
    s.execute("CREATE MATERIALIZED VIEW mv_un AS SELECT u FROM unnest(ARRAY[1, 2]) AS u")
        .unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_un").unwrap();

    // Reject LATERAL on RIGHT / FULL JOIN.
    assert!(
        s.execute("SELECT * FROM items i RIGHT JOIN LATERAL (SELECT i.id) s ON TRUE")
            .is_err()
    );
    assert!(
        s.execute("SELECT * FROM items i FULL JOIN LATERAL (SELECT i.id) s ON TRUE")
            .is_err()
    );

    // Zero leaked memory or active spill files.
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

#[test]
fn array_agg_string_agg_and_array_subquery_with_spill_and_determinism() {
    use fdb::ScalarType;
    use std::num::NonZeroU8;

    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                page_size: 8192,
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 4,
                    target_batch_size: 16,
                    memory_limit_bytes: 256 * 1024,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));

    let i64_list = |vals: &[Option<i64>]| Value::List {
        elem: ScalarType::Int64,
        depth: NonZeroU8::new(1).unwrap(),
        values: vals
            .iter()
            .map(|o| o.map_or(Value::Null, Value::Int64))
            .collect(),
    };

    s.execute("CREATE TABLE t (g BIGINT, v BIGINT, ord BIGINT, lbl VARCHAR, sep VARCHAR)")
        .unwrap();
    s.execute(
        "INSERT INTO t VALUES \
         (1, 30, 2, 'c', ','), \
         (1, 10, 1, 'a', ','), \
         (1, NULL, 2, NULL, ','), \
         (1, 20, 2, 'b', ','), \
         (1, 10, 3, 'a', ','), \
         (2, 5, 1, 'only', NULL), \
         (2, 6, 2, 'kept', '-')",
    )
    .unwrap();

    // 1. ARRAY_AGG with ORDER BY (ENG-11 value tie-break with NULLs last), DISTINCT, FILTER, empty group -> NULL.
    let rows = query_rows(
        s.execute(
            "SELECT g, \
                    ARRAY_AGG(v ORDER BY ord ASC), \
                    ARRAY_AGG(DISTINCT v ORDER BY ord ASC), \
                    ARRAY_AGG(v ORDER BY v DESC) FILTER (WHERE v IS NOT NULL), \
                    STRING_AGG(lbl, sep ORDER BY ord ASC), \
                    STRING_AGG(DISTINCT lbl, sep ORDER BY ord ASC) \
             FROM t \
             GROUP BY g \
             ORDER BY g ASC",
        )
        .unwrap(),
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Int64(1),
                // ord=1: 10; ord=2 ties break by value order (NULL last): 20, 30, NULL; ord=3: 10
                i64_list(&[Some(10), Some(20), Some(30), None, Some(10)]),
                // DISTINCT preserves first occurrence in sort order
                i64_list(&[Some(10), Some(20), Some(30), None]),
                i64_list(&[Some(30), Some(20), Some(10), Some(10)]),
                // NULL lbl skipped; ord=1:'a', ord=2:'b','c', ord=3:'a'
                Value::VarChar("a,b,c,a".into()),
                Value::VarChar("a,b,c".into()),
            ],
            vec![
                Value::Int64(2),
                i64_list(&[Some(5), Some(6)]),
                i64_list(&[Some(5), Some(6)]),
                i64_list(&[Some(6), Some(5)]),
                // row (5, 'only', NULL) skipped because sep is NULL
                Value::VarChar("kept".into()),
                Value::VarChar("kept".into()),
            ],
        ]
    );

    // Empty group yields NULL for both ARRAY_AGG and STRING_AGG.
    assert_eq!(
        query_rows(
            s.execute("SELECT ARRAY_AGG(v), STRING_AGG(lbl, ',') FROM t WHERE g = 999")
                .unwrap()
        ),
        vec![vec![Value::Null, Value::Null]]
    );

    // Nested ARRAY_AGG up to depth 4 succeeds; depth 5 rejected at bind time.
    assert!(
        s.execute("SELECT ARRAY_AGG(ARRAY[ARRAY[ARRAY[v]]]) FROM t WHERE g = 2")
            .is_ok()
    );
    assert!(
        s.execute("SELECT ARRAY_AGG(ARRAY[ARRAY[ARRAY[ARRAY[v]]]]) FROM t WHERE g = 2")
            .is_err()
    );

    // 2. ARRAY(SELECT ...): empty -> typed empty array, NULL row -> [NULL], ordered, correlated!
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT ARRAY(SELECT v FROM t WHERE g = 999), \
                        ARRAY(SELECT CAST(NULL AS BIGINT)), \
                        ARRAY(SELECT v FROM t WHERE g = 2 ORDER BY v DESC)"
            )
            .unwrap()
        ),
        vec![vec![
            i64_list(&[]),
            i64_list(&[None]),
            i64_list(&[Some(6), Some(5)]),
        ]]
    );

    // Correlated ARRAY(SELECT ... WHERE ... ORDER BY ... LIMIT ...)
    s.execute("CREATE TABLE groups (id BIGINT PRIMARY KEY)")
        .unwrap();
    s.execute("INSERT INTO groups VALUES (1), (2), (3)")
        .unwrap();
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT gr.id, \
                        ARRAY(SELECT t.v FROM t WHERE t.g = gr.id AND t.v IS NOT NULL ORDER BY t.v DESC LIMIT 2) \
                 FROM groups gr \
                 ORDER BY gr.id"
            )
            .unwrap()
        ),
        vec![
            vec![Value::Int64(1), i64_list(&[Some(30), Some(20)])],
            vec![Value::Int64(2), i64_list(&[Some(6), Some(5)])],
            vec![Value::Int64(3), i64_list(&[])],
        ]
    );

    // 3. Forced spill + parallel worker determinism + COUNT(DISTINCT) combined with ARRAY_AGG/STRING_AGG.
    s.execute("CREATE TABLE big (g BIGINT, k BIGINT, s VARCHAR)")
        .unwrap();
    for g in 0..40i64 {
        for k in 0..15i64 {
            s.execute(&format!(
                "INSERT INTO big VALUES ({g}, {k}, 'item_{g}_{k}_padding_payload_bytes')"
            ))
            .unwrap();
        }
    }
    let spill_sql = "SELECT g, COUNT(DISTINCT k % 5), ARRAY_AGG(k ORDER BY k DESC), STRING_AGG(s, '|' ORDER BY k ASC) \
                     FROM big GROUP BY g ORDER BY g";
    let res_parallel = query_rows(s.execute(spill_sql).unwrap());
    s.execute("SET worker_threads = 1").unwrap();
    let res_serial = query_rows(s.execute(spill_sql).unwrap());
    assert_eq!(res_parallel.len(), 40);
    assert_eq!(res_parallel, res_serial);

    // Ties on the sort keys and the value fall back to the separator, not to arrival order.
    let tie = |rows: &str| {
        format!("SELECT STRING_AGG(v, s ORDER BY k) FROM (VALUES {rows}) AS r(k, v, s)")
    };
    for rows in [
        "(1, 'a', '-'), (1, 'a', '+'), (1, 'b', '/')",
        "(1, 'b', '/'), (1, 'a', '+'), (1, 'a', '-')",
    ] {
        assert_eq!(
            query_rows(s.execute(&tie(rows)).unwrap()),
            vec![vec![Value::VarChar("a-a/b".into())]]
        );
    }

    // 4. ARRAY_AGG and STRING_AGG are incremental, also with the tight memory limit.
    s.execute("CREATE MATERIALIZED VIEW mv_aa AS SELECT g, ARRAY_AGG(v) FROM t GROUP BY g")
        .unwrap();
    s.execute("DROP MATERIALIZED VIEW mv_aa").unwrap();
    let joined =
        "SELECT g, STRING_AGG(s, '|' ORDER BY k ASC) AS a, STDDEV(k) AS d FROM big GROUP BY g";
    s.execute(&format!("CREATE MATERIALIZED VIEW mv_sa AS {joined}"))
        .unwrap();
    for change in [
        "DELETE FROM big WHERE k % 7 = 3",
        "UPDATE big SET k = -k WHERE k % 5 = 0",
    ] {
        s.execute(change).unwrap();
        let expected = query_rows(s.execute(&format!("{joined} ORDER BY g")).unwrap());
        let view = query_rows(s.execute("SELECT * FROM mv_sa ORDER BY g").unwrap());
        assert_eq!(view, expected, "{change}");
    }
    s.execute("DROP MATERIALIZED VIEW mv_sa").unwrap();

    // Verify zero leaked memory or active spill files.
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert_eq!(db.spill_manager().active_file_count(), 0);
}

#[test]
fn hash64_random_setseed_and_dbsp_non_determinism_guards() {
    let dir = TestDir::new();
    let mut s = dir.session();

    // 1. hash64: cross-numeric parity (`hash64(3) == hash64(3.0)`), non-numeric type separation,
    //    multi-arg domain separation, NULL handling (UInt64 NOT NULL), array hashing.
    let parity = query_rows(
        s.execute(
            "SELECT hash64(3) = hash64(3.0), \
                    hash64(CAST(3 AS INT)) = hash64(CAST(3 AS BIGINT UNSIGNED)), \
                    hash64(ARRAY[3]) = hash64(ARRAY[3.0]), \
                    hash64(1) <> hash64('1'), \
                    hash64(1, 2) <> hash64(1), \
                    hash64(NULL) IS NOT NULL, \
                    hash64(ARRAY[NULL::BIGINT]) <> hash64(ARRAY[]::BIGINT[])",
        )
        .unwrap(),
    );
    assert_eq!(parity, vec![vec![Value::Bool(true); 7]]);

    // Vectorized hash64 over table rows matches scalar constant hash64 bit-for-bit!
    s.execute("CREATE TABLE ht (a BIGINT PRIMARY KEY, b DOUBLE, c VARCHAR)")
        .unwrap();
    s.execute("INSERT INTO ht VALUES (1, 1.0, 'x'), (2, 2.5, 'y'), (3, 3.0, NULL)")
        .unwrap();
    let vec_vs_scalar = query_rows(
        s.execute(
            "SELECT hash64(a) = hash64(b), hash64(a, c) = hash64(CAST(a AS BIGINT), c) \
             FROM ht WHERE a IN (1, 3) ORDER BY a",
        )
        .unwrap(),
    );
    assert_eq!(
        vec_vs_scalar,
        vec![
            vec![Value::Bool(true), Value::Bool(true)],
            vec![Value::Bool(true), Value::Bool(true)],
        ]
    );

    // 2. hash64 IS allowed in materialized views (DBSP-2)!
    s.execute("CREATE MATERIALIZED VIEW mv_hash AS SELECT a, hash64(a, c) AS h FROM ht")
        .unwrap();
    let mv_rows = query_rows(s.execute("SELECT a, h FROM mv_hash ORDER BY a").unwrap());
    let direct_rows = query_rows(
        s.execute("SELECT a, hash64(a, c) FROM ht ORDER BY a")
            .unwrap(),
    );
    assert_eq!(mv_rows, direct_rows);

    // 3. random() returns distinct Float64 values in [0.0, 1.0) per row (not constant-folded!).
    s.execute("SET worker_threads = 1").unwrap();
    assert_eq!(
        query_rows(s.execute("SELECT setseed(0.42)").unwrap()),
        vec![vec![Value::Null]]
    );
    let r1 = query_rows(
        s.execute("SELECT g, random() FROM generate_series(1, 8) AS g")
            .unwrap(),
    );
    assert_eq!(r1.len(), 8);
    let mut seen = std::collections::HashSet::new();
    for row in &r1 {
        let Value::Float64(v) = row[1] else {
            panic!("expected Float64, got {:?}", row[1]);
        };
        assert!((0.0..1.0).contains(&v), "random() out of [0,1): {v}");
        assert!(seen.insert(v.to_bits()), "duplicate random() value: {v}");
    }

    // Re-running with same setseed(0.42) reproduces the EXACT sequence!
    s.execute("SELECT setseed(0.42)").unwrap();
    let r2 = query_rows(
        s.execute("SELECT g, random() FROM generate_series(1, 8) AS g")
            .unwrap(),
    );
    assert_eq!(r1, r2);

    // Setting a different seed changes the sequence; out-of-range setseed fails.
    s.execute("SELECT setseed(-0.25)").unwrap();
    let r3 = query_rows(
        s.execute("SELECT g, random() FROM generate_series(1, 8) AS g")
            .unwrap(),
    );
    assert_ne!(r1, r3);
    assert!(s.execute("SELECT setseed(1.5)").is_err());
    assert!(s.execute("SELECT setseed(-1.1)").is_err());

    // 4. DBSP-1: random() and setseed() are rejected in materialized views with ViewNotIncremental!
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW mv_rnd AS SELECT a, random() AS r FROM ht"),
        Err(Error::ViewNotIncremental(_))
    ));
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW mv_seed AS SELECT a, setseed(0.5) AS s FROM ht"),
        Err(Error::ViewNotIncremental(_))
    ));
}

/// FN-4 and AGG-4 end to end: bitwise operators and `bit_count` in projections and filters,
/// and `BOOL_AND` / `EVERY` / `BOOL_OR` / `BIT_AND` / `BIT_OR` / `BIT_XOR` (with `DISTINCT` and
/// `FILTER`) against a Rust oracle, serially, in parallel and under a spilling memory cap.
#[test]
fn g6_bitwise_operators_and_boolean_bitwise_aggregates() {
    use std::collections::BTreeMap;

    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    target_batch_size: 64,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute(
        "CREATE TABLE bits (id BIGINT PRIMARY KEY, g BIGINT NOT NULL, b BOOLEAN, \
         x BIGINT, u UINT64, i INT)",
    )
    .unwrap();
    let table = db.table_id("bits").unwrap();
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    type Row = (i64, Option<bool>, Option<i64>, Option<u64>, Option<i32>);
    let mut rows: Vec<Row> = Vec::new();
    let mut tx = db.begin_txn();
    for id in 0..12_000i64 {
        let r = next();
        let g = (r % 3_000) as i64;
        let b = (r >> 20) % 5 != 0;
        let b = ((r >> 24) % 7 != 0).then_some(b);
        let x = ((r >> 28) % 9 != 0).then_some(((r >> 8) as i64) >> (r % 50));
        let u = ((r >> 32) % 11 != 0).then_some(next() >> (r % 60));
        let i = ((r >> 36) % 13 != 0).then_some((next() as i32) >> (r % 30));
        rows.push((g, b, x, u, i));
        tx.insert(
            table,
            vec![
                Value::Int64(id),
                Value::Int64(g),
                b.map_or(Value::Null, Value::Bool),
                x.map_or(Value::Null, Value::Int64),
                u.map_or(Value::Null, Value::UInt64),
                i.map_or(Value::Null, Value::Int32),
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();

    // Oracle: per group (bool_and, bool_or, bit_and(x), bit_or(u), bit_xor(x), bit_xor(DISTINCT
    // i), bit_and(i) FILTER (WHERE u has bit 0 set), max(bit_count(u))).
    #[derive(Default)]
    struct Acc {
        all: Option<bool>,
        any: Option<bool>,
        x_and: Option<i64>,
        u_or: Option<u64>,
        x_xor: Option<i64>,
        i_set: std::collections::BTreeSet<i32>,
        i_and_odd: Option<i32>,
        max_pop: Option<i64>,
    }
    let mut oracle: BTreeMap<i64, Acc> = BTreeMap::new();
    for &(g, b, x, u, i) in &rows {
        let a = oracle.entry(g).or_default();
        if let Some(b) = b {
            a.all = Some(a.all.unwrap_or(true) && b);
            a.any = Some(a.any.unwrap_or(false) || b);
        }
        if let Some(x) = x {
            a.x_and = Some(a.x_and.map_or(x, |v| v & x));
            a.x_xor = Some(a.x_xor.map_or(x, |v| v ^ x));
        }
        if let Some(u) = u {
            a.u_or = Some(a.u_or.map_or(u, |v| v | u));
            let pop = i64::from(u.count_ones());
            a.max_pop = Some(a.max_pop.map_or(pop, |m: i64| m.max(pop)));
        }
        if let Some(i) = i {
            a.i_set.insert(i);
            if u.is_some_and(|u| u & 1 == 1) {
                a.i_and_odd = Some(a.i_and_odd.map_or(i, |v| v & i));
            }
        }
    }
    let opt = |v: Option<Value>| v.unwrap_or(Value::Null);
    let expected: Vec<Vec<Value>> = oracle
        .iter()
        .map(|(&g, a)| {
            let i_xor = a.i_set.iter().copied().reduce(|p, q| p ^ q);
            vec![
                Value::Int64(g),
                opt(a.all.map(Value::Bool)),
                opt(a.all.map(Value::Bool)),
                opt(a.any.map(Value::Bool)),
                opt(a.x_and.map(Value::Int64)),
                opt(a.u_or.map(Value::UInt64)),
                opt(a.x_xor.map(Value::Int64)),
                opt(i_xor.map(Value::Int32)),
                opt(a.i_and_odd.map(Value::Int32)),
                opt(a.max_pop.map(Value::Int64)),
            ]
        })
        .collect();
    let grouped = "SELECT g, BOOL_AND(b), EVERY(b), BOOL_OR(b), BIT_AND(x), BIT_OR(u), \
                   BIT_XOR(x), BIT_XOR(DISTINCT i), BIT_AND(i) FILTER (WHERE u & 1 = 1), \
                   MAX(bit_count(u)) FROM bits GROUP BY g ORDER BY g";
    let ungrouped = "SELECT BOOL_AND(b), BOOL_OR(b), BIT_OR(x), BIT_XOR(u), BIT_AND(i) \
                     FROM bits";
    let fold = |f: &dyn Fn(&Row) -> Option<Value>, op: fn(Value, Value) -> Value| {
        rows.iter().filter_map(f).reduce(op).unwrap_or(Value::Null)
    };
    let expected_total = vec![vec![
        fold(&|r| r.1.map(Value::Bool), |a, b| match (a, b) {
            (Value::Bool(a), Value::Bool(b)) => Value::Bool(a && b),
            _ => unreachable!(),
        }),
        fold(&|r| r.1.map(Value::Bool), |a, b| match (a, b) {
            (Value::Bool(a), Value::Bool(b)) => Value::Bool(a || b),
            _ => unreachable!(),
        }),
        fold(&|r| r.2.map(Value::Int64), |a, b| match (a, b) {
            (Value::Int64(a), Value::Int64(b)) => Value::Int64(a | b),
            _ => unreachable!(),
        }),
        fold(&|r| r.3.map(Value::UInt64), |a, b| match (a, b) {
            (Value::UInt64(a), Value::UInt64(b)) => Value::UInt64(a ^ b),
            _ => unreachable!(),
        }),
        fold(&|r| r.4.map(Value::Int32), |a, b| match (a, b) {
            (Value::Int32(a), Value::Int32(b)) => Value::Int32(a & b),
            _ => unreachable!(),
        }),
    ]];
    for (workers, memory) in [(1, None), (4, None), (2, Some(256 * 1024))] {
        let mut session = SqlSession::new(Arc::clone(&db));
        session
            .execute(&format!("SET worker_threads = {workers}"))
            .unwrap();
        if let Some(memory) = memory {
            session
                .execute(&format!("SET statement_memory_limit_bytes = {memory}"))
                .unwrap();
        }
        let before = db.spill_manager().total_bytes_spilled();
        assert_eq!(
            query_rows(session.execute(grouped).unwrap()),
            expected,
            "workers {workers}, memory {memory:?}"
        );
        if memory.is_some() {
            assert!(
                db.spill_manager().total_bytes_spilled() > before,
                "grouped bitwise aggregates did not spill"
            );
        }
        assert_eq!(
            query_rows(session.execute(ungrouped).unwrap()),
            expected_total
        );
        assert_eq!(db.memory_manager().used_bytes(), 0);
        assert_eq!(db.spill_manager().active_file_count(), 0);
    }

    // Empty input yields NULL; bitwise operators in projections and filters.
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT BOOL_AND(b), BOOL_OR(b), BIT_AND(x), BIT_XOR(u) FROM bits WHERE g < 0"
            )
            .unwrap()
        ),
        vec![vec![Value::Null; 4]]
    );
    let expected_count = rows
        .iter()
        .filter(|r| {
            r.3.is_some_and(|u| (u >> 3) & 1 == 1 && (u.count_ones() % 2 == 0))
        })
        .count() as i64;
    assert_eq!(
        query_rows(
            s.execute("SELECT COUNT(*) FROM bits WHERE (u >> 3) & 1 = 1 AND bit_count(u) % 2 = 0")
                .unwrap()
        ),
        vec![vec![Value::Int64(expected_count)]]
    );
    assert_eq!(
        query_rows(
            s.execute(
                "SELECT 12 & 10, 12 | 3, 12 # 10, ~0, CAST(1 AS UINT64) << 63, \
                 -16 >> 2, 1 + 2 << 3, bit_count(CAST(-1 AS INT))"
            )
            .unwrap()
        ),
        vec![vec![
            Value::Int64(8),
            Value::Int64(15),
            Value::Int64(6),
            Value::Int64(-1),
            Value::UInt64(1 << 63),
            Value::Int64(-4),
            Value::Int64(24),
            Value::Int64(32),
        ]]
    );

    // Bind and execution errors.
    for (sql, needle) in [
        (
            "SELECT 1.5 & 1",
            "operator & requires INT, BIGINT or UINT64",
        ),
        ("SELECT ~'a'", "operator ~ requires"),
        ("SELECT bit_count(TRUE)", "bit_count requires"),
        (
            "SELECT BIT_OR(b) FROM bits",
            "BIT_OR expects an INT, BIGINT or UINT64",
        ),
        ("SELECT BOOL_AND(x) FROM bits", "BOOL_AND expects a BOOLEAN"),
        ("SELECT 1 << 64", "shift amount 64 out of range [0, 64)"),
        (
            "SELECT CAST(1 AS INT) << 32",
            "shift amount 32 out of range [0, 32)",
        ),
        ("SELECT x >> -1 FROM bits", "shift amount -1 out of range"),
        (
            "SELECT u & -1 FROM bits WHERE u IS NOT NULL",
            "out of range for UINT64",
        ),
    ] {
        let err = s.execute(sql).unwrap_err().to_string();
        assert!(err.contains(needle), "{sql}: {err}");
    }
}

/// ENG-8: `multiway_join` steers cyclic inner joins between Generic Join and binary joins,
/// accepts bare words, strings and booleans, and invalidates prepared plans when it changes.
#[test]
fn g6_multiway_join_setting_controls_cyclic_join_planning() {
    let dir = TestDir::new();
    let db = Arc::new(Database::open(&dir.0, DbConfig::default()).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE e (a BIGINT NOT NULL, b BIGINT NOT NULL)")
        .unwrap();
    s.execute("INSERT INTO e VALUES (1, 2), (2, 3), (1, 3), (3, 4), (2, 4), (1, 4), (4, 5)")
        .unwrap();
    // Oriented triangles a < b < c, with the ordering pushed into the attribute loops.
    let triangles = "SELECT x.a, x.b, y.b FROM e x JOIN e y ON y.a = x.b \
                     JOIN e z ON z.a = x.a AND z.b = y.b WHERE x.a < x.b AND x.b < y.b";
    let explain = |s: &mut SqlSession| -> String {
        query_rows(s.execute(&format!("EXPLAIN {triangles}")).unwrap())
            .into_iter()
            .map(|r| format!("{:?}\n", r[0]))
            .collect()
    };
    let expected = vec![
        vec![Value::Int64(1), Value::Int64(2), Value::Int64(3)],
        vec![Value::Int64(1), Value::Int64(2), Value::Int64(4)],
        vec![Value::Int64(1), Value::Int64(3), Value::Int64(4)],
        vec![Value::Int64(2), Value::Int64(3), Value::Int64(4)],
    ];
    let sorted = |mut rows: Vec<Vec<Value>>| {
        rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        rows
    };

    assert_eq!(
        query_rows(s.execute("SHOW multiway_join").unwrap()),
        vec![vec![
            Value::VarChar("multiway_join".into()),
            Value::VarChar("auto".into())
        ]]
    );
    let prepared = s.prepare(triangles).unwrap();
    s.execute("SET multiway_join = on").unwrap();
    let plan = explain(&mut s);
    assert!(plan.contains("MultiwayJoin"), "{plan}");
    assert!(plan.contains("var_predicates"), "{plan}");
    assert_eq!(sorted(query_rows(s.execute(triangles).unwrap())), expected);
    assert_eq!(s.last_exec_stats().multiway_joins, 1);
    let err = s.execute_prepared(&prepared, &[]).unwrap_err();
    assert!(err.to_string().contains("invalidated"), "{err}");

    for off in [
        "SET multiway_join = off",
        "SET multiway_join = 'OFF'",
        "SET multiway_join = false",
    ] {
        s.execute(off).unwrap();
        assert!(!explain(&mut s).contains("MultiwayJoin"), "{off}");
        assert_eq!(sorted(query_rows(s.execute(triangles).unwrap())), expected);
        assert_eq!(s.last_exec_stats().multiway_joins, 0);
    }
    s.execute("SET multiway_join = TRUE").unwrap();
    assert_eq!(
        s.setting("multiway_join").unwrap(),
        Value::VarChar("on".into())
    );
    s.execute("RESET multiway_join").unwrap();
    assert_eq!(
        s.setting("multiway_join").unwrap(),
        Value::VarChar("auto".into())
    );
    let err = s.execute("SET multiway_join = 'sometimes'").unwrap_err();
    assert!(
        err.to_string().contains("expected 'auto', 'on' or 'off'"),
        "{err}"
    );
    let err = s.execute("SET multiway_join = 3").unwrap_err();
    assert!(err.to_string().contains("multiway_join"), "{err}");

    // NULL join keys never match, and a variable bound twice in one input must agree.
    s.execute("INSERT INTO e VALUES (5, 5)").unwrap();
    s.execute("CREATE TABLE n (a BIGINT, b BIGINT)").unwrap();
    s.execute("INSERT INTO n VALUES (1, 2), (NULL, 2), (2, NULL), (2, 1)")
        .unwrap();
    s.execute("SET multiway_join = on").unwrap();
    let rows = query_rows(
        s.execute(
            "SELECT COUNT(*) FROM n x JOIN n y ON y.a = x.b JOIN n z ON z.a = y.b AND z.b = x.a",
        )
        .unwrap(),
    );
    // Directed 3-cycles over n: none (1->2->1 is a 2-cycle), whatever the NULLs.
    assert_eq!(rows, vec![vec![Value::Int64(0)]]);
    let rows = query_rows(
        s.execute(
            "SELECT COUNT(*) FROM n x JOIN n y ON y.a = x.b JOIN n z ON z.a = y.b AND z.b = x.a \
             JOIN n w ON w.a = x.a AND w.b = x.a",
        )
        .unwrap(),
    );
    assert_eq!(rows, vec![vec![Value::Int64(0)]]);
}

/// Rows in result order as `a|b;c|d`, with `~` for NULL.
fn compact(s: &mut SqlSession, sql: &str) -> String {
    fn show(v: &Value) -> String {
        match v {
            Value::Null => "~".into(),
            Value::Int32(x) => x.to_string(),
            Value::Int64(x) => x.to_string(),
            Value::Float64(x) => x.to_string(),
            Value::Bool(x) => (if *x { "t" } else { "f" }).into(),
            Value::VarChar(x) => x.to_string(),
            Value::List { values, .. } => {
                format!(
                    "[{}]",
                    values.iter().map(show).collect::<Vec<_>>().join(",")
                )
            }
            other => format!("{other:?}"),
        }
    }
    let rows = query_rows(s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
    let rows: Vec<String> = rows
        .iter()
        .map(|r| r.iter().map(show).collect::<Vec<_>>().join("|"))
        .collect();
    rows.join(";")
}

fn check_all(s: &mut SqlSession, cases: &[(&str, &str)]) {
    for (sql, expected) in cases {
        assert_eq!(compact(s, sql), *expected, "{sql}");
    }
}

fn check_errors(s: &mut SqlSession, cases: &[(&str, &str)]) {
    for (sql, expected) in cases {
        match s.execute(sql) {
            Ok(r) => panic!("{sql}: expected an error, got {r:?}"),
            Err(e) => assert!(e.to_string().contains(expected), "{sql}: {e}"),
        }
    }
}

/// Run `sql` with one and with four threads, and when it has to spill. The rows must agree.
fn check_modes(db: &Arc<Database>, sql: &str) -> Vec<Vec<Value>> {
    let mut results = Vec::new();
    for (threads, limit) in [(1, None), (4, None), (2, Some(256 * 1024))] {
        let mut s = SqlSession::new(Arc::clone(db));
        s.execute(&format!("SET worker_threads = {threads}"))
            .unwrap();
        if let Some(limit) = limit {
            s.execute(&format!("SET statement_memory_limit_bytes = {limit}"))
                .unwrap();
        }
        let before = db.spill_manager().total_bytes_spilled();
        results.push(query_rows(
            s.execute(sql)
                .unwrap_or_else(|e| panic!("{sql} ({threads}): {e}")),
        ));
        if limit.is_some() {
            assert!(
                db.spill_manager().total_bytes_spilled() > before,
                "no spill: {sql}"
            );
        }
        assert_eq!(db.memory_manager().used_bytes(), 0, "{sql}");
        assert_eq!(db.spill_manager().active_file_count(), 0, "{sql}");
    }
    assert!(results[0] == results[1], "threads change {sql}");
    assert!(results[0] == results[2], "spilling changes {sql}");
    results.swap_remove(0)
}

const ROW_TABLE: &str = "CREATE TABLE t (a INT, b INT, c VARCHAR);
    INSERT INTO t VALUES (1,1,'x'), (1,2,'y'), (2,1,'z'), (2,NULL,'w'), (NULL,3,'n');
    CREATE TABLE u (v INT); INSERT INTO u VALUES (1), (3);
    CREATE TABLE un (v INT); INSERT INTO un VALUES (1), (NULL);";

#[test]
fn g7_row_values_compare_like_postgres() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(ROW_TABLE).unwrap();
    for (pred, expected) in [
        ("(a, b) < (2, 1)", "x;y"),
        ("(a, b) >= (2, 1)", "z"),
        ("ROW(a, b) <> ROW(2, 3)", "x;y;z"),
        ("(a, b) = (2, NULL)", ""),
        ("(a, b) IS NOT DISTINCT FROM (2, NULL)", "w"),
        ("(a, b) IS DISTINCT FROM (2, NULL)", "n;x;y;z"),
        ("(a, b) IN ((1, 2), (2, NULL))", "y"),
        ("(a, b) NOT IN ((1, 1))", "n;w;y;z"),
        ("(a, b) NOT IN ((1, 1), (2, 7))", "n;y;z"),
        ("(a, b) BETWEEN (1, 2) AND (2, 1)", "y;z"),
        ("ROW(a, b) IS NOT NULL", "x;y;z"),
        ("(a, b) IN (SELECT 1, v FROM u)", "x"),
        ("(a, b) NOT IN (SELECT 1, v FROM un)", "z;w"),
        ("(b, a) IN (SELECT v, a FROM u)", "x;z"),
    ] {
        let mut got: Vec<_> = compact(&mut s, &format!("SELECT c FROM t WHERE {pred}"))
            .split(';')
            .map(str::to_string)
            .collect();
        let mut want: Vec<_> = expected.split(';').map(str::to_string).collect();
        got.sort();
        want.sort();
        assert_eq!(got, want, "{pred}");
    }
    check_all(
        &mut s,
        &[
            // The first unequal or unknown pair decides.
            (
                "SELECT (1, NULL) < (2, 0), (1, NULL) < (1, 0), (1, 2, 3) <= (1, 2, 3)",
                "t|~|t",
            ),
            ("SELECT (NULL, 1) = (2, 2), (NULL, 1) = (2, 1)", "f|~"),
            (
                "SELECT ARG_MIN(c, ROW(a, b)), ARG_MAX(c, ROW(a, b)) FROM t",
                "x|z",
            ),
        ],
    );
    check_errors(
        &mut s,
        &[
            ("SELECT (1, 2) = (1, 2, 3)", "unequal number of entries"),
            (
                "SELECT * FROM t WHERE (a, b) IN (SELECT v FROM u)",
                "2 columns",
            ),
            ("SELECT ROW(1, 2)", "ROW"),
        ],
    );
}

#[test]
fn g7_quantified_subqueries_follow_three_valued_logic() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(ROW_TABLE).unwrap();
    for (expr, expected) in [
        ("2 > ANY (SELECT v FROM u)", "t"),
        ("2 > ALL (SELECT v FROM u)", "f"),
        ("5 > ALL (SELECT v FROM u)", "t"),
        ("5 > ALL (SELECT v FROM un)", "~"),
        ("0 > ALL (SELECT v FROM un)", "f"),
        ("0 > ANY (SELECT v FROM un)", "~"),
        ("5 > ANY (SELECT v FROM un)", "t"),
        ("3 = ANY (SELECT v FROM u)", "t"),
        ("3 = SOME (SELECT v FROM u)", "t"),
        ("2 <> ALL (SELECT v FROM u)", "t"),
        ("2 <> ALL (SELECT v FROM un)", "~"),
        ("NULL > ALL (SELECT v FROM u WHERE v > 9)", "t"),
        ("NULL > ANY (SELECT v FROM u WHERE v > 9)", "f"),
        ("(1, 3) < ANY (SELECT v, 0 FROM u)", "t"),
    ] {
        assert_eq!(
            compact(&mut s, &format!("SELECT {expr}")),
            expected,
            "{expr}"
        );
    }
    check_all(
        &mut s,
        &[
            (
                "SELECT c FROM t WHERE b >= ALL (SELECT v FROM u WHERE v <= t.a) ORDER BY c",
                "n;x;y;z",
            ),
            (
                "SELECT c FROM t WHERE NOT (a < ANY (SELECT v FROM u)) ORDER BY c",
                "",
            ),
        ],
    );
}

#[test]
fn g7_distinct_on_and_merged_join_columns() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(ROW_TABLE).unwrap();
    s.execute_batch(
        "CREATE TABLE l (k INT, x INT, p INT); INSERT INTO l VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30);
        CREATE TABLE r (k INT, x INT, q INT); INSERT INTO r VALUES (1, 1, 100), (2, 9, 200), (4, 4, 400);",
    )
    .unwrap();
    check_all(
        &mut s,
        &[
            (
                "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b DESC NULLS LAST",
                "1|2;2|1;~|3",
            ),
            (
                "SELECT DISTINCT ON (a) c FROM t ORDER BY a DESC NULLS LAST, b LIMIT 1",
                "z",
            ),
            (
                "SELECT DISTINCT ON (b, a) c FROM t WHERE a = 1 ORDER BY a, b",
                "x;y",
            ),
            (
                "SELECT DISTINCT ON (a % 2) a, COUNT(*) FROM t WHERE a > 0 GROUP BY a ORDER BY a % 2, a",
                "2|2;1|2",
            ),
            (
                "SELECT * FROM l JOIN r USING (k) ORDER BY k",
                "1|1|10|1|100;2|2|20|9|200",
            ),
            ("SELECT * FROM l NATURAL JOIN r", "1|1|10|100"),
            (
                "SELECT k, l.k, r.k, p, q FROM l FULL JOIN r USING (k) ORDER BY k",
                "1|1|1|10|100;2|2|2|20|200;3|3|~|30|~;4|~|4|~|400",
            ),
            (
                "SELECT k, p FROM l RIGHT JOIN r USING (k) ORDER BY k",
                "1|10;2|20;4|~",
            ),
            (
                "SELECT k, COUNT(*) FROM l FULL JOIN r USING (k) GROUP BY k HAVING k > 2 ORDER BY k",
                "3|1;4|1",
            ),
            (
                "SELECT k FROM l JOIN r USING (k) JOIN (SELECT 2 AS k) z USING (k)",
                "2",
            ),
            // Without a common column NATURAL is a cross join.
            ("SELECT COUNT(*) FROM l NATURAL JOIN u", "6"),
        ],
    );
    check_errors(
        &mut s,
        &[
            (
                "SELECT DISTINCT ON (a) a FROM t ORDER BY b",
                "must match initial ORDER BY",
            ),
            ("SELECT * FROM l JOIN r USING (p)", "p"),
            ("SELECT x FROM l JOIN r USING (k)", "ambiguous"),
        ],
    );
}

#[test]
fn g7_ranking_windows_named_windows_and_filters() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(
        "CREATE TABLE t (i INT, v INT); INSERT INTO t VALUES (1,10),(2,20),(3,20),(4,30);",
    )
    .unwrap();
    check_all(
        &mut s,
        &[
            (
                "SELECT i, NTILE(3) OVER (ORDER BY i) FROM generate_series(1, 7) AS g(i) ORDER BY i",
                "1|1;2|1;3|1;4|2;5|2;6|3;7|3",
            ),
            (
                "SELECT i, NTILE(9) OVER (ORDER BY i) FROM t ORDER BY i",
                "1|1;2|2;3|3;4|4",
            ),
            (
                "SELECT i, PERCENT_RANK() OVER (ORDER BY v) * 3, CUME_DIST() OVER (ORDER BY v) FROM t ORDER BY i",
                "1|0|0.25;2|1|0.75;3|1|0.75;4|3|1",
            ),
            (
                "SELECT PERCENT_RANK() OVER (ORDER BY v), CUME_DIST() OVER (ORDER BY v) FROM t WHERE i = 1",
                "0|1",
            ),
            (
                "SELECT i, NTH_VALUE(v, 2) OVER (ORDER BY v) FROM t ORDER BY i",
                "1|~;2|20;3|20;4|20",
            ),
            (
                "SELECT i, NTH_VALUE(i, 2) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t ORDER BY i",
                "1|2;2|2;3|3;4|4",
            ),
            (
                "SELECT i, NTH_VALUE(i, 2) OVER (ORDER BY i ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) FROM t ORDER BY i",
                "1|4;2|~;3|~;4|~",
            ),
            (
                "SELECT i, SUM(i) OVER w, SUM(i) OVER (w ORDER BY i) FROM t WINDOW w AS (PARTITION BY v) ORDER BY i",
                "1|1|1;2|5|2;3|5|5;4|4|4",
            ),
            (
                "SELECT i, SUM(v) FILTER (WHERE i <> 2) OVER (ORDER BY i), COUNT(*) FILTER (WHERE v = 20) OVER () FROM t ORDER BY i",
                "1|10|2;2|10|2;3|30|2;4|60|2",
            ),
        ],
    );
    check_errors(
        &mut s,
        &[
            ("SELECT NTILE(0) OVER (ORDER BY i) FROM t", "NTILE"),
            (
                "SELECT NTH_VALUE(v, 0) OVER (ORDER BY i) FROM t",
                "NTH_VALUE",
            ),
            ("SELECT SUM(i) OVER nope FROM t", "nope"),
            (
                "SELECT SUM(i) OVER (w ORDER BY v) FROM t WINDOW w AS (ORDER BY i)",
                "cannot override ORDER BY",
            ),
            (
                "SELECT RANK() FILTER (WHERE i > 1) OVER (ORDER BY i) FROM t",
                "FILTER",
            ),
        ],
    );
}

#[test]
fn g7_bag_set_operations_and_materialized_ctes() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(
        "CREATE TABLE l (x INT); INSERT INTO l VALUES (1), (1), (1), (2), (NULL), (NULL), (4);
        CREATE TABLE r (x INT); INSERT INTO r VALUES (1), (1), (2), (2), (NULL), (3);",
    )
    .unwrap();
    check_all(
        &mut s,
        &[
            (
                "SELECT x FROM l INTERSECT ALL SELECT x FROM r ORDER BY x",
                "1;1;2;~",
            ),
            (
                "SELECT x FROM l EXCEPT ALL SELECT x FROM r ORDER BY x",
                "1;4;~",
            ),
            ("SELECT x FROM l EXCEPT SELECT x FROM r ORDER BY x", "4"),
            (
                "SELECT x FROM l EXCEPT ALL SELECT x FROM r INTERSECT ALL SELECT x FROM r ORDER BY x",
                "1;4;~",
            ),
            (
                "SELECT x FROM l EXCEPT ALL SELECT x FROM r WHERE x > 99 ORDER BY x LIMIT 2",
                "1;1",
            ),
        ],
    );
    let plan = |s: &mut SqlSession, m: &str| {
        compact(
            s,
            &format!("EXPLAIN WITH c AS {m} (SELECT x FROM l) SELECT x FROM c WHERE x = 4"),
        )
    };
    assert!(plan(&mut s, "MATERIALIZED").contains("CteSpool"));
    assert!(!plan(&mut s, "NOT MATERIALIZED").contains("CteSpool"));
    assert!(!plan(&mut s, "").contains("CteSpool"));
    let twice = |m: &str| {
        format!("WITH c AS {m} (SELECT x FROM l) SELECT COUNT(*) FROM c a JOIN c b ON a.x = b.x")
    };
    for (m, spools) in [
        ("", false),
        ("MATERIALIZED", true),
        ("NOT MATERIALIZED", false),
    ] {
        let text = compact(&mut s, &format!("EXPLAIN {}", twice(m)));
        assert_eq!(text.contains("CteSpool"), spools, "{m}: {text}");
        assert_eq!(compact(&mut s, &twice(m)), "11", "{m}");
    }
    // Without a hint, only a CTE that is more than a filter over a table is computed once.
    let grouped = twice("").replace("FROM l)", "FROM l GROUP BY x)");
    assert!(compact(&mut s, &format!("EXPLAIN LOGICAL {grouped}")).contains("SharedRef"));
}

#[test]
fn g7_variance_and_mode_are_exact_across_threads_and_spills() {
    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    target_batch_size: 64,
                    spill_trigger_ratio: 0.1,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE m (g BIGINT, x BIGINT, f DOUBLE, t VARCHAR)")
        .unwrap();
    let tid = db.table_id("m").unwrap();
    let mut tx = db.begin_txn();
    let mut groups: Vec<Vec<i64>> = vec![Vec::new(); 700];
    let mut state = 0x5EEDu64;
    for i in 0..14_000usize {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let (g, x) = (i % 700, (state >> 33) as i64 % 41 - 20);
        groups[g].push(x);
        let row = vec![
            Value::Int64(g as i64),
            Value::Int64(x),
            Value::Float64(x as f64 * 0.1),
            Value::VarChar(format!("{:040}", x + 20)),
        ];
        tx.insert(tid, row).unwrap();
    }
    tx.commit().unwrap();
    let rows = check_modes(
        &db,
        "SELECT g, VAR_POP(x), VAR_SAMP(x), STDDEV_POP(x), STDDEV_SAMP(x),
        MODE() WITHIN GROUP (ORDER BY t), VARIANCE(f) FROM m GROUP BY g ORDER BY g",
    );
    let distinct_rows = check_modes(
        &db,
        "SELECT g, STDDEV(DISTINCT x) FROM m GROUP BY g ORDER BY g",
    );
    assert_eq!((rows.len(), distinct_rows.len()), (700, 700));
    let variance = |xs: &[i64], sample: bool| {
        let n = xs.len() as i64;
        let (sum, sq): (i64, i64) = (xs.iter().sum(), xs.iter().map(|x| x * x).sum());
        (n * sq - sum * sum) as f64 / (n * (n - i64::from(sample))) as f64
    };
    let near = |got: &Value, want: f64| {
        let Value::Float64(got) = got else {
            panic!("{got:?}")
        };
        assert!(
            (got - want).abs() <= 1e-12 * want.abs().max(1.0),
            "{got} {want}"
        );
    };
    for ((row, distinct_row), xs) in rows.iter().zip(&distinct_rows).zip(&groups) {
        near(&row[1], variance(xs, false));
        near(&row[2], variance(xs, true));
        near(&row[3], variance(xs, false).sqrt());
        near(&row[4], variance(xs, true).sqrt());
        let mut counts = std::collections::BTreeMap::new();
        xs.iter().for_each(|x| *counts.entry(*x).or_insert(0) += 1);
        let top = counts.values().max().unwrap();
        let mode = counts.iter().find(|(_, c)| *c == top).unwrap().0;
        assert_eq!(row[5], Value::VarChar(format!("{:040}", mode + 20)));
        near(&row[6], variance(xs, true) * 0.01);
        let distinct: Vec<i64> = counts.into_keys().collect();
        near(&distinct_row[1], variance(&distinct, true).sqrt());
    }
    check_all(
        &mut s,
        &[
            (
                "SELECT VAR_POP(x), VAR_SAMP(x), STDDEV(x), MODE() WITHIN GROUP (ORDER BY x) FROM m WHERE g < 0",
                "~|~|~|~",
            ),
            (
                "SELECT VAR_POP(x), VAR_SAMP(x) FROM (SELECT 5 AS x) q",
                "0|~",
            ),
            (
                "SELECT VAR_POP(x) FROM unnest(ARRAY[1000000000.1, 1000000000.1, 1000000000.1]) AS u(x)",
                "0",
            ),
            (
                "SELECT MODE() WITHIN GROUP (ORDER BY x DESC) FROM unnest(ARRAY[3, 1, 3, 1, 2]) AS u(x)",
                "3",
            ),
        ],
    );
    check_errors(
        &mut s,
        &[
            (
                "CREATE MATERIALIZED VIEW v AS SELECT MODE() WITHIN GROUP (ORDER BY x) FROM m",
                "materialized views",
            ),
            ("SELECT STDDEV(t) FROM m", "STDDEV"),
            ("SELECT MODE(x) FROM m", "WITHIN GROUP"),
        ],
    );
}

#[test]
fn g7_nth_value_and_bag_set_operations_match_after_spilling() {
    let dir = TestDir::new();
    let db = Arc::new(
        Database::open(
            &dir.0,
            DbConfig {
                sync_on_commit: false,
                exec: ExecutionConfig {
                    target_batch_size: 64,
                    spill_trigger_ratio: 0.1,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE b (i BIGINT, g BIGINT, t VARCHAR)")
        .unwrap();
    let tid = db.table_id("b").unwrap();
    let mut tx = db.begin_txn();
    for i in 0..6000i64 {
        let row = vec![
            Value::Int64(i),
            Value::Int64(i % 5),
            Value::VarChar(format!("{:060}", i % 900)),
        ];
        tx.insert(tid, row).unwrap();
    }
    tx.commit().unwrap();
    let rows = check_modes(
        &db,
        "SELECT i, NTH_VALUE(i, 3) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 4 PRECEDING AND CURRENT ROW),
        NTILE(7) OVER (PARTITION BY g ORDER BY i) FROM b ORDER BY i",
    );
    for (i, row) in (0..6000i64).zip(&rows) {
        // The frame starts four rows back, or at the first row of the partition.
        let pos = i / 5;
        let third = pos.saturating_sub(4).max(0) + 2;
        let want = if third <= pos {
            Value::Int64(third * 5 + i % 5)
        } else {
            Value::Null
        };
        assert_eq!(row[1], want, "{i}");
        // 1200 rows: buckets 1 to 3 have 172 rows, the others 171.
        let bucket = if pos < 516 {
            pos / 172
        } else {
            3 + (pos - 516) / 171
        };
        assert_eq!(row[2], Value::Int64(bucket + 1), "{i}");
    }
    // 6000 rows over 900 values: 600 of them occur 7 times, 300 occur 6 times.
    let rows = check_modes(
        &db,
        "SELECT t FROM b EXCEPT ALL (SELECT t FROM b WHERE i < 5400) ORDER BY t",
    );
    assert_eq!(rows.len(), 600);
    let rows = check_modes(
        &db,
        "SELECT t FROM b INTERSECT ALL (SELECT t FROM b WHERE i < 1000) ORDER BY t",
    );
    assert_eq!(rows.len(), 1000);
}

#[test]
fn g7_search_cycle_and_row_limits_in_recursion() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(
        "CREATE TABLE tree (p INT, c INT);
        INSERT INTO tree VALUES (1, 5), (1, 2), (2, 9), (2, 3), (5, 6);
        CREATE TABLE g (a BIGINT, b BIGINT, c BIGINT, d BIGINT);
        INSERT INTO g VALUES (1, 1, 1, 2), (1, 2, 2, 1), (2, 1, 1, 1);",
    )
    .unwrap();
    let walk = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT c FROM r JOIN tree ON p = n)";
    let n = "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n)";
    check_all(
        &mut s,
        &[
            (&format!("{walk} SEARCH DEPTH FIRST BY n SET o SELECT n FROM r ORDER BY o"), "1;2;3;9;5;6"),
            (&format!("{walk} SEARCH BREADTH FIRST BY n SET o SELECT n, o FROM r ORDER BY o, n"), "1|0;2|1;5|1;3|2;6|2;9|2"),
            (
                "WITH RECURSIVE r(a, b) AS (SELECT CAST(1 AS BIGINT), CAST(1 AS BIGINT) UNION ALL
                SELECT g.c, g.d FROM r JOIN g ON r.a = g.a AND r.b = g.b)
                CYCLE a, b SET cyc USING path SELECT a, b, cyc, cardinality(path) FROM r ORDER BY 4",
                "1|1|f|1;1|2|f|2;2|1|f|3;1|1|t|4",
            ),
            // The recursion has no end. The limit stops it.
            (&format!("{n} SELECT x FROM n LIMIT 3"), "1;2;3"),
            (&format!("{n} SELECT x * 2 FROM n LIMIT 3 OFFSET 2"), "6;8;10"),
            (&format!("{n} SELECT x FROM n LIMIT 0"), ""),
        ],
    );
    let plan = compact(
        &mut s,
        &format!("EXPLAIN ANALYZE {n} SELECT x FROM n LIMIT 4"),
    );
    assert!(plan.contains("termination=row limit"), "{plan}");
    assert_eq!(s.last_exec_stats().recursive_rounds, 3);
    let limited = format!("{n} SELECT x FROM n LIMIT $1");
    let rows = query_rows(s.execute_params(&limited, &[Value::Int64(2)]).unwrap());
    assert_eq!(rows.len(), 2);
    // These need more than the first rows of the recursion, so they must not stop early.
    let small = "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 6)";
    check_all(
        &mut s,
        &[
            (
                &format!("{small} SELECT x FROM n ORDER BY x DESC LIMIT 1"),
                "6",
            ),
            (&format!("{small} SELECT x FROM n WHERE x > 4 LIMIT 1"), "5"),
            (&format!("{small} SELECT COUNT(*) FROM n LIMIT 1"), "6"),
            (
                &format!("{small} SELECT x, (SELECT COUNT(*) FROM n) FROM n LIMIT 1"),
                "1|6",
            ),
        ],
    );
    check_errors(
        &mut s,
        &[
            (
                &format!("{n} SELECT x FROM n ORDER BY x LIMIT 1"),
                "max_recursion_rounds",
            ),
            (
                &format!(
                    "{walk} CYCLE n SET c USING q SEARCH DEPTH FIRST BY n SET o SELECT * FROM r"
                ),
                "SEARCH",
            ),
            (
                &format!("{walk} SEARCH DEPTH FIRST BY zz SET o SELECT * FROM r"),
                "zz",
            ),
        ],
    );
}

#[test]
fn g7_nested_and_correlated_recursion() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(
        "CREATE TABLE e (a BIGINT, b BIGINT); INSERT INTO e VALUES (1, 2), (2, 3), (3, 1), (3, 4), (6, 6);
        CREATE TABLE v (n BIGINT); INSERT INTO v VALUES (1), (4), (6), (NULL), (4);",
    )
    .unwrap();
    let reach = "WITH RECURSIVE r(x) AS (SELECT v.n UNION SELECT e.b FROM r JOIN e ON e.a = r.x)";
    check_all(
        &mut s,
        &[
            // Outer rows with equal or NULL keys keep their own result rows.
            (
                &format!(
                    "SELECT v.n, q.c FROM v, LATERAL ({reach} SELECT COUNT(*) AS c FROM r) q ORDER BY 1"
                ),
                "1|4;4|1;4|1;6|1;~|1",
            ),
            (
                &format!("SELECT n FROM v WHERE EXISTS ({reach} SELECT 1 FROM r WHERE x = 3)"),
                "1",
            ),
            (
                &format!("SELECT n FROM v WHERE 1 IN ({reach} SELECT x FROM r) AND n = 1"),
                "1",
            ),
            (
                "SELECT v.n, q.x FROM v LEFT JOIN LATERAL (WITH RECURSIVE r(x) AS (
                SELECT v.n WHERE v.n > 1 UNION ALL SELECT x - 1 FROM r WHERE x > v.n - 1)
                SELECT MIN(x) AS x FROM r HAVING COUNT(*) > 0) q ON true ORDER BY 1",
                "1|~;4|3;4|3;6|5;~|~",
            ),
            // The aggregate returns a row for an empty input. Each outer row has to stop on
            // its own nonetheless, as the first empty frontier would.
            (
                "SELECT v.n, q.x FROM v, LATERAL (WITH RECURSIVE r(k, x) USING KEY (k) AS (
                SELECT 0, v.n UNION ALL SELECT 0, LEAST(MAX(x) + 1, 8) FROM r) SELECT x FROM r) q
                WHERE v.n > 1 ORDER BY 1, 2",
                "4|8;4|8;6|8",
            ),
            // Recursion inside the step of a keyed one, which restarts in every round.
            (
                "WITH RECURSIVE o(k, n) USING KEY (k) AS (SELECT 1, 0 UNION ALL
                SELECT o.k, o.n + (WITH RECURSIVE i(x) AS (SELECT p.n + 1 FROM recurring.o p
                UNION SELECT x + 1 FROM i WHERE x < 3) SELECT CAST(COUNT(*) AS INT) FROM i)
                FROM o WHERE o.n < 5) SELECT k, n FROM o",
                "1|5",
            ),
        ],
    );
    check_errors(
        &mut s,
        &[(
            "WITH RECURSIVE o(n) AS (SELECT 1 UNION SELECT * FROM (WITH RECURSIVE i(x) AS (
            SELECT n FROM o UNION SELECT x + 1 FROM i WHERE x < 3) SELECT x FROM i) q) SELECT * FROM o",
            "nested CTE cannot reference enclosing recursive CTE 'o'",
        )],
    );
}

#[test]
fn g7_array_sort_and_distinct_agree_between_scalar_and_vector_paths() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(
        "CREATE TABLE t (i INT, a INT[], f DOUBLE[]);
        INSERT INTO t VALUES (1, ARRAY[3, 1, NULL, 3, NULL, 2], ARRAY[0.0, -1.5, 0.0]),
            (2, ARRAY[]::INT[], NULL), (3, NULL, ARRAY[2.5]), (4, ARRAY[7], ARRAY[]::DOUBLE[]);",
    )
    .unwrap();
    check_all(
        &mut s,
        &[
            (
                "SELECT array_sort(a), array_distinct(a), array_sort(f) FROM t ORDER BY i",
                "[1,2,3,3,~,~]|[3,1,~,2]|[-1.5,0,0];[]|[]|~;~|~|[2.5];[7]|[7]|[]",
            ),
            (
                "SELECT array_sort(ARRAY[3, 1, NULL, 3]), array_distinct(ARRAY[3, 1, NULL, 3])",
                "[1,3,3,~]|[3,1,~]",
            ),
        ],
    );
}

#[test]
fn g7_select_into_creates_tables() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(ROW_TABLE).unwrap();
    s.execute("SELECT a, COUNT(*) AS n INTO counts FROM t GROUP BY a")
        .unwrap();
    s.execute("SELECT v INTO TEMP tmp FROM u UNION ALL SELECT v FROM un")
        .unwrap();
    check_all(
        &mut s,
        &[
            ("SELECT a, n FROM counts ORDER BY a", "1|2;2|2;~|1"),
            ("SELECT COUNT(*) FROM tmp", "4"),
        ],
    );
    check_errors(
        &mut s,
        &[
            ("SELECT 1 AS x INTO counts", "counts"),
            ("SELECT * FROM (SELECT 1 AS x INTO q) z", "top-level SELECT"),
        ],
    );
    drop(s);
    let mut s = dir.session();
    check_all(&mut s, &[("SELECT COUNT(*) FROM counts", "3")]);
    check_errors(&mut s, &[("SELECT * FROM tmp", "tmp")]);
}

#[test]
fn g7_merge_applies_the_first_matching_clause() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(
        "CREATE TABLE t (id INT PRIMARY KEY, q INT); CREATE TABLE src (id INT, d INT);
        INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40);
        INSERT INTO src VALUES (1, 5), (2, 0), (3, -1), (7, 70), (NULL, 1);",
    )
    .unwrap();
    let all = "SELECT id, q FROM t ORDER BY id";
    let merge = "MERGE INTO t USING src s ON t.id = s.id
        WHEN MATCHED AND s.d = 0 THEN DELETE
        WHEN MATCHED AND s.d < 0 THEN DO NOTHING
        WHEN MATCHED THEN UPDATE SET q = t.q + s.d
        WHEN NOT MATCHED AND s.id IS NOT NULL THEN INSERT (id, q) VALUES (s.id, s.d)
        WHEN NOT MATCHED BY SOURCE THEN UPDATE SET q = 0";
    let before = "1|10;2|20;3|30;4|40";
    s.execute("BEGIN").unwrap();
    assert!(matches!(
        s.execute(merge).unwrap(),
        SqlResult::Mutation { rows_affected: 4 }
    ));
    let after = "1|15;3|30;4|0;7|70";
    check_all(&mut s, &[(all, after)]);
    s.execute("ROLLBACK").unwrap();
    check_all(&mut s, &[(all, before)]);

    // Failures leave the table as it was.
    check_errors(
        &mut s,
        &[
            (
                "MERGE INTO t USING (SELECT 1 AS id FROM src) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET q = 1",
                "cannot affect row a second time",
            ),
            (
                "MERGE INTO t USING src s ON t.id = s.id AND s.d = 99
                WHEN NOT MATCHED AND s.id < 9 THEN INSERT VALUES (s.id, s.d)",
                "",
            ),
            (
                "MERGE INTO t USING src s ON t.id = s.id WHEN MATCHED THEN UPDATE SET nope = 1",
                "nope",
            ),
            (
                "MERGE INTO t USING src s ON t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (t.id, 1)",
                "t",
            ),
        ],
    );
    check_all(&mut s, &[(all, before)]);

    // A source row that writes nothing may match a target row that another one changes.
    s.execute(
        "MERGE INTO t USING (VALUES (1, 1), (1, 2)) s(id, d) ON t.id = s.id
        WHEN MATCHED AND s.d = 2 THEN UPDATE SET q = -1",
    )
    .unwrap();
    check_all(&mut s, &[(all, "1|-1;2|20;3|30;4|40")]);
    s.execute("UPDATE t SET q = 10 WHERE id = 1").unwrap();
    let rows = query_rows(
        s.execute_params(
            "MERGE INTO t USING (SELECT $1::INT AS id) s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET q = $2::INT
            WHEN NOT MATCHED THEN INSERT VALUES (s.id, $2::INT) RETURNING t.id, t.q",
            &[Value::Int32(9), Value::Int32(90)],
        )
        .unwrap(),
    );
    assert_eq!(rows, vec![vec![Value::Int32(9), Value::Int32(90)]]);
    s.execute("DELETE FROM t WHERE id = 9").unwrap();

    // A view over the target follows, and so does a temporary target.
    s.execute("CREATE MATERIALIZED VIEW total AS SELECT SUM(q) AS q FROM t")
        .unwrap();
    s.execute("CREATE TEMP TABLE tt AS SELECT * FROM t")
        .unwrap();
    s.execute(&merge.replace("t.", "tt.").replace("INTO t ", "INTO tt "))
        .unwrap();
    s.execute(merge).unwrap();
    check_all(
        &mut s,
        &[
            (all, after),
            ("SELECT id, q FROM tt ORDER BY id", after),
            ("SELECT q FROM total", "115"),
        ],
    );
    drop(s);
    check_all(
        &mut dir.session(),
        &[(all, after), ("SELECT q FROM total", "115")],
    );
}

#[test]
fn nullif_works_with_arrays() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, x VARCHAR[]); \
         INSERT INTO t VALUES (1, ARRAY['a']), (2, NULL), (3, ARRAY['b', NULL]), (4, ARRAY['a'])",
    )
    .unwrap();
    let sql = "SELECT id FROM (SELECT id, NULLIF(x, ARRAY['a']) AS y FROM t) q \
               WHERE y IS NULL ORDER BY id";
    let id = |id| vec![Value::Int64(id)];
    assert_eq!(query_rows(s.execute(sql).unwrap()), [id(1), id(2), id(4)]);
    let sql = "SELECT CARDINALITY(NULLIF(x, ARRAY['a'])) FROM t WHERE id = 3";
    assert_eq!(query_rows(s.execute(sql).unwrap()), [id(2)]);
}

/// Run each statement, which has to fail with a message that contains `expected`.
fn check_refused(s: &mut SqlSession, expected: &str, statements: &[&str]) {
    for sql in statements {
        match s.execute(sql) {
            Ok(result) => panic!("{sql}: accepted with {result:?}"),
            Err(e) => assert!(e.to_string().contains(expected), "{sql}: {e}"),
        }
    }
}

#[test]
fn a_statement_with_a_schema_does_not_touch_the_table_of_that_name() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(
        "CREATE TABLE t (id INT PRIMARY KEY, x INT);
         CREATE INDEX t_x ON t (x);
         CREATE VIEW v AS SELECT id FROM t;
         INSERT INTO t VALUES (1, 10), (2, 20)",
    )
    .unwrap();
    check_refused(
        &mut s,
        "schemas are not supported",
        &[
            "DROP TABLE staging.t",
            "DROP TABLE IF EXISTS staging.t",
            "DROP VIEW staging.v",
            "DROP INDEX staging.t_x",
            "TRUNCATE staging.t",
            "DELETE FROM staging.t",
            "UPDATE staging.t SET x = 0",
            "INSERT INTO staging.t VALUES (3, 30)",
            "ALTER TABLE staging.t ADD COLUMN y INT",
            "ALTER TABLE staging.t RENAME TO u",
            "CREATE TABLE staging.u (id INT)",
            "CREATE TABLE staging.u AS SELECT 1 AS id",
            "CREATE VIEW staging.w AS SELECT 1 AS id",
            "CREATE MATERIALIZED VIEW staging.w AS SELECT id FROM t",
            "CREATE INDEX i ON staging.t (x)",
            "SELECT * FROM staging.t",
            "SELECT * FROM db.public.t",
            "SELECT staging.abs(id) FROM t",
            "MERGE INTO staging.t USING v ON t.id = v.id WHEN MATCHED THEN DELETE",
        ],
    );
    // Everything is in `public`, as in PostgreSQL.
    s.execute("UPDATE public.t SET x = 21 WHERE id = 2")
        .unwrap();
    check_all(
        &mut s,
        &[
            ("SELECT id, x FROM public.t ORDER BY id", "1|10;2|21"),
            ("SELECT id FROM public.v ORDER BY id", "1;2"),
            ("WITH t AS (SELECT 7 AS id) SELECT id FROM t", "7"),
            (
                "WITH t AS (SELECT 7 AS id) SELECT id FROM public.t ORDER BY id",
                "1;2",
            ),
        ],
    );
}

#[test]
fn a_clause_that_is_not_supported_is_an_error() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute_batch(
        "CREATE TABLE t (id INT, s VARCHAR);
         INSERT INTO t VALUES (1, 'a%b'), (2, 'acb'), (3, ' x ')",
    )
    .unwrap();
    check_refused(
        &mut s,
        "support",
        &[
            "SELECT id FROM t ORDER BY id FETCH FIRST 1 ROWS ONLY",
            "SELECT id FROM (SELECT id FROM t FETCH FIRST 1 ROWS ONLY) q",
            "WITH RECURSIVE r AS (SELECT 1 AS n UNION SELECT n + 1 FROM r WHERE n < 3 \
             FETCH FIRST 1 ROWS ONLY) SELECT n FROM r",
            "SELECT id FROM t FOR UPDATE",
            "SELECT id FROM t FOR SHARE",
            "SELECT id FROM t WHERE s LIKE 'a!%b' ESCAPE '!'",
            "SELECT id FROM t WHERE s NOT ILIKE 'a!%b' ESCAPE '!'",
            "SELECT TRIM(LEADING FROM s) FROM t",
            "SELECT TRIM(TRAILING 'b' FROM s) FROM t",
            "SELECT TRIM('a' FROM s) FROM t",
            "SELECT id FROM t ORDER BY id USING >",
            "SELECT array_agg(id ORDER BY id USING >) FROM t",
            "SELECT row_number() OVER (ORDER BY id USING >) FROM t",
            "SELECT mode() WITHIN GROUP (ORDER BY id USING >) FROM t",
            "SELECT id FROM t QUALIFY row_number() OVER (ORDER BY id) = 1",
            "SELECT TOP 1 id FROM t",
            "SELECT id FROM t CONNECT BY id = 1",
            "SELECT id FROM t LATERAL VIEW explode(s) x",
        ],
    );
    check_refused(
        &mut s,
        "a JOIN needs ON",
        &[
            "SELECT count(*) FROM t JOIN t b",
            "SELECT count(*) FROM t LEFT JOIN t b",
            "SELECT count(*) FROM t FULL JOIN t b",
        ],
    );
    check_all(
        &mut s,
        &[
            ("SELECT count(*) FROM t CROSS JOIN t b", "9"),
            (r"SELECT id FROM t WHERE s LIKE 'a\%b' ESCAPE '\'", "1"),
            (r"SELECT id FROM t WHERE s LIKE 'a\%b'", "1"),
            (
                "SELECT TRIM(BOTH FROM s), TRIM(s) FROM t WHERE id = 3",
                "x|x",
            ),
            ("SELECT id FROM t ORDER BY id ASC LIMIT 1", "1"),
        ],
    );
}

#[test]
fn an_option_without_effect_is_refused_for_a_table_and_its_columns() {
    let dir = TestDir::new();
    let mut s = dir.session();
    s.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    check_refused(
        &mut s,
        "not supported",
        &[
            "CREATE TABLE u (a INT CHECK (a > 0))",
            "CREATE TABLE u (a INT REFERENCES t (id))",
            "CREATE TABLE u (a INT GENERATED ALWAYS AS (1) STORED)",
            "CREATE TABLE u (a INT GENERATED ALWAYS AS IDENTITY)",
            "CREATE TABLE u (a VARCHAR COLLATE \"C\")",
            "ALTER TABLE t ADD COLUMN a INT CHECK (a > 0)",
            "CREATE TABLE u (a INT) INHERITS (t)",
            "CREATE TABLE u (a INT) PARTITION BY RANGE (a)",
            "CREATE TABLE u (a INT) WITH (fillfactor = 70)",
            "CREATE TABLE u (a INT) TABLESPACE x",
            "CREATE TABLE u (LIKE t)",
            "CREATE UNLOGGED TABLE u (a INT)",
        ],
    );
    s.execute("CREATE TABLE u (a INT NOT NULL DEFAULT 1 UNIQUE, b INT NULL)")
        .unwrap();
}
