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

    // 6. DBSP-1: reject table functions in materialized views with ViewNotIncremental.
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW mv_gs AS SELECT g FROM generate_series(1, 5) AS g"),
        Err(Error::ViewNotIncremental(_))
    ));
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW mv_un AS SELECT u FROM unnest(ARRAY[1, 2]) AS u"),
        Err(Error::ViewNotIncremental(_))
    ));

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

    // 4. DBSP-1: reject ARRAY_AGG / STRING_AGG in materialized views with ViewNotIncremental.
    assert!(matches!(
        s.execute("CREATE MATERIALIZED VIEW mv_aa AS SELECT g, ARRAY_AGG(v) FROM t GROUP BY g"),
        Err(Error::ViewNotIncremental(_))
    ));
    assert!(matches!(
        s.execute(
            "CREATE MATERIALIZED VIEW mv_sa AS SELECT g, STRING_AGG(lbl, ',') FROM t GROUP BY g"
        ),
        Err(Error::ViewNotIncremental(_))
    ));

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
