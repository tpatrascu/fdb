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
