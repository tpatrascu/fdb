use std::path::PathBuf;
use std::sync::Arc;

use fdb::exec::extract_value_at;
use fdb::{
    CdcEntry, CdcReadEvent, CdcSubscription, CdcTableSubscription, Database, DbConfig, Error,
    SqlResult, SqlSession, Value, ViewRefreshMode,
};

fn session(tag: &str) -> (PathBuf, SqlSession) {
    let path = std::env::temp_dir().join(format!("fdb_sql_numeric_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Database::open(&path, DbConfig::default()).unwrap();
    (path, SqlSession::new(Arc::new(db)))
}

fn rows(result: SqlResult) -> Vec<Vec<Value>> {
    match result {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected query result, got {other:?}"),
    }
}

fn query(session: &mut SqlSession, sql: &str) -> Vec<Vec<Value>> {
    rows(session.execute(sql).unwrap())
}

#[test]
fn float_text_preserves_width_and_nan_sign() {
    let (path, mut s) = session("float_text");
    assert_eq!(
        query(
            &mut s,
            "SELECT CAST(CAST('0.1' AS REAL) AS VARCHAR), CAST(CAST('-NaN' AS REAL) AS VARCHAR), CAST(CAST('-NaN' AS DOUBLE) AS VARCHAR)"
        ),
        vec![vec![
            Value::VarChar("0.1".into()),
            Value::VarChar("-NaN".into()),
            Value::VarChar("-NaN".into()),
        ]]
    );
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

/// The binder looks for an expression among the aggregates, the groups and the selected columns.
#[test]
fn expressions_with_other_zeros_differ_and_with_the_same_nan_are_equal() {
    let (path, mut s) = session("literals");
    s.execute_batch("CREATE TABLE t (f DOUBLE); INSERT INTO t VALUES (NULL)")
        .unwrap();
    let text = |s: &mut SqlSession, sql: &str| -> Vec<Vec<String>> {
        let text = |value: &Value| match value {
            Value::Float64(v) => format!("{v:?} {}", v.is_sign_negative()),
            other => panic!("{other:?}"),
        };
        let rows = query(s, sql);
        rows.iter().map(|r| r.iter().map(text).collect()).collect()
    };
    let (zero, minus_zero) = ("COALESCE(f, DOUBLE '0.0')", "COALESCE(f, DOUBLE '-0.0')");
    let both = [["0.0 false", "-0.0 true"]];
    for sql in [
        format!("SELECT MIN({zero}), MIN({minus_zero}) FROM t"),
        format!("SELECT {zero}, {minus_zero} FROM t GROUP BY {zero}, {minus_zero}"),
        format!("SELECT MIN({zero}) OVER (), MIN({minus_zero}) OVER () FROM t"),
    ] {
        assert_eq!(text(&mut s, &sql), both, "{sql}");
    }
    let wrong = format!("SELECT {minus_zero} FROM t GROUP BY {zero}");
    let error = s.execute(&wrong).unwrap_err().to_string();
    assert!(error.contains("GROUP BY"), "{error}");

    let nan = "COALESCE(f, DOUBLE 'NaN')";
    for sql in [
        format!("SELECT {nan} FROM t GROUP BY {nan}"),
        format!("SELECT DISTINCT {nan} FROM t ORDER BY {nan}"),
        format!("SELECT (SELECT {nan}) FROM t GROUP BY {nan}"),
    ] {
        assert_eq!(text(&mut s, &sql), [["NaN false"]], "{sql}");
    }
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn mixed_numeric_predicates_match_scalar_comparisons() {
    let (path, mut s) = session("predicates");
    s.execute("CREATE TABLE t (i BIGINT, u UINT64, f REAL)")
        .unwrap();
    s.execute("INSERT INTO t VALUES (3, 3, 1), (4, 4, 2), (NULL, NULL, NULL), (9007199254740993, 18446744073709551615, 3)").unwrap();
    assert!(query(&mut s, "SELECT i FROM t WHERE i = 3.5").is_empty());
    assert_eq!(
        query(&mut s, "SELECT i FROM t WHERE 3.5 > i"),
        vec![vec![Value::Int64(3)]]
    );
    assert_eq!(
        query(&mut s, "SELECT i FROM t WHERE u <= 3.5"),
        vec![vec![Value::Int64(3)]]
    );
    assert!(query(&mut s, "SELECT i FROM t WHERE f = 1.00000001").is_empty());
    assert_eq!(
        query(&mut s, "SELECT i FROM t WHERE f < 1.00000001"),
        vec![vec![Value::Int64(3)]]
    );
    assert!(query(&mut s, "SELECT i FROM t WHERE i = 9007199254740992.0").is_empty());
    assert_eq!(
        query(
            &mut s,
            "SELECT i > 9007199254740992.0, u > -1 FROM t WHERE i > 8000000000000000"
        ),
        vec![vec![Value::Bool(true), Value::Bool(true)]]
    );
    let prepared = s
        .prepare("SELECT i FROM t WHERE i != $1 AND i < 10 ORDER BY i")
        .unwrap();
    assert_eq!(
        rows(
            s.execute_prepared(&prepared, &[Value::Float64(3.5)])
                .unwrap()
        ),
        vec![vec![Value::Int64(3)], vec![Value::Int64(4)]]
    );
    s.execute("CREATE TABLE floats (f DOUBLE)").unwrap();
    let insert = s
        .prepare("INSERT INTO floats VALUES ($1), ($2), ($3), ($4)")
        .unwrap();
    s.execute_prepared(
        &insert,
        &[
            Value::Float64(-0.0),
            Value::Float64(0.0),
            Value::Float64(f64::INFINITY),
            Value::Float64(f64::NAN),
        ],
    )
    .unwrap();
    assert_eq!(
        query(&mut s, "SELECT _row_id FROM floats WHERE f = 0"),
        vec![vec![Value::UInt64(2)]]
    );
    let nan = s
        .prepare("SELECT _row_id FROM floats WHERE f > $1")
        .unwrap();
    assert_eq!(
        rows(
            s.execute_prepared(&nan, &[Value::Float64(f64::INFINITY)])
                .unwrap()
        ),
        vec![vec![Value::UInt64(4)]]
    );
    s.execute("CREATE TABLE narrow_floats (f REAL)").unwrap();
    let insert = s
        .prepare("INSERT INTO narrow_floats VALUES ($1), ($2)")
        .unwrap();
    s.execute_prepared(
        &insert,
        &[
            Value::Float32(f32::from_bits(0x7f80_0001)),
            Value::Float32(f32::from_bits(0x7f80_0002)),
        ],
    )
    .unwrap();
    let between_nan_payloads = Value::Float64(f64::from_bits(0x7ff0_0000_2000_0001));
    let comparison = s
        .prepare("SELECT f < $1 FROM narrow_floats ORDER BY _row_id")
        .unwrap();
    let filter = s
        .prepare("SELECT _row_id FROM narrow_floats WHERE f < $1")
        .unwrap();
    assert_eq!(
        rows(
            s.execute_prepared(&comparison, std::slice::from_ref(&between_nan_payloads))
                .unwrap()
        ),
        vec![vec![Value::Bool(true)], vec![Value::Bool(false)]],
    );
    assert_eq!(
        rows(
            s.execute_prepared(&filter, &[between_nan_payloads])
                .unwrap()
        ),
        vec![vec![Value::UInt64(1)]],
    );
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn row_id_fast_paths_keep_comparison_semantics_for_reads_and_writes() {
    let (path, mut s) = session("rowid");
    s.execute("CREATE TABLE t (n INT)").unwrap();
    s.execute("INSERT INTO t VALUES (10), (20)").unwrap();
    let get = s.prepare("SELECT n FROM t WHERE _row_id = $1").unwrap();
    let update = s
        .prepare("UPDATE t SET n = 30 WHERE _row_id = $1 RETURNING n")
        .unwrap();
    let delete = s
        .prepare("DELETE FROM t WHERE _row_id = $1 RETURNING n")
        .unwrap();
    for stmt in [&get, &update, &delete] {
        assert!(rows(s.execute_prepared(stmt, &[Value::Float64(1.5)]).unwrap()).is_empty());
    }
    assert_eq!(
        rows(s.execute_prepared(&get, &[Value::Float64(1.0)]).unwrap()),
        vec![vec![Value::Int32(10)]]
    );
    assert_eq!(
        query(&mut s, "SELECT n FROM t WHERE _row_id < 1.9"),
        vec![vec![Value::Int32(10)]]
    );
    assert_eq!(
        query(&mut s, "SELECT n FROM t WHERE _row_id > 1.1"),
        vec![vec![Value::Int32(20)]]
    );
    assert_eq!(
        query(&mut s, "SELECT n FROM t WHERE _row_id <= 1.1"),
        vec![vec![Value::Int32(10)]]
    );
    assert!(query(&mut s, "SELECT n FROM t WHERE _row_id >= 1.1 AND n = 10").is_empty());
    assert_eq!(
        query(&mut s, "SELECT n FROM t ORDER BY _row_id"),
        vec![vec![Value::Int32(10)], vec![Value::Int32(20)]]
    );
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn row_id_range_reports_incompatible_bound() {
    let (path, mut s) = session("rowid_range");
    s.execute("CREATE TABLE t (n INT)").unwrap();
    s.execute("INSERT INTO t VALUES (10), (20), (30)").unwrap();

    let result = s.execute("SELECT * FROM t WHERE _row_id >= 'abc' AND _row_id < 0");
    assert!(
        matches!(&result, Err(Error::SqlExec(message)) if message == "cannot compare UINT64 and VARCHAR"),
        "unexpected result {result:?}"
    );
    assert_eq!(
        query(
            &mut s,
            "SELECT n FROM t WHERE _row_id > 1.5 AND _row_id <= 2.0"
        ),
        vec![vec![Value::Int32(20)]]
    );

    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn pushed_view_filters_preserve_fractional_comparisons_and_null_logic() {
    let (path, mut s) = session("view_filters");
    s.execute("CREATE TABLE t (n BIGINT, blocked BOOL, name VARCHAR NOT NULL)")
        .unwrap();
    s.execute(
        "INSERT INTO t VALUES (3, NULL, 'first'), (4, NULL, 'larger'), (NULL, false, 'unknown')",
    )
    .unwrap();
    let filter = "WHERE blocked = true OR n < 3.5";
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW v AS SELECT DISTINCT name FROM t {filter}"
    ))
    .unwrap();
    let first = vec![vec![Value::VarChar("first".into())]];
    assert_eq!(
        query(&mut s, &format!("SELECT DISTINCT name FROM t {filter}")),
        first
    );
    assert_eq!(query(&mut s, "SELECT name FROM v"), first);
    s.execute("INSERT INTO t VALUES (2, NULL, 'new'), (NULL, true, 'override')")
        .unwrap();
    s.execute("UPDATE t SET n = 5 WHERE name = 'first'")
        .unwrap();
    let expected = vec![
        vec![Value::VarChar("new".into())],
        vec![Value::VarChar("override".into())],
    ];
    assert_eq!(
        query(
            &mut s,
            &format!("SELECT DISTINCT name FROM t {filter} ORDER BY name")
        ),
        expected
    );
    assert_eq!(query(&mut s, "SELECT name FROM v ORDER BY name"), expected);
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn timestamp_coercion_checks_calendar_dates_and_epoch_range() {
    let (path, mut s) = session("timestamp");
    for invalid in [
        "2026-02-30",
        "2025-02-29",
        "1900-02-29",
        "2026-04-31",
        "9223372036854775807-01-01",
    ] {
        assert!(
            matches!(
                s.execute(&format!("SELECT CAST('{invalid}' AS TIMESTAMP)")),
                Err(Error::SqlExec(_))
            ),
            "accepted {invalid}"
        );
    }
    assert_eq!(
        query(
            &mut s,
            "SELECT CAST('2000-02-29' AS TIMESTAMP), CAST('1969-12-31T23:59:59.999999Z' AS TIMESTAMP), CAST('1970-01-01' AS TIMESTAMP)"
        ),
        vec![vec![
            Value::Timestamp(951782400000000),
            Value::Timestamp(-1),
            Value::Timestamp(0)
        ]]
    );
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn float_to_integer_conversion_checks_bounds_for_both_precisions() {
    let (path, mut s) = session("casts");
    for sql in [
        "SELECT CAST(1.0e20 AS INT32)",
        "SELECT CAST(CAST('NaN' AS REAL) AS INT64)",
        "SELECT CAST(CAST('Infinity' AS DOUBLE) AS UINT64)",
        "SELECT CAST(9223372036854775808.0 AS INT64)",
        "SELECT CAST(18446744073709551616.0 AS UINT64)",
        "SELECT CAST(CAST(2147483648.0 AS REAL) AS INT32)",
        "SELECT CAST(-0.5 AS UINT64)",
    ] {
        assert!(
            matches!(s.execute(sql), Err(Error::SqlExec(_))),
            "accepted {sql}"
        );
    }
    assert_eq!(
        query(
            &mut s,
            "SELECT CAST(-9223372036854775808.0 AS INT64), CAST(2147483647.4 AS INT32), CAST(-1.9 AS INT64), CAST(CAST(5.5 AS REAL) AS UINT64)"
        ),
        vec![vec![
            Value::Int64(i64::MIN),
            Value::Int32(i32::MAX),
            Value::Int64(-2),
            Value::UInt64(6)
        ]]
    );
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn prepared_hash_joins_match_runtime_numeric_keys_and_preserve_left_nulls() {
    let (path, mut s) = session("hash_join");
    s.execute("CREATE TABLE li (k UINT64 NOT NULL)").unwrap();
    s.execute("CREATE TABLE ri (active BOOL NOT NULL, name VARCHAR NOT NULL)")
        .unwrap();
    s.execute("INSERT INTO li VALUES (7), (8), (18446744073709551615)")
        .unwrap();
    s.execute("INSERT INTO ri VALUES (true, 'yes'), (false, 'no')")
        .unwrap();
    let join = s.prepare("SELECT li.k, ri.name FROM li LEFT JOIN ri ON li.k = CASE WHEN ri.active THEN $1 ELSE $2 END ORDER BY li.k").unwrap();
    let params = [Value::Int64(7), Value::Float32(8.0)];
    assert_eq!(
        rows(s.execute_prepared(&join, &params).unwrap()),
        vec![
            vec![Value::UInt64(7), Value::VarChar("yes".into())],
            vec![Value::UInt64(8), Value::VarChar("no".into())],
            vec![Value::UInt64(u64::MAX), Value::Null]
        ]
    );
    let params = [Value::Null, Value::UInt64(u64::MAX)];
    assert_eq!(
        rows(s.execute_prepared(&join, &params).unwrap()),
        vec![
            vec![Value::UInt64(7), Value::Null],
            vec![Value::UInt64(8), Value::Null],
            vec![Value::UInt64(u64::MAX), Value::VarChar("no".into())]
        ]
    );
    let mixed = s.prepare("SELECT ri.name FROM li JOIN ri ON li.k = COALESCE(NULLIF($1, $2), CASE WHEN ri.active THEN $3 ELSE $4 END) ORDER BY ri.name").unwrap();
    assert_eq!(
        rows(
            s.execute_prepared(
                &mixed,
                &[
                    Value::Int32(1),
                    Value::Int64(1),
                    Value::Int64(7),
                    Value::Float64(8.0)
                ]
            )
            .unwrap()
        ),
        vec![
            vec![Value::VarChar("no".into())],
            vec![Value::VarChar("yes".into())]
        ]
    );
    let partially_typed = s.prepare("SELECT ri.name FROM li JOIN ri ON li.k = CASE WHEN ri.active THEN CAST($1 AS UINT64) ELSE $2 END").unwrap();
    assert_eq!(
        rows(
            s.execute_prepared(&partially_typed, &[Value::Int64(7), Value::Float64(8.5)])
                .unwrap()
        ),
        vec![vec![Value::VarChar("yes".into())]],
    );
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn substring_intersects_the_signed_window_and_checks_length() {
    let (path, mut s) = session("substring");
    assert_eq!(
        query(
            &mut s,
            "SELECT SUBSTRING('héllo', -1, 3), SUBSTRING('héllo', 0, 3), SUBSTRING('héllo', -1, 1), SUBSTRING('héllo', -1), SUBSTRING('héllo', 2, 9223372036854775807), SUBSTRING('héllo', 50, NULL)"
        ),
        vec![vec![
            Value::VarChar("h".into()),
            Value::VarChar("hé".into()),
            Value::VarChar("".into()),
            Value::VarChar("héllo".into()),
            Value::VarChar("éllo".into()),
            Value::Null
        ]]
    );
    assert!(matches!(
        s.execute("SELECT SUBSTRING('hello', 50, -1)"),
        Err(Error::SqlExec(_))
    ));
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn unsigned_bigint_aliases_preserve_the_full_range() {
    let (path, mut s) = session("unsigned_aliases");
    for (i, ty) in [
        "BIGINT UNSIGNED",
        "UBIGINT",
        "UINT64",
        "U64",
        "INT8 UNSIGNED",
    ]
    .into_iter()
    .enumerate()
    {
        s.execute(&format!("CREATE TABLE t{i} (u {ty})")).unwrap();
        s.execute(&format!("INSERT INTO t{i} VALUES (18446744073709551615)"))
            .unwrap();
        assert_eq!(
            query(
                &mut s,
                &format!("SELECT u, CAST('9223372036854775808' AS {ty}) FROM t{i}")
            ),
            vec![vec![Value::UInt64(u64::MAX), Value::UInt64(1 << 63)]],
            "{ty}"
        );
        for invalid in ["-1", "'18446744073709551616'"] {
            assert!(
                s.execute(&format!("SELECT CAST({invalid} AS {ty})"))
                    .is_err()
            );
            assert!(
                s.execute(&format!("INSERT INTO t{i} VALUES ({invalid})"))
                    .is_err()
            );
        }
    }
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn interval_literals_and_checked_timestamp_arithmetic_gate() {
    let (path, mut s) = session("interval_ts_arith");

    // 1. §13.1 literals, singular/plural units, single-field qualifiers, negative & fractional values,
    //    and both i64 limits.
    assert_eq!(
        query(
            &mut s,
            "SELECT \
                INTERVAL '1 hour', \
                INTERVAL '30 seconds', \
                INTERVAL '7 days', \
                -INTERVAL '2 minutes', \
                INTERVAL '-1.5 seconds', \
                INTERVAL '+250 milliseconds', \
                INTERVAL '0.125 days', \
                INTERVAL '1.000 microseconds', \
                INTERVAL '30' SECOND, \
                INTERVAL 30 SECOND, \
                INTERVAL -30 SECOND, \
                INTERVAL '1.5' HOUR, \
                INTERVAL '9223372036854775807 microseconds', \
                INTERVAL '-9223372036854775808 microseconds'"
        ),
        vec![vec![
            Value::Int64(3_600_000_000),
            Value::Int64(30_000_000),
            Value::Int64(604_800_000_000),
            Value::Int64(-120_000_000),
            Value::Int64(-1_500_000),
            Value::Int64(250_000),
            Value::Int64(10_800_000_000),
            Value::Int64(1),
            Value::Int64(30_000_000),
            Value::Int64(30_000_000),
            Value::Int64(-30_000_000),
            Value::Int64(5_400_000_000),
            Value::Int64(i64::MAX),
            Value::Int64(i64::MIN),
        ]]
    );

    // 2. Pre-epoch arithmetic, direct subtraction with i64::MIN, duration ± duration,
    //    duration + ts, ts1 - ts2, and typed NULLs.
    assert_eq!(
        query(
            &mut s,
            "SELECT \
                TIMESTAMP '1969-12-31 23:59:59' + INTERVAL '2 seconds', \
                INTERVAL '2 seconds' + TIMESTAMP '1969-12-31 23:59:59', \
                TIMESTAMP '1970-01-01 00:00:01' - INTERVAL '2 seconds', \
                TIMESTAMP '1970-01-01 00:00:01' - TIMESTAMP '1969-12-31 23:59:59', \
                INTERVAL '1 minute' + INTERVAL '30 seconds', \
                INTERVAL '1 minute' - INTERVAL '90 seconds', \
                CAST(-1 AS TIMESTAMP) - INTERVAL '-9223372036854775808 microseconds', \
                CAST('-9223372036854775808' AS TIMESTAMP) - INTERVAL '-9223372036854775808 microseconds', \
                CAST(NULL AS TIMESTAMP) + INTERVAL '1 hour', \
                CAST(NULL AS TIMESTAMP) - INTERVAL '1 hour', \
                TIMESTAMP '1970-01-01 00:00:00' - CAST(NULL AS TIMESTAMP), \
                TIMESTAMP '1970-01-01 00:00:00' + COALESCE(NULL, INTERVAL '5 seconds'), \
                TIMESTAMP '1970-01-01 00:00:00' + CASE WHEN false THEN INTERVAL '1 second' ELSE NULL END"
        ),
        vec![vec![
            Value::Timestamp(1_000_000),
            Value::Timestamp(1_000_000),
            Value::Timestamp(-1_000_000),
            Value::Int64(2_000_000),
            Value::Int64(90_000_000),
            Value::Int64(-30_000_000),
            Value::Timestamp(i64::MAX),
            Value::Timestamp(0),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Timestamp(5_000_000),
            Value::Null,
        ]]
    );

    // 3. CTE, subquery, and CASE/COALESCE duration-to-BIGINT exposure rules.
    assert_eq!(
        query(
            &mut s,
            "WITH d AS (SELECT INTERVAL '1 minute' AS dur) \
             SELECT dur + 1, CASE WHEN dur > 0 THEN INTERVAL '2 seconds' ELSE 0 END \
             FROM d"
        ),
        vec![vec![Value::Int64(60_000_001), Value::Int64(2_000_000)]]
    );

    // 4. Bind-time rejections (invalid literals, units, types, ambiguous params).
    let invalid_sql = [
        "SELECT INTERVAL '0.5 microseconds'",
        "SELECT INTERVAL '0.0005 milliseconds'",
        "SELECT INTERVAL '1 month'",
        "SELECT INTERVAL '1 year'",
        "SELECT INTERVAL '1 week'",
        "SELECT INTERVAL '1 day 2 hours'",
        "SELECT INTERVAL '1' DAY TO SECOND",
        "SELECT INTERVAL '1' SECOND(3)",
        "SELECT INTERVAL '9223372036854775808 microseconds'",
        "SELECT INTERVAL '-9223372036854775809 microseconds'",
        "SELECT INTERVAL '106751992 days'",
        "SELECT TIMESTAMP '1970-01-01 00:00:00' + 1",
        "SELECT 1 + TIMESTAMP '1970-01-01 00:00:00'",
        "SELECT TIMESTAMP '1970-01-01 00:00:00' + TIMESTAMP '1970-01-01 00:00:00'",
        "SELECT TIMESTAMP '1970-01-01 00:00:00' - 1",
        "SELECT INTERVAL '1 minute' - TIMESTAMP '1970-01-01 00:00:00'",
        "SELECT INTERVAL '1 minute' + 1",
        "SELECT INTERVAL '1 minute' * 2",
        "CREATE TABLE bad_iv (d INTERVAL)",
        "SELECT CAST(1 AS INTERVAL)",
        "SELECT TIMESTAMP '1970-01-01 00:00:00' + $1",
        "SELECT TIMESTAMP '1970-01-01 00:00:00' - $1",
        "SELECT $1 + INTERVAL '1 hour'",
        "SELECT $1 - INTERVAL '1 hour'",
        "WITH d AS (SELECT INTERVAL '1 minute' AS dur) SELECT TIMESTAMP '1970-01-01 00:00:00' + dur FROM d",
        "SELECT TIMESTAMP '1970-01-01 00:00:00' + CASE WHEN true THEN INTERVAL '1 second' ELSE 0 END",
    ];
    for bad in invalid_sql {
        assert!(
            matches!(s.execute(bad), Err(Error::SqlPlan(_))),
            "expected SqlPlan error for: {bad}"
        );
    }

    // 5. Table for point, prepared, DML, grouped, short-circuit, vector, CDC, and MV checks.
    s.execute(
        "CREATE TABLE events (id BIGINT PRIMARY KEY, ok BOOL, ts TIMESTAMP, ts2 TIMESTAMP, note VARCHAR)",
    )
    .unwrap();
    s.execute(
        "INSERT INTO events VALUES \
            (1, true, TIMESTAMP '1970-01-01 00:00:00' + INTERVAL '1 hour', TIMESTAMP '1970-01-01 00:00:00', 'ok1'), \
            (2, false, CAST(9223372036854775807 AS TIMESTAMP), TIMESTAMP '1970-01-01 00:00:00', 'max_ts'), \
            (3, true, TIMESTAMP '1969-12-31 23:59:30', TIMESTAMP '1970-01-01 00:00:00', 'pre_epoch'), \
            (4, true, NULL, TIMESTAMP '1970-01-01 00:00:00', 'null_ts')",
    )
    .unwrap();

    // Dynamic interval text rejected against real column too.
    assert!(matches!(
        s.execute("SELECT INTERVAL note SECOND FROM events"),
        Err(Error::SqlPlan(_))
    ));

    // Selected-out overflow in AND, OR, CASE, COALESCE, plus constant overflow kept un-folded for inactive branch.
    assert_eq!(
        query(
            &mut s,
            "SELECT id, \
                CASE WHEN ok THEN ts + INTERVAL '30 seconds' ELSE TIMESTAMP '1970-01-01 00:00:00' END, \
                COALESCE(CASE WHEN ok THEN NULL ELSE TIMESTAMP '1970-01-01 00:00:00' END, ts + INTERVAL '30 seconds'), \
                CASE WHEN false THEN -INTERVAL '-9223372036854775808 microseconds' ELSE INTERVAL '1 second' END \
             FROM events \
             WHERE ok AND (ts + INTERVAL '1 hour' > TIMESTAMP '1969-01-01 00:00:00') \
             ORDER BY id"
        ),
        vec![
            vec![
                Value::Int64(1),
                Value::Timestamp(3_630_000_000),
                Value::Timestamp(3_630_000_000),
                Value::Int64(1_000_000),
            ],
            vec![
                Value::Int64(3),
                Value::Timestamp(0),
                Value::Timestamp(0),
                Value::Int64(1_000_000),
            ],
        ]
    );
    assert_eq!(
        query(
            &mut s,
            "SELECT id FROM events WHERE (NOT ok) OR (ts + INTERVAL '1 hour' > TIMESTAMP '1970-01-01 00:00:00') ORDER BY id"
        ),
        vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)],
        ]
    );

    // Active overflow fails with SqlExec.
    assert!(matches!(
        s.execute("SELECT ts + INTERVAL '1 microsecond' FROM events WHERE id = 2"),
        Err(Error::SqlExec(_))
    ));

    // Point PK lookup vs vector query vs prepared statement (with explicit CAST($1 AS TIMESTAMP)).
    let point = query(
        &mut s,
        "SELECT ts + INTERVAL '30 seconds', ts - ts2 FROM events WHERE id = 1",
    );
    let vector = query(
        &mut s,
        "SELECT ts + INTERVAL '30 seconds', ts - ts2 FROM events WHERE id + 0 = 1",
    );
    assert_eq!(point, vector);
    assert_eq!(
        point,
        vec![vec![
            Value::Timestamp(3_630_000_000),
            Value::Int64(3_600_000_000),
        ]]
    );

    let prep = s
        .prepare(
            "SELECT id, CAST($1 AS TIMESTAMP) + INTERVAL '1 minute', ts - CAST($1 AS TIMESTAMP) \
             FROM events WHERE id = 1",
        )
        .unwrap();
    assert_eq!(
        rows(
            s.execute_prepared(&prep, &[Value::Timestamp(1_000_000)])
                .unwrap()
        ),
        vec![vec![
            Value::Int64(1),
            Value::Timestamp(61_000_000),
            Value::Int64(3_599_000_000),
        ]]
    );

    // Grouped expressions with intervals & timestamps.
    assert_eq!(
        query(
            &mut s,
            "SELECT MAX(ts) - MIN(ts), MIN(ts) + INTERVAL '30 seconds' FROM events WHERE ok"
        ),
        vec![vec![Value::Int64(3_630_000_000), Value::Timestamp(0),]]
    );

    // DML UPDATE + RETURNING with INTERVAL.
    assert_eq!(
        query(
            &mut s,
            "UPDATE events SET ts = ts + INTERVAL '30 seconds' WHERE id = 3 RETURNING id, ts"
        ),
        vec![vec![Value::Int64(3), Value::Timestamp(0)]]
    );

    // CDC scoped slot predicate with INTERVAL arithmetic.
    let db = s.db().clone();
    let tid = db.table_id("events").unwrap();
    let (_slot, snap) = db
        .create_cdc_slot_with_snapshot(
            "iv_pred",
            CdcSubscription::Tables(vec![CdcTableSubscription {
                table_id: tid,
                predicate: Some(
                    "ok AND (ts + INTERVAL '1 hour' >= TIMESTAMP '1970-01-01 01:00:00')".into(),
                ),
            }]),
        )
        .unwrap();
    let mut snap_ids: Vec<i64> = Vec::new();
    snap.scan(|_, delta| {
        let weights = delta.weights_slice();
        for r in 0..delta.num_rows() {
            if weights.map_or(1, |w| w[r]) > 0
                && let Value::Int64(id) = extract_value_at(delta.batch.column(0).as_ref(), r)?
            {
                snap_ids.push(id);
            }
        }
        Ok(())
    })
    .unwrap()
    .complete()
    .unwrap();
    snap_ids.sort();
    assert_eq!(snap_ids, vec![1, 3]);

    // SYNC and ASYNC materialized views with INTERVAL + TIMESTAMP arithmetic.
    let view_sql = "SELECT id, ts + INTERVAL '1 minute' AS ts_plus, ts - ts2 AS age_us \
                    FROM events WHERE ok";
    db.create_materialized_view("mv_sync", view_sql, ViewRefreshMode::Sync)
        .unwrap();
    db.create_materialized_view("mv_async", view_sql, ViewRefreshMode::Async)
        .unwrap();

    // Insert a valid row and verify CDC predicate + both views match SQL.
    s.execute(
        "INSERT INTO events VALUES (5, true, TIMESTAMP '1970-01-01 00:02:00', TIMESTAMP '1970-01-01 00:00:00', 'five')",
    )
    .unwrap();
    let head = db.latest_commit_ts();
    db.wait_for_view_commit_ts("mv_async", head, Some(std::time::Duration::from_secs(5)))
        .unwrap();
    let expected = query(&mut s, &format!("{view_sql} ORDER BY id"));
    assert_eq!(
        query(
            &mut s,
            "SELECT id, ts_plus, age_us FROM mv_sync ORDER BY id"
        ),
        expected
    );
    assert_eq!(
        query(
            &mut s,
            "SELECT id, ts_plus, age_us FROM mv_async ORDER BY id"
        ),
        expected
    );

    let mut reader = db.open_cdc_slot("iv_pred").unwrap();
    let mut saw_id5 = false;
    while let Some(ev) = reader.next_event().unwrap() {
        if let CdcReadEvent::Batch(batch) = ev {
            for entry in batch.entries {
                if let CdcEntry::ZSetDelta { delta, .. } = entry {
                    let weights = delta.weights_slice();
                    for r in 0..delta.num_rows() {
                        if extract_value_at(delta.batch.column(0).as_ref(), r).unwrap()
                            == Value::Int64(5)
                            && weights.map_or(1, |w| w[r]) == 1
                        {
                            saw_id5 = true;
                        }
                    }
                }
            }
        }
    }
    assert!(saw_id5, "expected CDC slot predicate to emit row 5");

    // Failed SYNC view expression must abort the transaction before commit (table & view unchanged).
    let before_table = query(&mut s, "SELECT id FROM events ORDER BY id");
    let before_view = query(
        &mut s,
        "SELECT id, ts_plus, age_us FROM mv_sync ORDER BY id",
    );
    let err = s.execute(
        "INSERT INTO events VALUES (6, true, CAST(9223372036854775807 AS TIMESTAMP), TIMESTAMP '1970-01-01 00:00:00', 'boom')",
    );
    assert!(
        matches!(err, Err(Error::SqlExec(_))),
        "expected overflow in sync view to abort commit, got {err:?}"
    );
    assert_eq!(
        query(&mut s, "SELECT id FROM events ORDER BY id"),
        before_table
    );
    assert_eq!(
        query(
            &mut s,
            "SELECT id, ts_plus, age_us FROM mv_sync ORDER BY id"
        ),
        before_view
    );

    drop(reader);
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

/// `BIGINT` and `DOUBLE` in the branches of an expression give a `DOUBLE`. Whoever reads the result
/// once guessed an integer or a text.
#[test]
fn branches_with_integers_and_floats_keep_their_decimals() {
    let (path, mut s) = session("mixed_branches");
    s.execute_batch(
        "CREATE TABLE t (id INT, q BIGINT, u UINT64, p DOUBLE, r REAL);
         INSERT INTO t VALUES (1, 1, 1, 19.75, 0.5), (2, 3, 3, 5.5, 1.5), (3, 5, 5, 0.25, 2.5)",
    )
    .unwrap();
    let float = Value::Float64;
    for mixed in [
        "CASE WHEN id = 3 THEN 0 ELSE p END",
        "CASE id WHEN 3 THEN q - q ELSE p END",
        "CASE WHEN id = 3 THEN u - u WHEN id = 9 THEN q ELSE p END",
        "COALESCE(CASE WHEN id < 3 THEN p END, q - q)",
        "GREATEST(CASE WHEN id < 3 THEN p END, q - q)",
        "-LEAST(CASE WHEN id < 3 THEN -p END, q - q)",
    ] {
        let sql = format!(
            "SELECT SUM({mixed}), MIN({mixed}), MAX({mixed}), SUM(DISTINCT {mixed}), \
             SUM(q + {mixed}) FROM t"
        );
        let expected = [25.25, 0.0, 19.75, 25.25, 34.25].map(float);
        assert_eq!(query(&mut s, &sql), [expected], "{sql}");
        // Numbers are not sorted as texts.
        let sql = format!("SELECT x FROM (SELECT {mixed} AS x FROM t) d ORDER BY x");
        let expected = [0.0, 5.5, 19.75].map(|x| vec![float(x)]);
        assert_eq!(query(&mut s, &sql), expected, "{sql}");
        let sql = format!("SELECT MAX({mixed}) OVER (ORDER BY id) FROM t ORDER BY id");
        let expected = [19.75, 19.75, 19.75].map(|x| vec![float(x)]);
        assert_eq!(query(&mut s, &sql), expected, "{sql}");
        let sql = format!("SELECT q + 0.0 FROM t WHERE id = 1 UNION ALL SELECT {mixed} FROM t");
        let sql = format!("SELECT SUM(x) FROM ({sql}) d (x)");
        assert_eq!(query(&mut s, &sql), [[float(26.25)]], "{sql}");
    }
    s.execute(
        "CREATE MATERIALIZED VIEW v AS SELECT SUM(CASE WHEN id = 3 THEN 0 ELSE p END) AS a, \
         MAX(CASE WHEN id = 3 THEN 0 ELSE p END) AS b FROM t",
    )
    .unwrap();
    assert_eq!(
        query(&mut s, "SELECT a, b FROM v"),
        [[float(25.25), float(19.75)]]
    );
    s.execute("DELETE FROM t WHERE id = 1").unwrap();
    assert_eq!(
        query(&mut s, "SELECT a, b FROM v"),
        [[float(5.5), float(5.5)]]
    );
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

/// The type of `q * $1` is the one of `q`, because nothing is known about the parameter.
#[test]
fn a_float_parameter_among_integers_is_not_cut() {
    let (path, mut s) = session("float_parameter");
    s.execute_batch("CREATE TABLE t (q BIGINT); INSERT INTO t VALUES (1), (2), (1)")
        .unwrap();
    let half = [Value::Float64(0.5)];
    for sql in [
        "SELECT SUM(q * $1) FROM t",
        "SELECT SUM(DISTINCT q * $1) FROM t",
        "SELECT MAX(q * $1) FROM t",
        "SELECT q, SUM(q * $1) FROM t GROUP BY q",
        "SELECT SUM(q * $1) OVER () FROM t",
        "SELECT MIN(q * $1) OVER (ORDER BY q) FROM t",
        "SELECT q * $1, COUNT(*) FROM t GROUP BY q * $1",
    ] {
        let error = s.execute_params(sql, &half).unwrap_err().to_string();
        assert!(error.contains("add an explicit CAST"), "{sql}: {error}");
        // Without decimals, nothing is lost.
        s.execute_params(sql, &[Value::Float64(2.0)]).unwrap();
        s.execute_params(sql, &[Value::Int64(2)]).unwrap();
    }
    let sql = "SELECT SUM(q * CAST($1 AS DOUBLE)) FROM t";
    let result = s.execute_params(sql, &half).unwrap();
    assert_eq!(rows(result), [[Value::Float64(2.0)]]);
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}

/// Rounding, `FLOAT` and the limits of `REAL` are the same as in PostgreSQL.
#[test]
fn a_number_is_rounded_or_refused_if_its_column_cannot_hold_it() {
    let (path, mut s) = session("fitting");
    s.execute_batch(
        "CREATE TABLE t (i INT, b BIGINT, f FLOAT, r REAL, f24 FLOAT(24), f25 FLOAT(25));
         INSERT INTO t VALUES (2.7, -2.7, 16777217, 0.5, 0.5, 16777217)",
    )
    .unwrap();
    let row = [
        Value::Int32(3),
        Value::Int64(-3),
        Value::Float64(16_777_217.0),
        Value::Float32(0.5),
        Value::Float32(0.5),
        Value::Float64(16_777_217.0),
    ];
    assert_eq!(query(&mut s, "SELECT * FROM t"), [row]);

    // The whole column at once, and each value alone, give the same.
    s.execute_batch(
        "CREATE TABLE h (id INT, x DOUBLE);
         INSERT INTO h VALUES (1, 0.5), (2, 1.5), (3, 2.5), (4, -0.5), (5, -1.5), (6, 2.4)",
    )
    .unwrap();
    let rounded = [0, 2, 2, 0, -2, 2].map(|x| vec![Value::Int64(x)]);
    let sql = "SELECT CAST(x AS BIGINT) FROM h ORDER BY id";
    assert_eq!(query(&mut s, sql), rounded);
    for (text, expected) in ["0.5", "1.5", "2.5", "-0.5", "-1.5", "2.4"]
        .iter()
        .zip(&rounded)
    {
        let sql = format!("SELECT CAST({text} AS BIGINT)");
        assert_eq!(query(&mut s, &sql), std::slice::from_ref(expected), "{sql}");
    }

    for sql in [
        "INSERT INTO t (r) VALUES (1e300)",
        "INSERT INTO t (r) VALUES ('1e300')",
        "INSERT INTO t (r) SELECT x * 1e300 FROM h",
        "UPDATE t SET r = -1e300",
        "SELECT CAST(x * 1e300 AS REAL) FROM h",
        "SELECT CAST('1e999' AS DOUBLE)",
        "SELECT 1e999",
        "CREATE TABLE u (f FLOAT(54))",
    ] {
        assert!(s.execute(sql).is_err(), "accepted {sql}");
    }
    let sql = "SELECT CAST(CAST('Infinity' AS DOUBLE) AS REAL), CAST('-inf' AS REAL)";
    let infinite = [f32::INFINITY, f32::NEG_INFINITY].map(Value::Float32);
    assert_eq!(query(&mut s, sql), [infinite]);
    drop(s);
    std::fs::remove_dir_all(path).unwrap();
}
