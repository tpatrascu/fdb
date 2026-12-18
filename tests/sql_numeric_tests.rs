use std::path::PathBuf;
use std::sync::Arc;

use fdb::{Database, DbConfig, Error, SqlResult, SqlSession, Value};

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
            "SELECT CAST(-9223372036854775808.0 AS INT64), CAST(2147483647.9 AS INT32), CAST(-1.9 AS INT64), CAST(CAST(5.5 AS REAL) AS UINT64)"
        ),
        vec![vec![
            Value::Int64(i64::MIN),
            Value::Int32(i32::MAX),
            Value::Int64(-1),
            Value::UInt64(5)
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
