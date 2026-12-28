//! `$1` in a [`LocalView`] means the same as in `fdb`: as a value written into the query of a view, and
//! as `$1` of an ordinary query.

use std::path::PathBuf;
use std::sync::Arc;

use fdb::{ColumnDef, DataType, Database, DbConfig, SqlResult, SqlSession, Value};
use fdb_query::local::{LocalLimits, LocalQuery, LocalTable, LocalView};
use fdb_query::types::ScalarType;

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        let name = format!("fdb_local_view_{name}_{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Names and types of the columns, and the rows in a fixed order.
type Shown = (Vec<(String, DataType)>, Vec<String>);

fn sorted(rows: impl IntoIterator<Item = Vec<Value>>) -> Vec<String> {
    let mut rows: Vec<_> = rows.into_iter().map(|row| format!("{row:?}")).collect();
    rows.sort();
    rows
}

fn ask(session: &mut SqlSession, sql: &str, params: &[Value]) -> Shown {
    match session.execute_params(sql, params) {
        Ok(SqlResult::Query { columns, rows }) => {
            let columns = columns.into_iter().map(|c| (c.name, c.data_type));
            (columns.collect(), sorted(rows))
        }
        other => panic!("{sql}: {other:?}"),
    }
}

fn ask_view(session: &mut SqlSession, query: &str) -> Shown {
    session
        .execute(&format!("CREATE MATERIALIZED VIEW v AS {query}"))
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let shown = ask(session, "SELECT * FROM v", &[]);
    session.execute("DROP MATERIALIZED VIEW v").unwrap();
    shown
}

fn ask_local(table: &LocalTable, rows: &[Vec<Value>], sql: &str, ty: DataType, v: &Value) -> Shown {
    let query = LocalQuery::new(std::slice::from_ref(table), &[ty], sql, None)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let limits = LocalLimits::memory(8 << 20);
    let view = LocalView::create(&query, std::slice::from_ref(v), limits, |_, add| {
        add(table.batch(rows.iter().cloned())?)
    });
    let view = view.unwrap_or_else(|e| panic!("{sql} with {v:?}: {e}"));
    let mut shown = Vec::new();
    for (row, count) in view.rows().to_vec().unwrap() {
        shown.extend((0..count).map(|_| row.clone()));
    }
    let columns = query.columns().iter();
    let columns = columns.map(|c| (c.name.clone(), c.data_type));
    (columns.collect(), sorted(shown))
}

/// A type with its name in SQL and three values in ascending order, also as SQL.
type OfType = (&'static str, DataType, [(Value, &'static str); 3]);

fn types() -> Vec<OfType> {
    let list = |elem, values: Vec<Value>| Value::List {
        elem,
        depth: std::num::NonZeroU8::MIN,
        values,
    };
    let text = |s: &str| Value::VarChar(s.into());
    let texts = |values: Vec<Value>| list(ScalarType::VarChar, values);
    let numbers = |values: Vec<Value>| list(ScalarType::Int64, values);
    let list_of = |inner| DataType::list_of(inner).unwrap();
    vec![
        (
            "BOOLEAN",
            DataType::Bool,
            [
                (Value::Bool(false), "FALSE"),
                (Value::Bool(true), "TRUE"),
                (Value::Bool(true), "TRUE"),
            ],
        ),
        (
            "INTEGER",
            DataType::Int32,
            [
                (Value::Int32(i32::MIN), "-2147483648"),
                (Value::Int32(0), "0"),
                (Value::Int32(i32::MAX), "2147483647"),
            ],
        ),
        (
            "BIGINT",
            DataType::Int64,
            [
                (Value::Int64(i64::MIN), "'-9223372036854775808'"),
                (Value::Int64(1), "1"),
                (Value::Int64(i64::MAX), "9223372036854775807"),
            ],
        ),
        (
            "UINT64",
            DataType::UInt64,
            [
                (Value::UInt64(0), "0"),
                (Value::UInt64(1 << 63), "9223372036854775808"),
                (Value::UInt64(u64::MAX), "18446744073709551615"),
            ],
        ),
        (
            "FLOAT4",
            DataType::Float32,
            [
                (Value::Float32(-1.5), "-1.5"),
                (Value::Float32(0.1), "0.1"),
                (Value::Float32(f32::NAN), "'NaN'"),
            ],
        ),
        (
            "DOUBLE",
            DataType::Float64,
            [
                (Value::Float64(-0.0), "'-0.0'"),
                (Value::Float64(0.1), "0.1"),
                (Value::Float64(f64::INFINITY), "'inf'"),
            ],
        ),
        (
            "TIMESTAMP",
            DataType::Timestamp,
            [
                (Value::Timestamp(-1_000_000), "'1969-12-31 23:59:59'"),
                (Value::Timestamp(0), "'1970-01-01 00:00:00'"),
                (Value::Timestamp(1), "'1970-01-01 00:00:00.000001'"),
            ],
        ),
        (
            "VARCHAR",
            DataType::VarChar,
            [
                (text(""), "''"),
                (text("$1 'ä'"), "'$1 ''ä'''"),
                (
                    text("longer than any text inside of a view"),
                    "'longer than any text inside of a view'",
                ),
            ],
        ),
        (
            "VARBYTES",
            DataType::VarBytes,
            [
                (Value::VarBytes(vec![]), "X''"),
                (Value::VarBytes(vec![0, 255]), "X'00ff'"),
                (Value::VarBytes(b"b".to_vec()), "X'62'"),
            ],
        ),
        (
            "VARCHAR[]",
            list_of(DataType::VarChar),
            [
                (texts(vec![]), "ARRAY[]"),
                (texts(vec![text("a"), Value::Null]), "ARRAY['a', NULL]"),
                (texts(vec![text("b")]), "ARRAY['b']"),
            ],
        ),
        (
            "BIGINT[]",
            list_of(DataType::Int64),
            [
                (numbers(vec![]), "ARRAY[]"),
                (numbers(vec![Value::Int64(1)]), "ARRAY[1]"),
                (
                    numbers(vec![Value::Int64(1), Value::Int64(2)]),
                    "ARRAY[1, 2]",
                ),
            ],
        ),
    ]
}

/// Queries in which `$1` gets its type from what is next to it, so that `fdb` knows it, too.
const QUERIES: [&str; 12] = [
    "SELECT id, x FROM t WHERE x = $1",
    "SELECT id, x FROM t WHERE x <> $1 OR $1 IS NULL",
    "SELECT id FROM t WHERE x IS NOT DISTINCT FROM $1",
    "SELECT id FROM t WHERE x BETWEEN $1 AND $1 OR x > $1",
    "SELECT id FROM t WHERE x IN ($1) OR id = 3",
    "SELECT id, COALESCE(x, $1) AS y FROM t",
    "SELECT id, CASE WHEN id < 3 THEN $1 ELSE x END AS y FROM t",
    "SELECT id, NULLIF(x, $1) AS y, x = $1 AS z FROM t",
    "SELECT x FROM t UNION ALL SELECT $1",
    "SELECT x FROM t EXCEPT SELECT $1",
    "SELECT COALESCE(x, $1) AS y, COUNT(*) AS c, COUNT(*) FILTER (WHERE x = $1) AS d \
     FROM t GROUP BY COALESCE(x, $1)",
    "SELECT a.id, b.id AS other FROM t a LEFT JOIN t b ON a.x = b.x AND b.x = $1",
];

#[test]
fn a_parameter_of_each_type_means_the_same_as_in_fdb() {
    let types = types();
    std::thread::scope(|scope| {
        for (number, types) in types.chunks(types.len().div_ceil(4)).enumerate() {
            scope.spawn(move || compare_types(&format!("types_{number}"), types));
        }
    });
}

fn compare_types(directory: &str, types: &[OfType]) {
    let dir = TestDir::new(directory);
    let db = Arc::new(Database::open(&dir.0, DbConfig::default()).unwrap());
    let mut session = SqlSession::new(db);
    for (name, data_type, values) in types {
        let data_type = *data_type;
        let table = LocalTable::new(
            "t",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("x", data_type, true),
            ],
        );
        let cell = |sql: &str| format!("CAST({sql} AS {name})");
        let all = [&values[..], &[(Value::Null, "NULL")]].concat();
        let mut rows = Vec::new();
        let mut inserted = Vec::new();
        for (id, (value, sql)) in (1..).zip(&all) {
            rows.push(vec![Value::Int64(id), value.clone()]);
            inserted.push(format!("({id}, {})", cell(sql)));
        }
        session
            .execute_batch(&format!(
                "CREATE TABLE t (id BIGINT PRIMARY KEY, x {name}); INSERT INTO t VALUES {}",
                inserted.join(", ")
            ))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        // The rows of both sides really are the same.
        let stored = ask(&mut session, "SELECT id, x FROM t", &[]);
        assert_eq!(stored.1, sorted(rows.clone()), "{name}");
        for (value, sql) in &all {
            for query in QUERIES {
                let local = ask_local(&table, &rows, query, data_type, value);
                let view = ask_view(&mut session, &query.replace("$1", &cell(sql)));
                // A scan of `fdb` cannot compare arrays, also without parameters. So the rows come from
                // a CTE.
                let ordinary = match data_type {
                    DataType::List { .. } => {
                        format!("WITH t AS MATERIALIZED (SELECT * FROM t) {query}")
                    }
                    _ => query.to_owned(),
                };
                let ordinary = ask(&mut session, &ordinary, std::slice::from_ref(value));
                assert_eq!(local, view, "{name}: {query} with {sql}, view of fdb");
                assert_eq!(local, ordinary, "{name}: {query} with {sql}, ordinary");
            }
            // Here nothing else gives `$1` a type, so only the written value has it.
            let query = "SELECT id, $1 AS y FROM t";
            let local = ask_local(&table, &rows, query, data_type, value);
            let view = ask_view(&mut session, &query.replace("$1", &cell(sql)));
            assert_eq!(local, view, "{name}: {query} with {sql}");
            assert_eq!(local.0[1].1, data_type);
        }
        session.execute("DROP TABLE t").unwrap();
    }
}

/// These are the differences that the documentation names.
#[test]
fn a_parameter_without_a_type_acts_differently_in_fdb() {
    let dir = TestDir::new("untyped");
    let db = Arc::new(Database::open(&dir.0, DbConfig::default()).unwrap());
    let mut session = SqlSession::new(db);
    let table = LocalTable::new("t", vec![ColumnDef::new("id", DataType::Int64, false)]);
    let one = Value::Int64(1);
    let row = vec![vec![Value::Int64(0)]];
    let mut ordinary = |sql: &str| ask(&mut session, sql, std::slice::from_ref(&one));

    let sql = "SELECT $1 AS y";
    let (columns, _) = ordinary(sql);
    assert_eq!(columns, [("y".into(), DataType::VarChar)]);
    let (columns, _) = ask_local(&table, &row, sql, DataType::Int64, &one);
    assert_eq!(columns, [("y".into(), DataType::Int64)]);

    let sql = "SELECT $1 AS y UNION ALL SELECT 'a'";
    let (columns, rows) = ordinary(sql);
    assert_eq!(columns, [("y".into(), DataType::VarChar)]);
    let text = |s: &str| vec![Value::VarChar(s.into())];
    assert_eq!(rows, sorted([text("1"), text("a")]));
    let error = LocalQuery::new(std::slice::from_ref(&table), &[DataType::Int64], sql, None);
    let error = error.unwrap_err().to_string();
    assert!(error.contains("INT64 and VARCHAR"), "{error}");

    // Without rows, `fdb` does not see that the types do not fit.
    session
        .execute("CREATE TABLE n (id BIGINT, name VARCHAR)")
        .unwrap();
    let sql = "SELECT id FROM n WHERE name = $1";
    let params = std::slice::from_ref(&one);
    assert!(session.execute_params(sql, params).is_ok());
    session.execute("INSERT INTO n VALUES (1, 'a')").unwrap();
    assert!(session.execute_params(sql, params).is_err());
    let columns = vec![
        ColumnDef::new("id", DataType::Int64, true),
        ColumnDef::new("name", DataType::VarChar, true),
    ];
    let named = LocalTable::new("n", columns);
    assert!(LocalQuery::new(&[named], &[DataType::Int64], sql, None).is_err());
}
