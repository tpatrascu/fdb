//! Types that cannot fit are errors without rows, and all others are not.

use super::*;
use crate::types::ScalarType;

/// A column for each type, with values that can be read as other types.
fn columns() -> Vec<(&'static str, DataType, [Value; 4])> {
    let list = |elem, values| Value::List {
        elem,
        depth: std::num::NonZeroU8::MIN,
        values,
    };
    let list_of = |inner| DataType::list_of(inner).unwrap();
    vec![
        (
            "b",
            DataType::Bool,
            [true, false, true, true].map(Value::Bool),
        ),
        ("i", DataType::Int32, [1, 2, 0, 3].map(Value::Int32)),
        ("l", DataType::Int64, [1, 0, 2, 3].map(Value::Int64)),
        ("w", DataType::UInt64, [1, 2, 3, 0].map(Value::UInt64)),
        (
            "r",
            DataType::Float32,
            [1.0, 2.0, 0.5, 3.0].map(Value::Float32),
        ),
        (
            "d",
            DataType::Float64,
            [1.0, 2.0, 0.5, 3.0].map(Value::Float64),
        ),
        ("m", DataType::Timestamp, [1, 2, 3, 0].map(Value::Timestamp)),
        (
            "s",
            DataType::VarChar,
            ["1", "true", "2000-01-02 03:04:05", "{}"].map(text),
        ),
        (
            "y",
            DataType::VarBytes,
            [1, 2, 3, 4].map(|b| Value::VarBytes(vec![b])),
        ),
        (
            "ls",
            list_of(DataType::VarChar),
            ["1", "true", "2000-01-02", "x"].map(|s| list(ScalarType::VarChar, vec![text(s)])),
        ),
        (
            "ln",
            list_of(DataType::Int64),
            [1, 2, 3, 0].map(|n| list(ScalarType::Int64, vec![int(n)])),
        ),
    ]
}

#[test]
fn types_that_cannot_fit_are_errors_without_rows() {
    let columns = columns();
    let names: Vec<_> = columns.iter().map(|(name, ..)| *name).collect();
    let mut expressions = Vec::new();
    for a in &names {
        for e in [
            "-A",
            "NOT A",
            "LENGTH(A)",
            "UPPER(A)",
            "TRIM(A)",
            "ABS(A)",
            "SQRT(A)",
            "FLOOR(A)",
            "ROUND(A)",
            "SIGN(A)",
            "~A",
            "BIT_COUNT(A)",
            "CARDINALITY(A)",
            "ARRAY_SORT(A)",
            "CASE WHEN A THEN 1 END",
            "A AND TRUE",
            "FALSE OR A",
            "HASH64(A)",
            "A[1]",
            "A[1:2]",
            "SUBSTRING(A, 1)",
            "SUBSTRING(s, A)",
            "s LIKE A",
            "A ILIKE '%a%'",
            "ARRAY[A]",
            "A + INTERVAL '1 day'",
            "A IS NULL",
        ] {
            expressions.push(e.replace('A', a).replace(&format!("{a}RR{a}Y"), "ARRAY"));
        }
        for ty in [
            "BOOLEAN",
            "INTEGER",
            "BIGINT",
            "UBIGINT",
            "REAL",
            "DOUBLE",
            "TIMESTAMP",
            "VARCHAR",
            "BYTEA",
            "VARCHAR[]",
            "BIGINT[]",
        ] {
            expressions.push(format!("CAST({a} AS {ty})"));
        }
        for b in &names {
            for op in [
                "=",
                "<",
                "IS DISTINCT FROM",
                "+",
                "-",
                "*",
                "/",
                "%",
                "||",
                "&",
                "<<",
            ] {
                expressions.push(format!("{a} {op} {b}"));
            }
            for f in [
                "COALESCE",
                "GREATEST",
                "NULLIF",
                "POWER",
                "LOG",
                "MOD",
                "ARRAY_APPEND",
            ] {
                expressions.push(format!("{f}({a}, {b})"));
            }
            expressions.push(format!("{a} IN ({b}, {a})"));
            expressions.push(format!("{a} BETWEEN {b} AND {a}"));
            expressions.push(format!("CASE {a} WHEN {b} THEN 1 END"));
            expressions.push(format!("{a} = ANY({b})"));
        }
    }
    let queries = expressions
        .iter()
        .map(|e| format!("SELECT {e} AS e FROM x"));
    let (fit, wrong) = compare(&columns, queries);
    assert!(fit > 800 && wrong > 2000, "{fit} fit, {wrong} do not");
}

#[test]
fn arguments_of_aggregates_and_windows_that_cannot_fit_are_errors_without_rows() {
    let columns = columns();
    let names: Vec<_> = columns.iter().map(|(name, ..)| *name).collect();
    let mut queries = Vec::new();
    for a in &names {
        for f in [
            "COUNT",
            "SUM",
            "AVG",
            "MIN",
            "MAX",
            "ARRAY_AGG",
            "BIT_AND",
            "BIT_XOR",
            "BOOL_AND",
            "BOOL_OR",
            "VAR_POP",
            "STDDEV_SAMP",
        ] {
            queries.push(format!("SELECT {f}({a}) AS e FROM x"));
            queries.push(format!("SELECT {f}(DISTINCT {a}) AS e FROM x"));
        }
        for f in [
            "COUNT",
            "SUM",
            "AVG",
            "MIN",
            "MAX",
            "FIRST_VALUE",
            "LAST_VALUE",
            "LAG",
        ] {
            queries.push(format!("SELECT {f}({a}) OVER (ORDER BY id) AS e FROM x"));
        }
        for rest in [
            "COUNT(*) FILTER (WHERE {a}) AS e FROM x",
            "STRING_AGG({a}, ',') AS e FROM x",
            "STRING_AGG(s, {a}) AS e FROM x",
            "ARRAY_AGG(id ORDER BY {a}) AS e FROM x",
            "LAG(id, {a}) OVER (ORDER BY id) AS e FROM x",
            "NTH_VALUE(id, {a}) OVER (ORDER BY id) AS e FROM x",
            "COUNT(*) OVER (PARTITION BY {a} ORDER BY id) AS e FROM x",
            "COUNT(*) OVER (ORDER BY {a} RANGE 1 PRECEDING) AS e FROM x",
            "COUNT(*) OVER (ORDER BY {a} RANGE INTERVAL '1 day' PRECEDING) AS e FROM x",
            "e FROM x, UNNEST({a}) AS v(e)",
            "e FROM x, GENERATE_SERIES(1, {a}) AS v(e)",
            "e FROM x, GENERATE_SERIES({a}, 3) AS v(e)",
            "id AS e FROM x WHERE {a}",
            "COUNT(*) AS e FROM x HAVING MAX({a})",
            "{a} AS e FROM x GROUP BY {a}",
            "id AS e FROM x ORDER BY {a} LIMIT 1",
        ] {
            queries.push(format!("SELECT {}", rest.replace("{a}", a)));
        }
        for b in &names {
            for rest in [
                "ARG_MAX({a}, {b}) AS e FROM x",
                "LAG({a}, 1, {b}) OVER (ORDER BY id) AS e FROM x",
                "x.id AS e FROM x JOIN x AS y ON x.{a} = y.{b}",
                "x.id AS e FROM x LEFT JOIN x AS y ON x.{a} < y.{b}",
                "id AS e FROM x WHERE {a} IN (SELECT {b} FROM x)",
                "{a} AS e FROM x UNION ALL SELECT {b} FROM x",
            ] {
                let rest = rest.replace("{a}", a).replace("{b}", b);
                queries.push(format!("SELECT {rest}"));
            }
        }
    }
    let (fit, wrong) = compare(&columns, queries.into_iter());
    assert!(fit > 400 && wrong > 400, "{fit} fit, {wrong} do not");
}

/// Check each query without rows, and run it over single rows. How many of them fit, and how many not.
fn compare(
    columns: &[(&'static str, DataType, [Value; 4])],
    queries: impl Iterator<Item = String>,
) -> (usize, usize) {
    let defs: Vec<_> = std::iter::once(ColumnDef::new("id", DataType::Int64, false))
        .chain((columns.iter()).map(|(name, ty, _)| ColumnDef::new(*name, *ty, true)))
        .collect();
    let rows: Vec<Row> = (0..4)
        .map(|at| {
            let values = columns.iter().map(|(_, _, values)| values[at].clone());
            std::iter::once(int(at as i64)).chain(values).collect()
        })
        .collect();
    let tables: Vec<_> = (rows.iter())
        .map(|row| {
            let mut tables = MemoryTables::default();
            tables.add_table("x", defs.clone(), std::slice::from_ref(row));
            tables
        })
        .collect();
    let table = [LocalTable::new("x", defs)];
    let (mut fit, mut wrong, mut mistakes) = (0, 0, Vec::new());
    for sql in queries {
        let checked = LocalQuery::new(&table, &[], &sql, None);
        let works = tables.iter().any(|tables| run_over(tables, &sql).is_ok());
        match checked {
            Ok(query) => {
                let created = rows.iter().any(|row| {
                    let batch = || table[0].batch([row.clone()]);
                    LocalView::create(&query, &[], LocalLimits::memory(8 * MIB), |_, load| {
                        load(batch()?)
                    })
                    .is_ok()
                });
                if !works || !created {
                    mistakes.push(format!("{sql} fails for every row"));
                }
                fit += 1;
            }
            Err(error) => {
                if works {
                    mistakes.push(format!("{sql} works, but: {error}"));
                }
                wrong += 1;
            }
        }
    }
    assert!(
        mistakes.is_empty(),
        "{} mistakes: {mistakes:#?}",
        mistakes.len()
    );
    (fit, wrong)
}
