//! Whether a statement of a user fails must not depend on rows that the user cannot see, whichever
//! way the rows are found. The choice of an index depends on all rows, also on the hidden ones.

mod support;

use std::sync::Arc;

use fdb::sql::types::format_value;
use fdb::{SqlResult, SqlSession, Value};
use support::*;

/// The user reads and changes rows with `price > 10`.
const SETUP: &str = "
    CREATE TABLE t (id BIGINT UNSIGNED PRIMARY KEY, title VARCHAR, price BIGINT, at TIMESTAMP);
    CREATE TABLE l (id BIGINT PRIMARY KEY, title VARCHAR, day VARCHAR, n BIGINT);
    INSERT INTO t VALUES (1, 'visible', 50, '2026-01-01'), (2, 'also visible', 60, '2026-01-02');
    INSERT INTO l VALUES (1, 'visible', 'no day', 1), (2, 'secret', 'no day', 50),
        (3, 'also visible', NULL, 2);
    CREATE USER app;
    CREATE VIEW v AS SELECT id, title, price, at FROM t;
    CREATE VIEW j AS SELECT t.id, t.title, t.price, l.n FROM t JOIN l ON l.title = t.title;
    CREATE VIEW o AS SELECT t.id, t.title, t.price, l.n FROM t LEFT JOIN l ON l.title = t.title;
    CREATE VIEW u AS SELECT id, title, price FROM t UNION ALL SELECT id, title, price FROM t;
    GRANT SELECT ON l TO app;
    GRANT SELECT, UPDATE, DELETE ON t TO app WHERE price > 10;
    GRANT SELECT, UPDATE, DELETE ON v TO app WHERE price > 10;
    GRANT SELECT ON j TO app WHERE price > 10;
    GRANT SELECT ON o TO app WHERE price > 10;
    GRANT SELECT ON u TO app WHERE price > 10;";

const INDEXES: [&str; 5] = [
    "",
    "CREATE INDEX i ON t (title)",
    "CREATE INDEX i ON t (title, id); CREATE INDEX a ON t (at)",
    "CREATE INDEX i ON t (price, title); CREATE INDEX a ON t (at, title)",
    "CREATE INDEX i ON t (title); CREATE INDEX p ON t (price); CREATE INDEX a ON t (at, id)",
];

/// Rows that the user cannot see. The databases differ in their titles and times.
fn hidden(rows: usize, title: &str, day: &str) -> String {
    let mut sql = String::new();
    for i in 0..rows {
        let price = ["5", "NULL", "-1"][i % 3];
        sql += &format!(
            "INSERT INTO t VALUES ({}, '{title}', {price}, '{day}');",
            50 + i
        );
    }
    sql
}

fn outcome(result: fdb::Result<SqlResult>) -> Result<Vec<String>, String> {
    match result {
        Ok(SqlResult::Query { rows, .. }) => {
            let line = |row: &Vec<Value>| row.iter().map(format_value).collect::<Vec<_>>();
            // The order depends on how the rows are found.
            let mut lines: Vec<_> = rows.iter().map(|row| line(row).join("|")).collect();
            lines.sort_unstable();
            Ok(lines)
        }
        Ok(other) => Ok(vec![format!("{other:?}")]),
        Err(error) => Err(error.to_string()),
    }
}

/// Conditions over a relation `r`, with the parameter that they use.
fn conditions() -> Vec<(String, Value)> {
    let text = || Value::VarChar("x".into());
    let single = vec![
        ("id = CAST($1 AS BIGINT UNSIGNED)", text()),
        ("id = $1 + 3", Value::UInt64(u64::MAX)),
        ("id > CAST($1 AS BIGINT UNSIGNED)", text()),
        ("id BETWEEN 0 AND CAST($1 AS BIGINT UNSIGNED)", text()),
        ("price = CAST($1 AS BIGINT)", text()),
        ("at = $1", text()),
        ("at >= $1", text()),
        ("title = CAST(1 / $1 AS VARCHAR)", Value::Int64(0)),
        ("title >= CAST(1 / $1 AS VARCHAR)", Value::Int64(0)),
        // These fail only for a visible row.
        ("10 / (price - 50) <> $1", Value::Int64(0)),
        ("10 / (price - 5) <> $1", Value::Int64(0)),
        ("10 / (price - $1) <> 0", Value::Int64(-1)),
        ("CAST(title AS BIGINT) = $1", Value::Int64(0)),
        (
            "(title = 'secret' OR 10 / (price - 5) <> $1)",
            Value::Int64(0),
        ),
        // No row passes these.
        ("id = $1", Value::Null),
        ("title < $1", Value::Null),
        ("price BETWEEN $1 AND 70", Value::Null),
        // These do not fail.
        ("id = $1", Value::Int64(1)),
        ("price > $1", Value::Int64(55)),
    ];
    let mut all = Vec::new();
    for (failing, param) in single {
        all.push((failing.to_string(), param.clone()));
        for other in [
            "title >= 's' AND title < 't'",
            "title BETWEEN 's' AND 't'",
            "title = 'secret'",
            "title >= 's' AND title < 't' AND id = 1",
            "at > '2026-05-01'",
            "price < 10",
            // Conditions that read several ranges or several indexes.
            "title IN ('secret', 'visible')",
            "title LIKE 'sec%'",
            "(title = 'secret' OR price = 5)",
            "((title = 'secret' AND price < 10) OR (id = 1 AND title = 'secret'))",
            "(at, id) > ('2026-05-01', 3)",
        ] {
            // Every column with the name of its relation, so that joins can use them too.
            all.push((format!("{failing} AND {other}"), param.clone()));
            all.push((format!("{other} AND {failing}"), param.clone()));
        }
    }
    all
}

/// Put `r.` before each column.
fn qualified(condition: &str) -> String {
    let words = condition.split_inclusive([' ', '(', ')', ',']);
    let mut sql = String::new();
    for word in words {
        let name = word.trim_end_matches([' ', '(', ')', ',']);
        if ["id", "title", "price", "at"].contains(&name) {
            sql += "r.";
        }
        sql += word;
    }
    sql
}

fn statements() -> Vec<(String, Value)> {
    let mut all = Vec::new();
    for (condition, param) in conditions() {
        all.push((format!("SELECT id FROM t WHERE {condition}"), param));
    }
    for (condition, param) in conditions() {
        let r = qualified(&condition);
        for sql in [
            format!("SELECT id FROM v WHERE {condition}"),
            format!("SELECT COUNT(*) FROM v WHERE {condition}"),
            format!("SELECT l.id, r.id FROM l JOIN v r ON r.title = l.title WHERE {r}"),
            format!("SELECT l.id, r.id FROM l LEFT JOIN v r ON r.title = l.title AND {r}"),
            format!(
                "SELECT id FROM l WHERE EXISTS (SELECT 1 FROM v r WHERE r.title = l.title AND {r})"
            ),
            format!("UPDATE v SET price = price + 1 WHERE {condition} RETURNING id"),
            format!("DELETE FROM v WHERE {condition} RETURNING id"),
        ] {
            all.push((sql, param.clone()));
        }
    }
    for (condition, param) in conditions() {
        let r = qualified(&condition);
        for sql in [
            format!("UPDATE t SET price = price + 1 WHERE {condition}"),
            format!("DELETE FROM t WHERE {condition}"),
            format!("UPDATE t r SET price = 70 FROM l WHERE l.title = r.title AND {r}"),
        ] {
            all.push((sql, param.clone()));
        }
        if !condition.contains("at ") && !condition.contains("(at,") {
            // `LIMIT` below a join and in the branches of a union.
            for sql in [
                format!("SELECT id FROM o WHERE {condition} ORDER BY price, id LIMIT 1"),
                format!("SELECT id FROM u WHERE {condition} ORDER BY price, id LIMIT 1"),
                format!("SELECT id FROM o WHERE {condition} ORDER BY 10 / (price - 5), id LIMIT 1"),
                format!("SELECT id, n FROM j WHERE {condition}"),
            ] {
                all.push((sql, param.clone()));
            }
        }
    }
    // An index has the order, and what is computed for its rows can fail for hidden ones.
    for relation in ["v", "t"] {
        for (columns, condition) in [
            ("id", "id > 0"),
            ("id, 10 / (price - 5)", "id > 0"),
            ("id, CAST(title AS BIGINT)", "id > 0"),
            ("id", "10 / (price - 5) < 100"),
            ("id", "10 / (price - 50) < 100"),
            ("id", "CAST(title AS BIGINT) > 0"),
            ("id", "title <> 'a'"),
            ("id", "price IN (5, 20, 50)"),
        ] {
            for order in [
                "price",
                "price DESC",
                "price + 1 DESC, id",
                "at, id",
                "title DESC, id",
            ] {
                let sql = format!(
                    "SELECT {columns} FROM {relation} WHERE {condition} ORDER BY {order} LIMIT 1"
                );
                all.push((sql, Value::Null));
            }
        }
        all.push((
            format!("SELECT l.id, 10 / (r.price - 5) FROM l JOIN {relation} r ON r.id = l.id ORDER BY r.price, r.id LIMIT 1"),
            Value::Null,
        ));
    }
    // Only some rows are read of an index, also of the hidden ones.
    for relation in ["v", "t", "u"] {
        for sql in [
            "SELECT MIN(price), MAX(price) FROM r",
            "SELECT MAX(title) FROM r WHERE 10 / (price - 5) < 100",
            "SELECT MAX(id) FROM r WHERE CAST(title AS BIGINT) > 0",
            "SELECT MIN(10 / (price - 5)) FROM r",
            "SELECT MIN(id) FROM r WHERE price < 30",
            "SELECT DISTINCT price FROM r",
            "SELECT DISTINCT title FROM r WHERE price > 0",
            "SELECT DISTINCT 10 / (price - 5) FROM r",
            "SELECT DISTINCT price FROM r WHERE 10 / (price - 5) < 100",
            "SELECT DISTINCT price FROM r WHERE 10 / (price - 50) < 100",
            "SELECT title FROM r GROUP BY title",
        ] {
            all.push((
                sql.replace("FROM r", &format!("FROM {relation}")),
                Value::Null,
            ));
        }
    }
    // Sorted by what fails for hidden rows, or for a visible one.
    for relation in ["o", "u", "v", "t"] {
        for key in [
            "10 / (price - 5)",
            "10 / (price - 50)",
            "CAST(title AS BIGINT)",
        ] {
            let sql = format!("SELECT id FROM {relation} ORDER BY {key}, id LIMIT 1");
            all.push((sql, Value::Null));
        }
    }
    // The key of an index join comes from the other side.
    for sql in [
        "SELECT l.id, r.id FROM l JOIN t r ON r.at = l.day WHERE l.id = 1",
        "SELECT l.id, r.id FROM l JOIN t r ON r.at = l.day AND r.title = 'secret' WHERE l.id = 1",
        "SELECT l.id, r.id FROM l LEFT JOIN t r ON r.at = l.day AND r.price = 55 WHERE l.id < 3",
        "SELECT l.id FROM l WHERE l.id < 3 AND NOT EXISTS (SELECT 1 FROM t r WHERE r.at = l.day)",
        "SELECT l.id, r.id FROM l JOIN t r ON r.id = 1 / (l.n - 50) WHERE l.id < 3",
    ] {
        all.push((sql.into(), Value::Null));
    }
    all
}

/// What differs between two databases with other hidden rows, and how many statements failed and
/// found rows.
fn compare(
    indexes: &str,
    rows: usize,
    part: &[(String, Value)],
    name: &str,
) -> (Vec<String>, [usize; 2]) {
    let dbs = [("other", "2025-01-01"), ("secret", "2026-06-01")].map(|(title, day)| {
        let db = TestDb::new(&format!("hidden_errors_{name}_{title}"));
        db.sql(SETUP);
        db.sql(&hidden(rows, title, day));
        if !indexes.is_empty() {
            db.sql(indexes);
        }
        db
    });
    let mut sessions = dbs.each_ref().map(|db| {
        let mut session = SqlSession::new(Arc::clone(db));
        session.set_user(Some("app")).unwrap();
        session
    });
    let mut different = Vec::new();
    let mut counts = [0, 0];
    for (sql, param) in part {
        let count = sql.matches("$1").count().min(1);
        let params = &std::slice::from_ref(param)[..count];
        let [a, b] = sessions.each_mut().map(|session| {
            session.execute("BEGIN").unwrap();
            let result = outcome(session.execute_params(sql, params));
            session.execute("ROLLBACK").unwrap();
            result
        });
        if a != b {
            different.push(format!(
                "{indexes} ({rows}): {sql} {params:?}\n  {a:?}\n  {b:?}"
            ));
        }
        counts[0] += usize::from(a.is_err());
        counts[1] += usize::from(a.is_ok_and(|rows| !rows.is_empty()));
    }
    (different, counts)
}

#[test]
fn an_error_does_not_tell_what_hidden_rows_contain() {
    let statements = statements();
    // A world for each kind of indexes and number of hidden rows, and two threads for each.
    let worlds: Vec<_> = (INDEXES.iter().enumerate())
        .flat_map(|(i, indexes)| [(i, indexes, 1), (i, indexes, 40)])
        .collect();
    let results: Vec<_> = std::thread::scope(|scope| {
        let mut threads = Vec::new();
        for &(i, indexes, rows) in &worlds {
            for (n, part) in statements.chunks(statements.len().div_ceil(2)).enumerate() {
                let name = format!("{i}_{rows}_{n}");
                threads.push(scope.spawn(move || compare(indexes, rows, part, &name)));
            }
        }
        threads.into_iter().map(|t| t.join().unwrap()).collect()
    });
    let different: Vec<_> = results
        .iter()
        .flat_map(|(different, _)| different)
        .collect();
    let [failed, found] = [0, 1].map(|i| results.iter().map(|(_, n)| n[i]).sum::<usize>());
    assert!(
        different.is_empty(),
        "{} statements differ, such as\n{}",
        different.len(),
        (different
            .iter()
            .step_by(different.len().div_ceil(25).max(1)))
        .map(|d| d.as_str())
        .collect::<Vec<_>>()
        .join("\n")
    );
    assert!(
        failed > 1000 && found > 1000,
        "{failed} failed, {found} found rows"
    );
}

/// The planner chooses between the joins with estimates that count hidden rows too. So the key of an
/// index join must not fail by itself. Then the join fails for the same visible rows as another one.
#[test]
fn an_index_join_fails_only_if_a_visible_row_does() {
    let db = TestDb::new("hidden_join_key");
    db.sql(SETUP);
    db.sql(&hidden(5, "secret", "2026-06-01"));
    // This user sees that `t` exists, but none of its rows.
    db.sql(
        "CREATE USER blind; GRANT SELECT ON l TO blind;
         GRANT SELECT ON t TO blind WHERE price > 1000",
    );
    let mut sessions = ["app", "blind"].map(|user| {
        let mut session = SqlSession::new(Arc::clone(&db));
        session.set_user(Some(user)).unwrap();
        session
    });
    let text = [Value::VarChar("x".into())];
    let mut run = |index: bool| {
        [
            // The key of the left row does not fit the column.
            ("r.at = l.day AND r.title = 'secret' WHERE l.id < 3", false),
            ("r.at = l.day AND r.id = 50 WHERE l.id < 3", false),
            ("r.at = l.day WHERE l.id = 1", false),
            ("r.at = l.day WHERE l.id = 3", false),
            // A constant in the key cannot be computed.
            (
                "r.title = l.title AND r.price = CAST($1 AS BIGINT) WHERE l.id < 3",
                true,
            ),
        ]
        .map(|(on, param)| {
            let sql = format!("SELECT l.id, r.id FROM l LEFT JOIN t r ON {on}");
            sessions.each_mut().map(|session| {
                let plan = session.prepare(&sql).unwrap().plan().explain();
                assert_eq!(plan.contains("IndexNestedLoopJoin"), index, "{sql}\n{plan}");
                outcome(session.execute_params(&sql, &text[..usize::from(param)]))
            })
        })
    };
    let expected = run(false);
    let failed = (expected.each_ref()).map(|results| results.each_ref().map(Result::is_err));
    assert_eq!(
        failed,
        [
            [false, false],
            [false, false],
            [true, false],
            [false, false],
            [true, false]
        ],
        "{expected:?}"
    );
    db.sql("CREATE INDEX a ON t (at); CREATE INDEX p ON t (price, title)");
    assert_eq!(run(true), expected);
}

/// Conditions on `_row_id` find rows without reading the others, and their values are computed
/// first. That tells a user nothing as long as it cannot name the column.
#[test]
fn a_user_cannot_name_the_row_id() {
    let db = TestDb::new("hidden_row_id");
    db.sql(SETUP);
    db.sql("GRANT INSERT ON l TO app; GRANT CREATE VIEW ON DATABASE TO app");
    let mut session = SqlSession::new(Arc::clone(&db));
    session.set_user(Some("app")).unwrap();
    for sql in [
        "SELECT id FROM l WHERE _row_id = 1",
        "SELECT id FROM t WHERE t._row_id > 1",
        "SELECT id FROM v WHERE _row_id < 1",
        "SELECT l.id FROM l JOIN t ON t._row_id = l.id",
        "UPDATE t SET price = 20 WHERE _row_id = 1",
        "UPDATE v SET price = 20 WHERE _row_id = 1",
        "UPDATE t SET price = 20 FROM l WHERE t._row_id = l.id",
        "DELETE FROM t WHERE _row_id = 1",
        "DELETE FROM v WHERE _row_id = 1",
        "DELETE FROM t USING l WHERE t._row_id = l.id",
        "INSERT INTO l (id) VALUES (9) RETURNING _row_id",
        "MERGE INTO t USING l ON t._row_id = l.id WHEN MATCHED THEN DELETE",
        "CREATE VIEW mine AS SELECT _row_id AS r FROM l",
    ] {
        let error = session.execute(sql).unwrap_err().to_string();
        assert!(error.contains("_row_id"), "{sql}: {error}");
        assert!(!error.contains("syntax"), "{sql}: {error}");
    }
}
