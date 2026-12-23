//! What sessions of a user write with SQL (§6.1 of the specification for users and permissions),
//! and tables that users create.

mod support;

use std::sync::Arc;

use fdb::sql::types::format_value;
use fdb::{Error, Result, SqlResult, SqlSession, Value};
use support::*;

/// §2.1 of the specification.
const EXAMPLE: &str = "
    CREATE TABLE members (space BIGINT, person VARCHAR, role VARCHAR NOT NULL,
        PRIMARY KEY (space, person));
    CREATE TABLE tasks (space BIGINT, id BIGINT, title VARCHAR NOT NULL,
        price BIGINT NOT NULL DEFAULT 0, done BOOLEAN NOT NULL DEFAULT FALSE,
        archived BOOLEAN NOT NULL DEFAULT FALSE, PRIMARY KEY (space, id));
    INSERT INTO members VALUES (1, 'ana', 'owner'), (1, 'bob', 'reader'), (2, 'bob', 'owner');
    INSERT INTO tasks VALUES (1, 1, 'Paint', 50, FALSE, FALSE), (1, 2, 'Sweep', 10, TRUE, TRUE),
        (2, 3, 'Gift', 777, FALSE, FALSE);
    CREATE USER tasks_app;
    GRANT SELECT, INSERT, UPDATE, DELETE ON tasks TO tasks_app;
    CREATE USER reports;
    GRANT SELECT (space, id, title, done), UPDATE (done) ON tasks TO reports
        WHERE space = 1 AND NOT archived;";

const TASKS: &str = "SELECT * FROM tasks ORDER BY space, id";

fn session(db: &TestDb, user: &str) -> SqlSession {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(Some(user)).unwrap();
    session
}

/// Rows joined by commas, the number of changed rows, or the error.
fn outcome(result: Result<SqlResult>) -> String {
    match result {
        Ok(SqlResult::Query { rows, .. }) => {
            let line = |row: &Vec<Value>| {
                let row: Vec<_> = row.iter().map(format_value).collect();
                row.join("|")
            };
            rows.iter().map(line).collect::<Vec<_>>().join(", ")
        }
        Ok(SqlResult::Mutation { rows_affected }) => format!("{rows_affected} rows"),
        Ok(SqlResult::CommandOk { .. }) => "ok".into(),
        Err(error) => format!("error: {error}"),
    }
}

fn host(db: &TestDb, sql: &str) -> String {
    outcome(SqlSession::new(Arc::clone(db)).execute(sql))
}

fn user(db: &TestDb, name: &str, sql: &str) -> String {
    outcome(session(db, name).execute(sql))
}

/// Run each statement of `name` in a transaction that is rolled back. The outcome must start with
/// the second entry, or contain it after `error: `. Then `read` of the host must return the third,
/// or the same as before if that is empty.
#[track_caller]
fn check(db: &TestDb, name: &str, read: &str, cases: &[(&str, &str, &str)]) {
    let before = host(db, read);
    for (sql, expected, after) in cases {
        let mut session = session(db, name);
        session.execute("BEGIN").unwrap();
        let prepared = session.prepare(sql).map(|_| ());
        let result = session.execute(sql);
        if prepared.is_err() {
            assert!(result.is_err(), "{sql}");
        }
        let found = outcome(result);
        let fits = match expected.strip_prefix("error: ") {
            Some(text) => found.starts_with("error: ") && found.contains(text),
            None => found == *expected,
        };
        assert!(fits, "{name}: {sql}\nexpected {expected}\nfound    {found}");
        session.set_user(None).unwrap();
        // A statement that failed after its first change leaves nothing to read.
        let rows = outcome(session.execute(read));
        if !rows.contains("must abort") {
            let after = if after.is_empty() { &before } else { *after };
            assert_eq!(rows, after, "{name}: {sql}");
        }
        session.execute("ROLLBACK").unwrap();
        assert_eq!(host(db, read), before, "{name}: {sql}");
    }
}

const DENIED: &str = "error: access denied";

#[test]
fn the_example_works_as_sql() {
    let db = TestDb::new("write_example");
    db.sql(EXAMPLE);
    let [paint, sweep, gift] = [
        "1|1|Paint|50|false|false",
        "1|2|Sweep|10|true|true",
        "2|3|Gift|777|false|false",
    ];
    let all = |rows: &[&str]| rows.join(", ");
    check(
        &db,
        "tasks_app",
        TASKS,
        &[
            (
                "INSERT INTO tasks (space, id, title) VALUES (3, 1, 'New')",
                "1 rows",
                &all(&[paint, sweep, gift, "3|1|New|0|false|false"]),
            ),
            (
                "UPDATE tasks SET price = price + 1 WHERE id = 3 RETURNING price",
                "778",
                &all(&[paint, sweep, "2|3|Gift|778|false|false"]),
            ),
            (
                "DELETE FROM tasks WHERE archived",
                "1 rows",
                &all(&[paint, gift]),
            ),
        ],
    );
    let ticked = all(&["1|1|Paint|50|true|false", sweep, gift]);
    let unknown = |column: &str| format!("error: {column}");
    check(
        &db,
        "reports",
        TASKS,
        &[
            ("UPDATE tasks SET done = TRUE", "1 rows", &ticked),
            (
                "UPDATE tasks SET done = NOT done WHERE title = 'Paint' RETURNING *",
                "1|1|Paint|true",
                &ticked,
            ),
            (
                "UPDATE tasks AS t SET done = TRUE WHERE t.id = 1",
                "1 rows",
                &ticked,
            ),
            // Hidden rows are not there.
            (
                "UPDATE tasks SET done = FALSE WHERE id = 2 RETURNING id",
                "",
                "",
            ),
            ("UPDATE tasks SET done = TRUE WHERE id = 3", "0 rows", ""),
            // Without the right, also if nothing changes.
            ("UPDATE tasks SET title = 'x'", DENIED, ""),
            ("UPDATE tasks SET title = title", DENIED, ""),
            ("UPDATE tasks SET title = title WHERE FALSE", DENIED, ""),
            ("DELETE FROM tasks", DENIED, ""),
            ("DELETE FROM tasks WHERE id = 3", DENIED, ""),
            (
                "INSERT INTO tasks (space, id, title) VALUES (1, 9, 'x')",
                DENIED,
                "",
            ),
            // Hidden columns fail like missing ones.
            (
                "UPDATE tasks SET price = 1",
                &unknown("unknown column 'price'"),
                "",
            ),
            (
                "UPDATE tasks SET nothing = 1",
                &unknown("unknown column 'nothing'"),
                "",
            ),
            ("UPDATE tasks SET done = price > 1", &unknown("price"), ""),
            (
                "UPDATE tasks SET done = TRUE WHERE archived",
                &unknown("archived"),
                "",
            ),
            (
                "UPDATE tasks SET done = TRUE WHERE _row_id = 1",
                &unknown("_row_id"),
                "",
            ),
            (
                "UPDATE tasks SET done = TRUE RETURNING price",
                &unknown("price"),
                "",
            ),
            (
                "UPDATE tasks SET done = TRUE RETURNING _row_id",
                &unknown("_row_id"),
                "",
            ),
            // Conditions of the statement only see the rows of the user.
            (
                "UPDATE tasks SET done = TRUE WHERE 1 / (id - 3) < 5",
                "1 rows",
                &ticked,
            ),
            (
                "UPDATE tasks SET done = TRUE WHERE 1 / (id - 2) < 5",
                "1 rows",
                &ticked,
            ),
            // Relations that it does not know.
            (
                "UPDATE members SET role = 'owner'",
                "error: table 'members' not found",
                "",
            ),
            (
                "DELETE FROM members",
                "error: table 'members' not found",
                "",
            ),
            (
                "INSERT INTO members VALUES (1, 'x', 'x')",
                "error: table 'members' not found",
                "",
            ),
        ],
    );
}

#[test]
fn an_insert_names_only_columns_with_the_right() {
    let db = TestDb::new("write_insert");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT DEFAULT 7, c BIGINT);
         CREATE TABLE strict (id BIGINT PRIMARY KEY, must BIGINT NOT NULL, a BIGINT);
         INSERT INTO t VALUES (1, 1, 1, 1);
         CREATE USER u; CREATE USER letter; CREATE USER some;
         GRANT SELECT (id, a, b), INSERT (id, a) ON t TO u WHERE a < 10;
         GRANT INSERT (id, a) ON t TO letter WHERE a < 10;
         GRANT SELECT (id, a), INSERT ON t TO some;
         GRANT SELECT (id, a), INSERT (id, a) ON strict TO u;
         GRANT SELECT, INSERT (id, a) ON strict TO some;",
    );
    let read = "SELECT * FROM t ORDER BY id";
    let new = "1|1|1|1, 2|3|7|NULL";
    check(
        &db,
        "u",
        read,
        &[
            ("INSERT INTO t (id, a) VALUES (2, 3)", "1 rows", new),
            (
                "INSERT INTO t (id, a) SELECT id + 1, 3 FROM t RETURNING *",
                "2|3|7",
                new,
            ),
            // `SELECT *` has a column that it may not set.
            ("INSERT INTO t VALUES (2, 3, 7)", DENIED, ""),
            ("INSERT INTO t (id, a, b) VALUES (2, 3, 7)", DENIED, ""),
            (
                "INSERT INTO t (id, a, b) VALUES (2, 3, DEFAULT)",
                DENIED,
                "",
            ),
            (
                "INSERT INTO t (id, c) VALUES (2, 3)",
                "error: unknown column 'c'",
                "",
            ),
            (
                "INSERT INTO t (id, a) VALUES (2, 3) RETURNING c",
                "error: c",
                "",
            ),
            // The condition is checked before the key.
            ("INSERT INTO t (id, a) VALUES (2, 10)", DENIED, ""),
            ("INSERT INTO t (id, a) VALUES (1, 10)", DENIED, ""),
            ("INSERT INTO t (id, a) VALUES (2, NULL)", DENIED, ""),
            ("INSERT INTO t (id, a) VALUES (1, 3)", "error: t_pkey", ""),
            ("INSERT INTO t (id, a) VALUES (2, 3), (3, 11)", DENIED, ""),
            ("INSERT INTO t (id, a) VALUES (NULL, 3)", "error: 'id'", ""),
        ],
    );
    check(
        &db,
        "letter",
        read,
        &[
            ("INSERT INTO t (id, a) VALUES (2, 3)", "1 rows", new),
            ("INSERT INTO t VALUES (2, 3)", "1 rows", new),
            (
                "INSERT INTO t VALUES (2, 3) ON CONFLICT DO NOTHING",
                "1 rows",
                new,
            ),
            // It learns that the key exists, but not from which index.
            ("INSERT INTO t VALUES (1, 3)", "error: unique", ""),
            (
                "INSERT INTO t VALUES (1, 3) ON CONFLICT DO NOTHING",
                "error: unique",
                "",
            ),
            ("INSERT INTO t VALUES (2, 11)", DENIED, ""),
            ("INSERT INTO t VALUES (2, 3) RETURNING id", DENIED, ""),
            (
                "INSERT INTO t VALUES (2, 3) ON CONFLICT (id) DO NOTHING",
                DENIED,
                "",
            ),
            ("INSERT INTO t SELECT id, a FROM t", DENIED, ""),
            ("UPDATE t SET a = 1", DENIED, ""),
            ("DELETE FROM t", DENIED, ""),
        ],
    );
    let error = user(&db, "letter", "INSERT INTO t VALUES (1, 3)");
    assert!(!error.contains("pkey"), "{error}");
    // Rights to insert columns that it does not read. It knows their names from them.
    check(
        &db,
        "some",
        read,
        &[
            (
                "INSERT INTO t (id, a, b, c) VALUES (2, 3, 7, NULL)",
                "1 rows",
                new,
            ),
            ("INSERT INTO t (id, a) VALUES (2, 3)", "1 rows", new),
            ("INSERT INTO t VALUES (2, 3)", "1 rows", new),
            ("INSERT INTO t VALUES (2, 3) RETURNING *", "2|3", new),
            ("INSERT INTO t VALUES (2, 3) RETURNING b", "error: b", ""),
        ],
    );
    // A column that must have a value and is not set.
    let read = "SELECT * FROM strict";
    let sql = "INSERT INTO strict (id, a) VALUES (1, 2)";
    check(&db, "u", read, &[(sql, DENIED, "")]);
    check(&db, "some", read, &[(sql, "error: 'must'", "")]);
    assert!(!user(&db, "u", sql).contains("must"));
}

#[test]
fn a_readable_row_that_must_not_change_fails_the_statement() {
    let db = TestDb::new("write_rows");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, own BOOLEAN, x BIGINT);
         INSERT INTO t VALUES (1, 1, TRUE, 1), (2, 1, FALSE, 2), (3, 2, TRUE, 3);
         CREATE USER u; GRANT SELECT ON t TO u WHERE space = 1;
         GRANT UPDATE, DELETE ON t TO u WHERE own",
    );
    let read = "SELECT * FROM t ORDER BY id";
    let [a, b, c] = ["1|1|true|1", "2|1|false|2", "3|2|true|3"];
    check(
        &db,
        "u",
        read,
        &[
            (
                "UPDATE t SET x = 9 WHERE own",
                "1 rows",
                &format!("1|1|true|9, {b}, {c}"),
            ),
            (
                "DELETE FROM t WHERE own RETURNING id",
                "1",
                &format!("{b}, {c}"),
            ),
            ("UPDATE t SET x = 9", DENIED, ""),
            ("UPDATE t SET x = 9 WHERE id = 2", DENIED, ""),
            ("DELETE FROM t", DENIED, ""),
            ("DELETE FROM t WHERE id = 2", DENIED, ""),
            // The new row must stay readable and meet the condition of the action.
            ("UPDATE t SET space = 2 WHERE id = 1", DENIED, ""),
            ("UPDATE t SET own = FALSE WHERE id = 1", DENIED, ""),
            ("UPDATE t SET own = TRUE WHERE id = 2", DENIED, ""),
            // Hidden rows are not found, but their keys show.
            ("DELETE FROM t WHERE id = 3", "0 rows", ""),
            ("UPDATE t SET id = 3 WHERE id = 1", "error: t_pkey", ""),
        ],
    );
    // A statement that failed after its first change must abort.
    let mut s = session(&db, "u");
    s.execute("BEGIN").unwrap();
    assert!(s.execute("UPDATE t SET x = 6").is_err());
    let error = s.execute("COMMIT").unwrap_err();
    assert!(!error.to_string().contains(char::is_numeric), "{error}");
    let _ = s.execute("ROLLBACK");
    assert_eq!(host(&db, read), format!("{a}, {b}, {c}"));
    // One that failed before it leaves the transaction as it was.
    s.execute("BEGIN").unwrap();
    s.execute("UPDATE t SET x = 5 WHERE id = 1").unwrap();
    assert!(s.execute("UPDATE t SET x = 6 WHERE id = 2").is_err());
    s.execute("COMMIT").unwrap();
    assert_eq!(host(&db, read), format!("1|1|true|5, {b}, {c}"));
}

#[test]
fn on_conflict_does_not_touch_or_show_hidden_rows() {
    let db = TestDb::new("write_conflict");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, x BIGINT, code BIGINT, h BIGINT);
         CREATE UNIQUE INDEX by_code ON t (code); CREATE UNIQUE INDEX by_h ON t (h);
         INSERT INTO t VALUES (1, 1, 10, 100, 1000), (2, 2, 20, 200, 2000);
         CREATE USER u; CREATE USER adds;
         GRANT SELECT (id, space, x, code), INSERT (id, space, x, code), UPDATE (x) ON t TO u
            WHERE space = 1;
         GRANT SELECT, INSERT ON t TO adds WHERE space = 1",
    );
    let read = "SELECT * FROM t ORDER BY id";
    let row = "2|2|20|200|2000";
    let insert = "INSERT INTO t (id, space, x, code) VALUES";
    let sql = |rest: &str| format!("{insert} {rest}");
    let set = "DO UPDATE SET x = excluded.x + t.x";
    let cases = [
        (
            format!("(1, 1, 5, 1) ON CONFLICT (id) {set}"),
            "1 rows",
            format!("1|1|15|100|1000, {row}"),
        ),
        (
            format!("(1, 1, 5, 1) ON CONFLICT (id) {set} RETURNING *"),
            "1|1|15|100",
            format!("1|1|15|100|1000, {row}"),
        ),
        (
            format!("(1, 1, 5, 1) ON CONFLICT (id) {set} WHERE t.x > 10"),
            "0 rows",
            String::new(),
        ),
        (
            "(1, 1, 5, 1) ON CONFLICT DO NOTHING".into(),
            "0 rows",
            String::new(),
        ),
        (
            "(5, 1, 5, 100) ON CONFLICT (code) DO NOTHING".into(),
            "0 rows",
            String::new(),
        ),
        // The row in the way is hidden.
        (
            format!("(2, 1, 5, 1) ON CONFLICT (id) {set}"),
            "error: t_pkey",
            String::new(),
        ),
        (
            "(2, 1, 5, 1) ON CONFLICT (id) DO NOTHING".into(),
            "error: t_pkey",
            String::new(),
        ),
        (
            "(2, 1, 5, 1) ON CONFLICT DO NOTHING".into(),
            "error: t_pkey",
            String::new(),
        ),
        (
            "(5, 1, 5, 200) ON CONFLICT DO NOTHING".into(),
            "error: by_code",
            String::new(),
        ),
        // The new row is checked before anything tells whether there is a conflict.
        (
            format!("(1, 2, 5, 1) ON CONFLICT (id) {set}"),
            DENIED,
            String::new(),
        ),
        (
            "(1, 2, 5, 1) ON CONFLICT DO NOTHING".into(),
            DENIED,
            String::new(),
        ),
        // Columns
        (
            "(1, 1, 5, 1) ON CONFLICT (id) DO UPDATE SET code = 1".into(),
            DENIED,
            String::new(),
        ),
        (
            "(1, 1, 5, 1) ON CONFLICT (id) DO UPDATE SET h = 1".into(),
            "error: unknown column 'h'",
            String::new(),
        ),
        (
            "(1, 1, 5, 1) ON CONFLICT (id) DO UPDATE SET x = t.h".into(),
            "error: h",
            String::new(),
        ),
        (
            "(1, 1, 5, 1) ON CONFLICT (id) DO UPDATE SET x = excluded.h".into(),
            "error: h",
            String::new(),
        ),
        (
            "(1, 1, 5, 1) ON CONFLICT (h) DO NOTHING".into(),
            "error: h",
            String::new(),
        ),
        (
            "(1, 1, 5, 1) ON CONFLICT ON CONSTRAINT by_h DO NOTHING".into(),
            "error: by_h",
            String::new(),
        ),
    ];
    for (rest, expected, after) in &cases {
        check(&db, "u", read, &[(&sql(rest), expected, after)]);
    }
    let text = |name: &str| {
        let on = format!("(1, 1, 5, 1) ON CONFLICT ON CONSTRAINT {name} DO NOTHING");
        user(&db, "u", &sql(&on)).replace(name, "@")
    };
    assert_eq!(text("by_h"), text("missing"));
    // `DO UPDATE` needs the right, also if there is no conflict.
    check(
        &db,
        "adds",
        read,
        &[
            (
                "INSERT INTO t VALUES (7, 1, 1, 1, 1) ON CONFLICT (id) DO UPDATE SET x = 1",
                DENIED,
                "",
            ),
            (
                "INSERT INTO t VALUES (1, 1, 1, 1, 1) ON CONFLICT (id) DO NOTHING",
                "0 rows",
                "",
            ),
        ],
    );
}

#[test]
fn joined_writes_and_merge_see_only_what_the_user_reads() {
    let db = TestDb::new("write_merge");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, x BIGINT, h BIGINT);
         CREATE TABLE s (id BIGINT, y BIGINT, h BIGINT);
         INSERT INTO t VALUES (1, 1, 10, 0), (2, 2, 20, 0), (3, 1, 30, 0);
         INSERT INTO s VALUES (1, 5, 0), (2, 6, 0), (4, 7, 0), (9, 8, 1);
         CREATE USER u; CREATE USER one;
         GRANT SELECT (id, space, x), INSERT (id, space, x), UPDATE (x), DELETE ON t TO u
            WHERE space = 1;
         GRANT SELECT (id, y) ON s TO u WHERE h = 0;
         GRANT SELECT (id, space, x), UPDATE (x) ON t TO one; GRANT SELECT ON s TO one",
    );
    let read = "SELECT id, space, x FROM t ORDER BY id";
    let merge = "MERGE INTO t USING s ON t.id = s.id";
    let cases = [
        (
            "UPDATE t SET x = s.y FROM s WHERE s.id = t.id",
            "1 rows",
            "1|1|5, 2|2|20, 3|1|30",
        ),
        (
            "UPDATE t SET x = s.y FROM s WHERE s.id = t.id RETURNING t.id, s.y",
            "1|5",
            "1|1|5, 2|2|20, 3|1|30",
        ),
        (
            "UPDATE t SET x = 1 FROM s WHERE s.id = t.id AND 1 / (t.id - 2) < 5",
            "1 rows",
            "1|1|1, 2|2|20, 3|1|30",
        ),
        (
            "UPDATE t SET x = o.x FROM t AS o WHERE o.id = t.id + 1",
            "0 rows",
            "",
        ),
        (
            "UPDATE t SET x = s.h FROM s WHERE s.id = t.id",
            "error: h",
            "",
        ),
        (
            "UPDATE t SET x = t.h FROM s WHERE s.id = t.id",
            "error: h",
            "",
        ),
        (
            "UPDATE t SET x = 1 FROM s WHERE t._row_id = 1",
            "error: _row_id",
            "",
        ),
        (
            "UPDATE t SET space = 1 FROM s WHERE s.id = t.id",
            DENIED,
            "",
        ),
        (
            "DELETE FROM t USING s WHERE s.id = t.id",
            "1 rows",
            "2|2|20, 3|1|30",
        ),
        (
            "DELETE FROM t USING s WHERE s.id = t.id RETURNING *",
            "1|1|10|1|5",
            "2|2|20, 3|1|30",
        ),
        (
            "DELETE FROM t USING s WHERE s.id = t.id AND t.h = 0",
            "error: h",
            "",
        ),
    ];
    check(&db, "u", read, &cases);
    let cases = [
        (
            " WHEN MATCHED THEN UPDATE SET x = s.y",
            "1 rows",
            "1|1|5, 2|2|20, 3|1|30",
        ),
        (" WHEN MATCHED THEN DELETE", "1 rows", "2|2|20, 3|1|30"),
        // Hidden rows do not match, so the key is taken.
        (
            " WHEN NOT MATCHED THEN INSERT (id, space, x) VALUES (s.id, 1, s.y)",
            "error: t_pkey",
            "",
        ),
        (
            " WHEN NOT MATCHED AND s.id <> 2 THEN INSERT (id, space, x) VALUES (s.id, 1, s.y)",
            "1 rows",
            "1|1|10, 2|2|20, 3|1|30, 4|1|7",
        ),
        (
            " WHEN NOT MATCHED AND s.id = 4 THEN INSERT (id, space, x) VALUES (4, 2, 1)",
            DENIED,
            "",
        ),
        (" WHEN MATCHED THEN UPDATE SET space = 1", DENIED, ""),
        (
            " WHEN MATCHED THEN UPDATE SET h = 1",
            "error: unknown column 'h'",
            "",
        ),
        (" WHEN MATCHED AND t.h = 0 THEN DELETE", "error: h", ""),
        (" WHEN MATCHED AND s.h = 0 THEN DELETE", "error: h", ""),
        (
            " WHEN NOT MATCHED BY SOURCE THEN DELETE",
            "1 rows",
            "1|1|10, 2|2|20",
        ),
    ];
    for (rest, expected, after) in cases {
        check(
            &db,
            "u",
            read,
            &[(&format!("{merge}{rest}"), expected, after)],
        );
    }
    // All actions need their rights, also those that never run.
    let update = " WHEN MATCHED THEN UPDATE SET x = 1";
    for (rest, expected) in [
        (update.to_string(), "2 rows"),
        (" WHEN MATCHED AND FALSE THEN DELETE".into(), DENIED),
        (
            format!("{update} WHEN NOT MATCHED AND FALSE THEN INSERT (id) VALUES (1)"),
            DENIED,
        ),
    ] {
        let after = if expected == DENIED {
            ""
        } else {
            "1|1|1, 2|2|1, 3|1|30"
        };
        check(
            &db,
            "one",
            read,
            &[(&format!("{merge}{rest}"), expected, after)],
        );
    }
}

#[test]
fn a_view_checks_new_rows_even_without_a_check_option() {
    let db = TestDb::new("write_views");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT DEFAULT 1, x BIGINT, h BIGINT);
         INSERT INTO t VALUES (1, 1, 10, 0), (2, 2, 20, 0), (3, 1, 30, 1);
         CREATE VIEW v AS SELECT id AS key, space, x AS num, h FROM t WHERE space = 1;
         CREATE VIEW w AS SELECT key, num, h FROM v WHERE num < 100;
         CREATE USER u;
         GRANT SELECT (key, num), INSERT (key, num), UPDATE (num), DELETE ON w TO u WHERE num > 5",
    );
    let read = "SELECT * FROM t ORDER BY id";
    let rest = "2|2|20|0, 3|1|30|1";
    let changed = format!("1|1|11|0, {rest}");
    // The host can still move rows out of a view.
    check(
        &db,
        "u",
        read,
        &[
            (
                "UPDATE w SET num = num + 1 WHERE key = 1",
                "1 rows",
                &changed,
            ),
            (
                "UPDATE w SET num = 11 WHERE key = 1 RETURNING *",
                "1|11",
                &changed,
            ),
            (
                "INSERT INTO w (key, num) VALUES (4, 6)",
                "1 rows",
                &format!("1|1|10|0, {rest}, 4|1|6|NULL"),
            ),
            (
                "INSERT INTO w VALUES (4, 6) RETURNING *",
                "4|6",
                &format!("1|1|10|0, {rest}, 4|1|6|NULL"),
            ),
            ("DELETE FROM w WHERE num < 20", "1 rows", rest),
            ("UPDATE w SET num = 100 WHERE key = 1", DENIED, ""),
            ("UPDATE w SET num = 5 WHERE key = 1", DENIED, ""),
            ("INSERT INTO w VALUES (4, 100)", DENIED, ""),
            ("INSERT INTO w VALUES (4, 5)", DENIED, ""),
            ("UPDATE w SET key = 7", DENIED, ""),
            ("UPDATE w SET h = 7", "error: unknown column 'h'", ""),
            ("UPDATE w SET num = h", "error: h", ""),
            ("UPDATE w SET num = 6 WHERE key = 2", "0 rows", ""),
            (
                "DELETE FROM w WHERE 1 / (key - 2) < 5 AND key = 1",
                "1 rows",
                rest,
            ),
            ("INSERT INTO w VALUES (2, 6)", "error: 'w'", ""),
            ("INSERT INTO w VALUES (NULL, 6)", "error: 'key'", ""),
            (
                "INSERT INTO v VALUES (4, 1, 6, 1)",
                "error: table 'v' not found",
                "",
            ),
            ("UPDATE t SET x = 1", "error: table 't' not found", ""),
        ],
    );
    let error = user(&db, "u", "INSERT INTO w VALUES (2, 6)");
    assert!(!error.contains("'t'") && !error.contains("id"), "{error}");
    assert_eq!(host(&db, "UPDATE w SET num = 100 WHERE key = 1"), "1 rows");
}

#[test]
fn a_view_that_cannot_be_written_does_not_tell_why() {
    let db = TestDb::new("write_not_updatable");
    db.sql(
        "CREATE TABLE secret (id BIGINT PRIMARY KEY, x BIGINT);
         CREATE VIEW inner_secret AS SELECT id, COUNT(*) AS n FROM secret GROUP BY id;
         CREATE VIEW v AS SELECT id, n FROM inner_secret;
         CREATE VIEW computed AS SELECT id, x + 1 AS y FROM secret;
         CREATE USER u; CREATE USER reads;
         GRANT SELECT, INSERT, UPDATE, DELETE ON v TO u; GRANT SELECT ON v TO reads;
         GRANT SELECT, INSERT, UPDATE, DELETE ON computed TO u",
    );
    for sql in [
        "INSERT INTO v VALUES (1, 1)",
        "UPDATE v SET n = 1",
        "DELETE FROM v",
    ] {
        assert!(
            host(&db, sql).contains("inner_secret"),
            "{}",
            host(&db, sql)
        );
        let error = user(&db, "u", sql);
        assert!(
            error.contains("view 'v'") && !error.contains("secret"),
            "{error}"
        );
        // The missing right comes first.
        assert!(user(&db, "reads", sql).starts_with(DENIED), "{sql}");
    }
    let error = user(&db, "u", "UPDATE computed SET y = 1");
    assert!(
        error.contains("'computed'") && !error.contains("secret"),
        "{error}"
    );
}

#[test]
fn a_view_of_a_user_needs_its_rights_and_those_of_the_writer() {
    let db = TestDb::new("write_own_views");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, x BIGINT);
         INSERT INTO t VALUES (1, 1, 10), (2, 2, 20), (3, 1, 30);
         CREATE USER maker; CREATE USER other;
         GRANT CREATE VIEW, CREATE TABLE ON DATABASE TO maker;
         GRANT SELECT, UPDATE (x), DELETE ON t TO maker WHERE space = 1",
    );
    assert_eq!(
        user(&db, "maker", "CREATE VIEW v AS SELECT id, x, space FROM t"),
        "ok"
    );
    db.sql("GRANT SELECT, UPDATE ON v TO other WHERE x < 20");
    let read = "SELECT id, x FROM t ORDER BY id";
    check(
        &db,
        "maker",
        read,
        &[
            ("UPDATE v SET x = 11", "2 rows", "1|11, 2|20, 3|11"),
            ("UPDATE v SET space = 2 WHERE id = 1", DENIED, ""),
            ("INSERT INTO v VALUES (4, 1, 1)", DENIED, ""),
            ("DELETE FROM v", "2 rows", "2|20"),
        ],
    );
    check(
        &db,
        "other",
        read,
        &[
            ("UPDATE v SET x = 11", "1 rows", "1|11, 2|20, 3|30"),
            ("UPDATE v SET x = 20", DENIED, ""),
            ("UPDATE v SET space = 2", DENIED, ""),
            ("DELETE FROM v", DENIED, ""),
        ],
    );
    // Nothing limits a view over an own table.
    for sql in [
        "CREATE TABLE own (id BIGINT PRIMARY KEY, x BIGINT)",
        "CREATE VIEW over AS SELECT * FROM own",
    ] {
        assert_eq!(user(&db, "maker", sql), "ok");
    }
    assert_eq!(
        user(&db, "maker", "INSERT INTO over VALUES (1, 1)"),
        "1 rows"
    );
    assert_eq!(
        user(&db, "maker", "UPDATE over SET x = 2 RETURNING *"),
        "1|2"
    );
    assert_eq!(user(&db, "maker", "DELETE FROM over"), "1 rows");
}

#[test]
fn an_instead_of_trigger_runs_with_the_rights_of_the_host() {
    let db = TestDb::new("write_triggers");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT, secret BIGINT);
         CREATE TABLE log (what VARCHAR); INSERT INTO t VALUES (1, 10, 5), (2, 20, 6);
         CREATE VIEW v AS SELECT id, x, secret FROM t;
         CREATE TRIGGER up INSTEAD OF UPDATE ON v FOR EACH ROW BEGIN
             UPDATE t SET x = NEW.x WHERE id = OLD.id; INSERT INTO log VALUES ('up'); END;
         CREATE TRIGGER ins INSTEAD OF INSERT ON v FOR EACH ROW BEGIN
             INSERT INTO t VALUES (NEW.id, NEW.x, 1); END;
         CREATE USER u; GRANT SELECT (id, x), UPDATE (x), INSERT (id, x) ON v TO u WHERE id < 2;",
    );
    let read = "SELECT id, x, (SELECT COUNT(*) FROM log) FROM t ORDER BY id";
    check(
        &db,
        "u",
        read,
        &[
            ("UPDATE v SET x = 11", "1 rows", "1|11|1, 2|20|1"),
            ("UPDATE v SET x = 11 WHERE id = 2", "0 rows", ""),
            ("UPDATE v SET id = 0", DENIED, ""),
            ("UPDATE v SET x = secret", "error: secret", ""),
            (
                "INSERT INTO v (id, x) VALUES (0, 1)",
                "1 rows",
                "0|1|0, 1|10|0, 2|20|0",
            ),
            ("INSERT INTO v (id, x) VALUES (3, 1)", DENIED, ""),
            // The error comes from a statement that the user does not know.
            ("INSERT INTO v (id, x) VALUES (1, 1)", "error: ", ""),
            ("DELETE FROM v", DENIED, ""),
        ],
    );
    let error = user(&db, "u", "INSERT INTO v (id, x) VALUES (1, 1)");
    assert!(!error.contains("'t'") && !error.contains("pkey"), "{error}");
}

#[test]
fn an_error_of_a_view_of_others_is_withheld_when_a_write_commits() {
    let db = TestDb::new("write_commit");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT); INSERT INTO t VALUES (1, 1);
         CREATE MATERIALIZED VIEW hidden AS SELECT id, 1 / (x - 5) AS y FROM t;
         CREATE USER u; GRANT SELECT, INSERT, UPDATE ON t TO u",
    );
    let plain = host(&db, "UPDATE t SET x = 5");
    let mut s = session(&db, "u");
    for begin in [false, true] {
        if begin {
            s.execute("BEGIN").unwrap();
        }
        let mut result = s.execute("UPDATE t SET x = 5");
        if begin {
            result.unwrap();
            result = s.execute("COMMIT");
        }
        let error = outcome(result);
        assert!(
            !error.contains("zero") && !error.contains("hidden"),
            "{error}"
        );
        assert_eq!(
            error.starts_with("error"),
            plain.starts_with("error"),
            "{plain}"
        );
    }
}

#[test]
fn a_prepared_write_ends_with_the_rights_it_was_planned_with() {
    let db = TestDb::new("write_prepared");
    db.sql(EXAMPLE);
    let mut s = session(&db, "reports");
    let tick = s
        .prepare("UPDATE tasks SET done = NOT done WHERE id = $1")
        .unwrap();
    let id = [Value::Int64(1)];
    assert_eq!(outcome(s.execute_prepared(&tick, &id)), "1 rows");
    db.sql("REVOKE UPDATE ON tasks FROM reports");
    let error = s.execute_prepared(&tick, &id).unwrap_err();
    assert!(matches!(error, Error::RightsChanged(_)), "{error:?}");
    assert!(host(&db, TASKS).starts_with("1|1|Paint|50|true"));
    // Not in the middle of a transaction either.
    db.sql("GRANT UPDATE (done) ON tasks TO reports WHERE space = 1");
    let tick = s.prepare("UPDATE tasks SET done = FALSE").unwrap();
    s.execute("BEGIN").unwrap();
    db.sql("REVOKE UPDATE ON tasks FROM reports");
    assert!(s.execute_prepared(&tick, &[]).is_err());
    assert!(s.execute("UPDATE tasks SET done = FALSE").is_err());
    s.execute("ROLLBACK").unwrap();
    // The statement of one user is not for another.
    let theirs = session(&db, "tasks_app")
        .prepare("DELETE FROM tasks")
        .unwrap();
    assert!(s.execute_prepared(&theirs, &[]).is_err());
    assert_eq!(host(&db, "SELECT COUNT(*) FROM tasks"), "3");
}

/// The statements of a creator, and what they leave: whether the table is still there.
const DDL: [&str; 9] = [
    "ALTER TABLE mine ADD COLUMN z BIGINT DEFAULT 3",
    "ALTER TABLE mine RENAME TO other",
    "CREATE INDEX more ON mine (b)",
    "CREATE UNIQUE INDEX more ON mine (b)",
    "DROP INDEX by_b",
    "TRUNCATE mine",
    "TRUNCATE TABLE mine, mine",
    "DROP TABLE mine",
    "DROP TABLE IF EXISTS mine",
];

#[test]
fn only_the_creator_and_the_host_change_a_table() {
    for reopened in [false, true] {
        for who in ["maker", "host", "reader", "stranger", "dropped"] {
            let mut db = TestDb::new(&format!("write_ddl_{who}_{reopened}"));
            db.sql(
                "CREATE USER maker; CREATE USER reader; CREATE USER stranger;
                 GRANT CREATE TABLE ON DATABASE TO maker; GRANT CREATE TABLE ON DATABASE TO reader;
                 GRANT CREATE TABLE ON DATABASE TO stranger;
                 GRANT CREATE VIEW ON DATABASE TO reader",
            );
            for (i, sql) in DDL.iter().enumerate() {
                let mut maker = session(&db, "maker");
                maker
                    .execute_batch(
                        "CREATE TABLE mine (a BIGINT PRIMARY KEY, b BIGINT);
                         CREATE INDEX by_b ON mine (b); INSERT INTO mine VALUES (1, 2)",
                    )
                    .unwrap();
                drop(maker);
                db.sql("GRANT SELECT, INSERT, UPDATE, DELETE ON mine TO reader");
                if reopened {
                    db.reopen();
                }
                let shape = |db: &TestDb| {
                    let columns = host(db, "SELECT * FROM mine");
                    (columns, host(db, "SHOW INDEXES"), host(db, "SHOW TABLES"))
                };
                let before = shape(&db);
                match who {
                    "maker" => assert_eq!(user(&db, who, sql), "ok", "{sql}"),
                    "host" => assert_eq!(host(&db, sql), "ok", "{sql}"),
                    "dropped" => {
                        // The table stays, and belongs to nobody but the host.
                        db.sql(
                            "DROP USER maker; CREATE USER maker; \
                                GRANT CREATE TABLE ON DATABASE TO maker",
                        );
                        let error = user(&db, "maker", sql);
                        assert!(
                            error.contains("not found") || error == "ok",
                            "{sql}: {error}"
                        );
                    }
                    "reader" => {
                        let error = user(&db, who, sql);
                        assert!(error.contains("access denied"), "{sql}: {error}");
                    }
                    _ => {
                        let error = user(&db, who, sql);
                        let missing = error.contains("not found");
                        assert!(missing || sql.contains("IF EXISTS"), "{sql}: {error}");
                    }
                }
                let changed = shape(&db) != before;
                assert_eq!(
                    changed,
                    matches!(who, "maker" | "host"),
                    "{i}: {sql} as {who}"
                );
                db.sql("DROP TABLE IF EXISTS mine; DROP TABLE IF EXISTS other");
            }
        }
    }
}

#[test]
fn a_creator_has_all_rights_to_its_table_but_cannot_grant_them() {
    let mut db = TestDb::new("write_own");
    db.sql(
        "CREATE TABLE theirs (id BIGINT PRIMARY KEY, x BIGINT, h BIGINT);
         INSERT INTO theirs VALUES (1, 5, 7), (2, 50, 8);
         CREATE USER maker; CREATE USER other; CREATE USER nothing;
         GRANT CREATE TABLE, CREATE VIEW ON DATABASE TO maker;
         GRANT SELECT (id, x) ON theirs TO maker WHERE x < 10",
    );
    let ok = |sql: &str, expected: &str| assert_eq!(user(&db, "maker", sql), expected, "{sql}");
    ok("CREATE TABLE a (id BIGINT PRIMARY KEY, x BIGINT)", "ok");
    ok("INSERT INTO a VALUES (1, 1), (2, 2)", "2 rows");
    ok("UPDATE a SET x = 3 WHERE id = 1 RETURNING *", "1|3");
    ok("DELETE FROM a WHERE id = 2", "1 rows");
    ok("SELECT * FROM a", "1|3");
    assert!(user(&db, "maker", "CREATE TABLE b AS SELECT * FROM theirs").starts_with("ok"));
    ok("SELECT * FROM b", "1|5");
    assert!(user(&db, "maker", "SELECT id INTO c FROM theirs").starts_with("ok"));
    ok("SELECT * FROM c", "1");
    ok("CREATE TABLE IF NOT EXISTS c (x BIGINT)", "ok");
    let denied = |name: &str, sql: &str| {
        let error = user(&db, name, sql);
        assert!(error.starts_with(DENIED), "{name}: {sql}: {error}");
    };
    denied("maker", "GRANT SELECT ON a TO other");
    denied("maker", "CREATE TEMP TABLE x (a BIGINT)");
    denied("maker", "CREATE TEMP TABLE x AS SELECT 1 AS a");
    denied("maker", "SELECT 1 AS a INTO TEMP x");
    denied("maker", "ALTER TABLE a DROP COLUMN x");
    denied("maker", "ALTER TABLE a ENABLE CDC");
    denied("nothing", "CREATE TABLE x (a BIGINT)");
    denied("nothing", "CREATE TABLE x AS SELECT 1 AS a");
    denied("nothing", "SELECT 1 AS a INTO x");
    denied("nothing", "CREATE TABLE a (a BIGINT)");
    // Others see nothing without a right, and only that right with one.
    for sql in [
        "SELECT * FROM a",
        "DROP TABLE a",
        "INSERT INTO a VALUES (5, 5)",
    ] {
        assert!(user(&db, "other", sql).contains("not found"), "{sql}");
    }
    db.sql("GRANT SELECT (id) ON a TO other");
    assert_eq!(user(&db, "other", "SELECT * FROM a"), "1");
    denied("other", "DELETE FROM a");
    // All of this is stored.
    db.reopen();
    assert_eq!(user(&db, "maker", "INSERT INTO a VALUES (9, 9)"), "1 rows");
    db.sql("REVOKE CREATE TABLE ON DATABASE FROM maker");
    assert!(user(&db, "maker", "CREATE TABLE d (x BIGINT)").starts_with(DENIED));
    assert_eq!(user(&db, "maker", "DROP TABLE a"), "ok");
}

#[test]
fn ddl_errors_name_only_what_the_user_knows() {
    let db = TestDb::new("write_ddl_errors");
    db.sql(
        "CREATE USER maker; CREATE USER other;
         GRANT CREATE TABLE, CREATE VIEW ON DATABASE TO maker;
         GRANT CREATE TABLE, CREATE VIEW ON DATABASE TO other;
         CREATE TABLE secret (id BIGINT PRIMARY KEY); CREATE VIEW secret_view AS SELECT 1 AS a;
         CREATE MATERIALIZED VIEW secret_m AS SELECT id FROM secret",
    );
    assert_eq!(
        user(
            &db,
            "maker",
            "CREATE TABLE a (id BIGINT PRIMARY KEY, x BIGINT)"
        ),
        "ok"
    );
    db.sql("GRANT SELECT ON a TO other");
    // A name that is taken cannot be hidden, but what has it can.
    for (sql, name) in [
        ("CREATE TABLE @ (x BIGINT)", ""),
        ("CREATE TABLE @ AS SELECT 1 AS a", ""),
        ("ALTER TABLE a RENAME TO @", ""),
    ] {
        let of = |name: &str| user(&db, "maker", &sql.replace('@', name)).replace(name, "@");
        assert!(
            of("secret").contains("already exists"),
            "{sql}{name}: {}",
            of("secret")
        );
        assert_eq!(of("secret_view"), of("secret"), "{sql}");
        assert_eq!(of("secret_m"), of("secret"), "{sql}");
    }
    // Views that read the table.
    db.sql("CREATE VIEW hidden_v AS SELECT id FROM a");
    db.sql("CREATE MATERIALIZED VIEW hidden_m AS SELECT id FROM a");
    db.sql("CREATE VIEW shown AS SELECT x FROM a; GRANT SELECT ON shown TO maker");
    assert_eq!(
        user(&db, "maker", "CREATE VIEW own AS SELECT x FROM a"),
        "ok"
    );
    for sql in ["DROP TABLE a", "ALTER TABLE a RENAME TO b"] {
        let error = user(&db, "maker", sql);
        assert!(
            error.contains("own") && error.contains("shown"),
            "{sql}: {error}"
        );
        assert!(!error.contains("hidden"), "{sql}: {error}");
        assert!(host(&db, sql).contains("hidden"), "{sql}");
    }
    db.sql("DROP VIEW shown");
    assert_eq!(user(&db, "maker", "DROP VIEW own"), "ok");
    let error = user(&db, "maker", "DROP TABLE a");
    assert!(
        error.starts_with("error") && !error.contains("hidden"),
        "{error}"
    );
    // Adding a column does not disturb them.
    assert_eq!(
        user(&db, "maker", "ALTER TABLE a ADD COLUMN y BIGINT"),
        "ok"
    );
    db.sql("DROP MATERIALIZED VIEW hidden_m; DROP VIEW hidden_v");
    // An index of a hidden table.
    for name in ["secret_pkey", "missing"] {
        let error = user(&db, "maker", &format!("DROP INDEX {name}"));
        assert!(
            error.contains(&format!("index '{name}' not found")),
            "{error}"
        );
        assert_eq!(
            user(&db, "maker", &format!("DROP INDEX IF EXISTS {name}")),
            "ok"
        );
    }
    // Nothing of this runs in a transaction, and others are not blocked for long.
    let mut s = session(&db, "maker");
    s.execute("BEGIN").unwrap();
    for sql in ["DROP TABLE a", "CREATE TABLE z (x BIGINT)", "TRUNCATE a"] {
        assert!(s.execute(sql).is_err(), "{sql}");
    }
    let error = user(&db, "maker", "CREATE INDEX i ON a (x)");
    assert!(
        error == "ok" || !error.contains(char::is_numeric),
        "{error}"
    );
    s.execute("ROLLBACK").unwrap();
    assert_eq!(user(&db, "maker", "DROP TABLE a"), "ok");
}
