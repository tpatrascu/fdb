//! Sessions with a user: what they read, which statements they accept, and when their rights end.

mod support;

use std::num::NonZeroU8;
use std::sync::Arc;

use fdb::sql::binder::{BoundStatement, parse_and_bind};
use fdb::{Error, Result, ScalarType, SqlResult, SqlSession, Value};
use support::*;

/// The example of the specification, §2.1.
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

fn session(db: &TestDb, user: Option<&str>) -> SqlSession {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(user).unwrap();
    session
}

/// Rows as text, joined by `|`.
fn lines(result: Result<SqlResult>) -> Vec<String> {
    match result.unwrap() {
        SqlResult::Query { rows, .. } => (rows.iter())
            .map(|row| {
                let row: Vec<_> = row.iter().map(fdb::sql::types::format_value).collect();
                row.join("|")
            })
            .collect(),
        other => panic!("{other:?}"),
    }
}

fn read(db: &TestDb, user: &str, sql: &str) -> Vec<String> {
    lines(session(db, Some(user)).execute(sql))
}

fn error(db: &TestDb, user: &str, sql: &str) -> Error {
    match session(db, Some(user)).execute(sql) {
        Err(error) => error,
        Ok(result) => panic!("{sql}: {result:?}"),
    }
}

fn is_missing(error: &Error, relation: &str) -> bool {
    matches!(error, Error::TableNotFound(name) if name == relation)
}

fn is_denied(error: &Error) -> bool {
    matches!(error, Error::AccessDenied { .. })
}

#[test]
fn users_read_the_columns_and_rows_of_the_example() {
    let mut db = TestDb::new("read_example");
    db.sql(EXAMPLE);
    for _ in 0..2 {
        assert_eq!(read(&db, "tasks_app", "SELECT * FROM tasks").len(), 3);
        for sql in [
            "SELECT * FROM tasks",
            "TABLE tasks",
            "SELECT tasks.* FROM tasks",
            "WITH x AS (SELECT * FROM tasks) SELECT * FROM x",
            "SELECT * FROM (SELECT * FROM tasks) AS s",
        ] {
            if sql == "TABLE tasks" && session(&db, None).execute(sql).is_err() {
                continue;
            }
            assert_eq!(read(&db, "reports", sql), ["1|1|Paint|false"], "{sql}");
        }
        for column in ["price", "archived", "_row_id"] {
            for sql in [
                format!("SELECT {column} FROM tasks"),
                format!("SELECT t.{column} FROM tasks t"),
                format!("SELECT id FROM tasks WHERE {column} IS NULL"),
                format!("SELECT id FROM tasks ORDER BY {column}"),
                format!("SELECT COUNT(*) FROM tasks GROUP BY {column}"),
                format!("SELECT (SELECT {column}) FROM tasks"),
            ] {
                let hidden = error(&db, "reports", &sql).to_string();
                let missing = error(&db, "reports", &sql.replace(column, "nothing"));
                assert_eq!(hidden.replace(column, "nothing"), missing.to_string());
                assert!(hidden.contains("unknown column"), "{sql}: {hidden}");
            }
        }
        assert!(is_missing(
            &error(&db, "reports", "SELECT * FROM members"),
            "members"
        ));
        assert_eq!(
            lines(session(&db, None).execute("SELECT * FROM tasks")).len(),
            3
        );
        db.reopen();
    }
}

/// The planner groups by the key alone, and takes the other columns from any row of the group. The
/// condition of a user still decides which rows there are.
#[test]
fn groups_by_a_key_only_have_the_rows_of_the_user() {
    let db = TestDb::new("read_groups_by_key");
    db.sql(EXAMPLE);
    db.sql("INSERT INTO tasks VALUES (1, 4, 'Hidden', 5, FALSE, TRUE)");
    let sql = "SELECT t.space, t.id, t.title, t.done, COUNT(*) AS n FROM tasks t
               LEFT JOIN tasks o ON o.space = t.space GROUP BY t.space, t.id, t.title, t.done ORDER BY t.id";
    assert_eq!(read(&db, "reports", sql), ["1|1|Paint|false|1"]);
    assert_eq!(read(&db, "tasks_app", sql).len(), 4);
    let mut reports = session(&db, Some("reports"));
    let prepared = reports.prepare(sql).unwrap();
    db.sql("UPDATE tasks SET archived = NOT archived");
    assert_eq!(
        lines(reports.execute_prepared(&prepared, &[])),
        ["1|2|Sweep|true|2", "1|4|Hidden|false|2"]
    );
}

#[test]
fn a_relation_with_another_right_is_denied_and_one_without_is_missing() {
    let db = TestDb::new("read_denied");
    db.sql(EXAMPLE);
    db.sql(
        "CREATE VIEW v AS SELECT id FROM tasks;
         CREATE MATERIALIZED VIEW m AS SELECT space, COUNT(*) AS n FROM tasks GROUP BY space;
         CREATE USER u; GRANT CREATE TABLE, CREATE VIEW ON DATABASE TO u",
    );
    for relation in ["tasks", "v", "m"] {
        for sql in [
            format!("SELECT * FROM {relation}"),
            format!("SELECT 1 WHERE EXISTS (SELECT 1 FROM {relation})"),
            format!("DESCRIBE {relation}"),
            format!("SHOW INDEXES ON {relation}"),
        ] {
            assert!(is_missing(&error(&db, "u", &sql), relation), "{sql}");
        }
        db.sql(&format!("GRANT DELETE ON {relation} TO u"));
        for sql in [
            format!("SELECT * FROM {relation}"),
            format!("DESCRIBE {relation}"),
            format!("SHOW INDEXES ON {relation}"),
        ] {
            match error(&db, "u", &sql) {
                Error::AccessDenied {
                    action,
                    relation: Some(name),
                } => assert_eq!((action.as_str(), name.as_str()), ("SELECT", relation)),
                other => panic!("{sql}: {other:?}"),
            }
        }
        assert!(read(&db, "u", "SHOW TABLES").is_empty());
        assert!(read(&db, "u", "SHOW INDEXES").is_empty());
    }
    assert!(is_missing(
        &error(&db, "u", "SELECT * FROM fdb_rights"),
        "fdb_rights"
    ));
}

#[test]
fn conditions_apply_to_tables_and_both_kinds_of_views() {
    let mut db = TestDb::new("read_views");
    db.sql(EXAMPLE);
    db.sql(
        "CREATE VIEW anas AS SELECT space, id, price FROM tasks t
            WHERE EXISTS (SELECT 1 FROM members m WHERE m.space = t.space AND m.person = 'ana');
         CREATE VIEW nested (s, i, p) AS SELECT * FROM anas;
         CREATE MATERIALIZED VIEW sums AS
            SELECT space, SUM(price) AS total, COUNT(*) AS n FROM tasks GROUP BY space;
         CREATE USER u;
         GRANT SELECT ON anas TO u;
         GRANT SELECT (i) ON nested TO u WHERE p > 20;
         GRANT SELECT (space, n) ON sums TO u WHERE total < 100",
    );
    for _ in 0..2 {
        assert_eq!(
            read(&db, "u", "SELECT * FROM anas ORDER BY id"),
            ["1|1|50", "1|2|10"]
        );
        assert_eq!(read(&db, "u", "SELECT * FROM nested"), ["1"]);
        assert_eq!(read(&db, "u", "SELECT * FROM sums"), ["1|2"]);
        // The views work without a right to what they read.
        assert!(is_missing(&error(&db, "u", "SELECT * FROM tasks"), "tasks"));
        // The two queries of UP-10.
        for value in [777, 778] {
            let sql = format!("SELECT id FROM anas WHERE 1 / (price - {value}) >= -1000");
            assert_eq!(read(&db, "u", &sql).len(), 2);
        }
        // Aliases, and joins of restricted relations.
        let sql = "SELECT a.x, s.n FROM anas AS a (w, x, y) JOIN sums s ON s.space = a.w
             JOIN nested n ON n.i = a.x";
        assert_eq!(read(&db, "u", sql), ["1|2"]);
        let sql = "SELECT id, (SELECT n FROM sums WHERE sums.space = anas.space) FROM anas
            WHERE id IN (SELECT i FROM nested)";
        assert_eq!(read(&db, "u", sql), ["1|2"]);
        db.reopen();
    }
}

#[test]
fn a_view_inside_a_view_keeps_its_hidden_rows_from_the_outer_one() {
    let db = TestDb::new("read_nested");
    db.sql(EXAMPLE);
    db.sql(
        "CREATE VIEW anas AS SELECT space, id, price FROM tasks t
            WHERE EXISTS (SELECT 1 FROM members m WHERE m.space = t.space AND m.person = 'ana');
         CREATE VIEW cheap AS SELECT id FROM anas WHERE 1000 / (price - 777) < 0;
         CREATE USER u; GRANT SELECT ON cheap TO u",
    );
    assert_eq!(
        read(&db, "u", "SELECT * FROM cheap ORDER BY id"),
        ["1", "2"]
    );
    // The host has no boundaries, which is why the test finds one that is missing.
    let host = session(&db, None).execute("SELECT * FROM cheap");
    assert!(host.unwrap_err().to_string().contains("division by zero"));
}

#[test]
fn a_renamed_relation_keeps_its_condition_and_a_new_column_follows_the_right() {
    let db = TestDb::new("read_ddl");
    db.sql(
        "CREATE TABLE t (id BIGINT, n BIGINT); INSERT INTO t VALUES (1, 1), (2, 2);
         CREATE USER a; CREATE USER b;
         GRANT SELECT ON t TO a WHERE t.n = 2; GRANT SELECT (id) ON t TO b;
         ALTER TABLE t RENAME TO q; ALTER TABLE q ADD COLUMN extra BIGINT DEFAULT 9",
    );
    assert_eq!(read(&db, "a", "SELECT * FROM q"), ["2|2|9"]);
    assert_eq!(read(&db, "b", "SELECT * FROM q"), ["1", "2"]);
    assert!(is_missing(&error(&db, "a", "SELECT * FROM t"), "t"));
    // A new relation with the old name starts without rights.
    db.sql("DROP TABLE q; CREATE TABLE q (id BIGINT)");
    assert!(is_missing(&error(&db, "a", "SELECT * FROM q"), "q"));
}

#[test]
fn metadata_shows_only_what_the_user_reads() {
    let db = TestDb::new("read_metadata");
    db.sql(EXAMPLE);
    db.sql(
        "CREATE INDEX by_price ON tasks (price); CREATE INDEX by_title ON tasks (title);
         CREATE VIEW v AS SELECT id, price FROM tasks; GRANT SELECT (id) ON v TO reports;
         CREATE MATERIALIZED VIEW m AS SELECT done, COUNT(*) AS n FROM tasks GROUP BY done;
         GRANT SELECT (n) ON m TO reports",
    );
    let mut host = session(&db, None);
    host.execute("CREATE TEMP TABLE scratch (x BIGINT)")
        .unwrap();
    host.set_user(Some("reports")).unwrap();
    assert_eq!(
        lines(host.execute("SHOW TABLES")),
        ["tasks|TABLE", "v|VIEW", "m|MATERIALIZED VIEW"]
    );
    for sql in ["SHOW INDEXES", "SHOW INDEXES ON tasks"] {
        let shown = lines(host.execute(sql));
        let names: Vec<_> = (shown.iter())
            .map(|l| l.split('|').next().unwrap())
            .collect();
        assert_eq!(names, ["tasks_pkey", "by_title"], "{sql}");
    }
    let columns = |sql: &str| {
        let shown = lines(session(&db, Some("reports")).execute(sql));
        let names = shown
            .iter()
            .map(|l| l.split('|').next().unwrap().to_owned());
        names.collect::<Vec<_>>()
    };
    assert_eq!(columns("DESCRIBE tasks"), ["space", "id", "title", "done"]);
    assert_eq!(columns("DESCRIBE v"), ["id"]);
    assert_eq!(columns("DESCRIBE m"), ["n"]);
    // The same as a stream.
    let mut rows = 0;
    for batch in host.execute_stream("SHOW TABLES").unwrap() {
        rows += batch.unwrap().batch.num_rows();
    }
    assert_eq!(rows, 3);
}

#[test]
fn temporary_tables_of_the_host_do_not_exist_for_users() {
    let db = TestDb::new("read_temp");
    db.sql(EXAMPLE);
    let mut s = session(&db, Some("reports"));
    let prepared = s.prepare("SELECT title FROM tasks").unwrap();
    let describe = s.prepare("DESCRIBE tasks").unwrap();
    s.set_user(None).unwrap();
    s.execute_batch("CREATE TEMP TABLE tasks (x BIGINT); CREATE TEMP TABLE mine (x BIGINT)")
        .unwrap();
    s.execute("INSERT INTO mine VALUES (5)").unwrap();
    s.set_user(Some("reports")).unwrap();
    // Neither shadowed now nor invalidated.
    assert_eq!(lines(s.execute("SELECT title FROM tasks")), ["Paint"]);
    assert_eq!(lines(s.execute_prepared(&prepared, &[])), ["Paint"]);
    assert_eq!(lines(s.execute_prepared(&describe, &[])).len(), 4);
    let indexes = lines(s.execute("SHOW INDEXES ON tasks"));
    assert!(
        indexes.len() == 1 && indexes[0].starts_with("tasks_pkey"),
        "{indexes:?}"
    );
    assert!(is_missing(
        &s.execute("SELECT * FROM mine").unwrap_err(),
        "mine"
    ));
    assert!(is_missing(&s.execute("DESCRIBE mine").unwrap_err(), "mine"));
    // A transaction that the user began still serves the temporary tables of the host.
    s.execute("BEGIN").unwrap();
    s.set_user(None).unwrap();
    let rows: usize = (s.execute_stream("SELECT * FROM mine").unwrap())
        .map(|batch| batch.unwrap().batch.num_rows())
        .sum();
    assert_eq!(rows, 1);
    s.execute("INSERT INTO mine VALUES (6)").unwrap();
    s.set_user(Some("reports")).unwrap();
    s.execute("COMMIT").unwrap();
    s.set_user(None).unwrap();
    assert_eq!(lines(s.execute("SELECT * FROM mine")), ["5", "6"]);
}

#[test]
fn a_user_belongs_to_the_call_and_not_to_the_transaction() {
    let db = TestDb::new("read_calls");
    db.sql(EXAMPLE);
    let mut s = session(&db, None);
    assert_eq!(s.user(), None);
    s.execute("BEGIN").unwrap();
    s.execute(
        "INSERT INTO tasks VALUES (1, 9, 'New', 1, FALSE, FALSE), (3, 9, 'No', 1, FALSE, FALSE)",
    )
    .unwrap();
    s.set_user(Some("reports")).unwrap();
    assert_eq!(s.user(), Some("reports"));
    assert_eq!(
        lines(s.execute("SELECT id FROM tasks ORDER BY id")),
        ["1", "9"]
    );
    assert!(matches!(s.set_user(Some("nobody")), Err(Error::UserNotFound(n)) if n == "nobody"));
    assert_eq!(s.user(), Some("reports"));
    assert!(is_missing(
        &s.execute("SELECT * FROM members").unwrap_err(),
        "members"
    ));
    s.set_user(None).unwrap();
    s.execute("INSERT INTO members VALUES (3, 'eve', 'owner')")
        .unwrap();
    s.set_user(Some("reports")).unwrap();
    // The timestamp would count the commits of everybody.
    assert!(
        matches!(s.execute("COMMIT").unwrap(), SqlResult::CommandOk { tag } if tag == "COMMIT")
    );
    s.set_user(None).unwrap();
    assert_eq!(lines(s.execute("SELECT * FROM tasks")).len(), 5);
    assert_eq!(lines(s.execute("SELECT * FROM members")).len(), 4);
}

#[test]
fn a_dropped_user_ends_the_session_and_a_new_one_does_not_revive_it() {
    let db = TestDb::new("read_dropped_user");
    db.sql(EXAMPLE);
    let mut s = session(&db, Some("reports"));
    let prepared = s.prepare("SELECT * FROM tasks").unwrap();
    db.sql("DROP USER reports");
    for round in 0..2 {
        let gone = |error: Error| {
            assert!(
                matches!(&error, Error::UserNotFound(n) if n == "reports"),
                "round {round}: {error:?}"
            );
        };
        gone(s.execute("SELECT 1").unwrap_err());
        gone(s.execute("BEGIN").unwrap_err());
        gone(s.execute_batch("SELECT 1; SELECT 2").unwrap_err());
        gone(s.prepare("SELECT 1").unwrap_err());
        gone(s.execute_prepared(&prepared, &[]).unwrap_err());
        gone(s.execute_stream("SELECT 1").err().unwrap());
        gone(s.execute_prepared_stream(&prepared, &[]).err().unwrap());
        assert_eq!(s.user(), Some("reports"));
        db.sql(if round == 0 {
            "CREATE USER reports; GRANT SELECT ON members TO reports"
        } else {
            "SELECT 1"
        });
    }
    s.set_user(Some("reports")).unwrap();
    assert_eq!(lines(s.execute("SELECT * FROM members")).len(), 3);
    assert!(is_missing(
        &s.execute("SELECT * FROM tasks").unwrap_err(),
        "tasks"
    ));
}

#[test]
fn a_change_of_rights_ends_prepared_statements_and_streams_of_users() {
    let db = TestDb::new("read_revoke");
    db.sql(EXAMPLE);
    db.sql(
        "INSERT INTO tasks SELECT 1, g, 'x', 1, FALSE, FALSE FROM generate_series(10, 60000) AS g",
    );
    let changed = |error: Error| assert!(matches!(error, Error::RightsChanged(_)), "{error:?}");
    let mut user = session(&db, Some("reports"));
    let mut other = session(&db, Some("tasks_app"));
    let mut host = session(&db, None);
    let sql = "SELECT id FROM tasks WHERE id < 5";
    let (of_user, of_host) = (user.prepare(sql).unwrap(), host.prepare(sql).unwrap());
    // Whoever did not prepare it cannot run it.
    changed(host.execute_prepared(&of_user, &[]).unwrap_err());
    changed(user.execute_prepared(&of_host, &[]).unwrap_err());
    changed(other.execute_prepared(&of_user, &[]).unwrap_err());
    changed(other.execute_prepared_stream(&of_host, &[]).err().unwrap());
    // Another session with the same user can.
    let mut same = session(&db, Some("reports"));
    assert_eq!(lines(same.execute_prepared(&of_user, &[])), ["1"]);

    let mut large = user.execute_stream("SELECT id FROM tasks").unwrap();
    let mut finished = same.execute_stream("SHOW TABLES").unwrap();
    let mut unlimited = host.execute_stream("SELECT id FROM tasks").unwrap();
    assert!(large.next_batch().unwrap().unwrap().batch.num_rows() > 0);
    assert!(unlimited.next_batch().unwrap().is_ok());
    db.sql("REVOKE SELECT ON tasks FROM reports");
    changed(large.next_batch().unwrap().unwrap_err());
    assert!(large.next_batch().is_none());
    changed(finished.next_batch().unwrap().unwrap_err());
    let rest: usize = unlimited.map(|b| b.unwrap().batch.num_rows()).sum();
    assert!(rest > 0);
    drop((large, finished));

    changed(user.execute_prepared(&of_user, &[]).unwrap_err());
    assert!(is_denied(&user.execute(sql).unwrap_err()));
    assert_eq!(lines(host.execute_prepared(&of_host, &[])).len(), 3);
    // In a transaction that is already open as well.
    db.sql("GRANT SELECT (id) ON tasks TO reports WHERE id = 1");
    user.execute("BEGIN").unwrap();
    assert_eq!(lines(user.execute("SELECT * FROM tasks")), ["1"]);
    db.sql("GRANT SELECT (id) ON tasks TO reports WHERE id = 3");
    assert_eq!(lines(user.execute("SELECT * FROM tasks")), ["3"]);
    db.sql("REVOKE ALL ON tasks FROM reports");
    assert!(is_missing(
        &user.execute("SELECT * FROM tasks").unwrap_err(),
        "tasks"
    ));
}

/// What is prepared or open ends if the rights of a user change that it depends on, and only then.
/// Such users are the one it was made for and the creators of all views below it.
#[test]
fn only_changes_that_concern_a_statement_end_it() {
    let db = TestDb::new("read_dependencies");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, kind BIGINT); INSERT INTO t VALUES (1, 1), (2, 2);
         CREATE TABLE log (id BIGINT); CREATE TABLE extra (x BIGINT);
         CREATE USER reader; CREATE USER maker; CREATE USER below; CREATE USER other;
         GRANT CREATE VIEW ON DATABASE TO maker; GRANT CREATE VIEW ON DATABASE TO below;
         GRANT SELECT, INSERT, DELETE ON t TO below; GRANT SELECT, INSERT ON t TO reader",
    );
    let as_user = |user: &str, sql: &str| {
        let mut session = session(&db, Some(user));
        session
            .execute(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    };
    as_user("below", "CREATE VIEW low AS SELECT id, kind FROM t");
    db.sql("GRANT SELECT, INSERT, DELETE ON low TO maker");
    as_user("maker", "CREATE VIEW mid AS SELECT id, kind FROM low");
    db.sql(
        "CREATE VIEW top AS SELECT id, kind FROM mid;
         GRANT SELECT, INSERT, DELETE ON mid TO reader; GRANT SELECT, INSERT, DELETE ON top TO reader;
         CREATE VIEW handled AS SELECT id FROM log;
         CREATE TRIGGER handle INSTEAD OF INSERT ON handled FOR EACH ROW
             BEGIN DELETE FROM log WHERE id = NEW.id; END;
         GRANT SELECT, INSERT ON handled TO reader",
    );
    let all = ["reader", "maker", "below"];
    db.sql(
        "CREATE VIEW brief AS SELECT x FROM extra;
         CREATE MATERIALIZED VIEW brief_view AS SELECT COUNT(*) AS n FROM extra",
    );
    for user in all {
        db.sql(&format!(
            "GRANT SELECT ON brief TO {user}; GRANT SELECT ON brief_view TO {user}"
        ));
    }
    let cases: &[(Option<&str>, &str, &[&str])] = &[
        (None, "SELECT id FROM t", &[]),
        (None, "SELECT id FROM low", &["below"]),
        (None, "SELECT id FROM mid", &["maker", "below"]),
        (None, "SELECT id FROM top", &["maker", "below"]),
        (
            None,
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM mid WHERE mid.id = t.id)",
            &["maker", "below"],
        ),
        (
            None,
            "WITH x AS (SELECT id FROM low) SELECT * FROM x",
            &["below"],
        ),
        (None, "EXPLAIN SELECT id FROM low", &["below"]),
        (None, "INSERT INTO mid VALUES (8, 1)", &["maker", "below"]),
        (None, "DELETE FROM top WHERE id = 8", &["maker", "below"]),
        (None, "INSERT INTO log SELECT id FROM low", &["below"]),
        // The actions of a trigger cannot read a view.
        (None, "INSERT INTO handled VALUES (1)", &[]),
        (Some("reader"), "SELECT id FROM t", &["reader"]),
        (Some("reader"), "SELECT id FROM mid", &all),
        (Some("reader"), "SELECT id FROM top", &all),
        (Some("reader"), "INSERT INTO t VALUES (8, 1)", &["reader"]),
        (Some("reader"), "INSERT INTO top VALUES (8, 1)", &all),
        (Some("reader"), "DELETE FROM mid WHERE id = 8", &all),
        (
            Some("reader"),
            "INSERT INTO handled VALUES (1)",
            &["reader"],
        ),
        (Some("maker"), "SELECT id FROM mid", &["maker", "below"]),
        (Some("below"), "SELECT id FROM low", &["below"]),
    ];
    let targets: &[(Option<&str>, &str, &[&str])] = &[
        (None, "t", &[]),
        (None, "low", &["below"]),
        (None, "top", &["maker", "below"]),
        (Some("reader"), "t", &["reader"]),
        (Some("reader"), "top", &all),
        (Some("maker"), "mid", &["maker", "below"]),
    ];
    let ended = |error: Error, what: &str| {
        assert!(
            matches!(error, Error::RightsChanged(_)),
            "{what}: {error:?}"
        );
    };
    // Each change goes back and forth, and does not matter to any statement in itself.
    for (user, changes) in [
        (
            "reader",
            [
                "GRANT SELECT ON extra TO reader",
                "REVOKE SELECT ON extra FROM reader",
            ],
        ),
        (
            "maker",
            [
                "GRANT SELECT ON extra TO maker WHERE x = 1",
                "REVOKE ALL ON extra FROM maker",
            ],
        ),
        (
            "below",
            [
                "GRANT CREATE TABLE ON DATABASE TO below",
                "REVOKE CREATE TABLE ON DATABASE FROM below",
            ],
        ),
        (
            "other",
            [
                "GRANT SELECT, INSERT ON t TO other",
                "REVOKE ALL ON t FROM other",
            ],
        ),
        // Users that come and go.
        (
            "new",
            [
                "CREATE USER new; GRANT SELECT ON mid TO new",
                "DROP USER new",
            ],
        ),
        // All of them had a right to these, but no statement reads them.
        (
            "nobody",
            ["DROP VIEW brief", "DROP MATERIALIZED VIEW brief_view"],
        ),
        // Nothing changes.
        (
            "nobody",
            [
                "GRANT SELECT, INSERT ON t TO reader",
                "GRANT SELECT ON low TO maker",
            ],
        ),
    ] {
        for change in changes {
            let mut open: Vec<_> = cases
                .iter()
                .map(|(caller, sql, users)| {
                    let session = session(&db, *caller);
                    let statement = session
                        .prepare(sql)
                        .unwrap_or_else(|e| panic!("{sql}: {e}"));
                    (session, statement, sql, users.contains(&user))
                })
                .collect();
            let readers: Vec<_> = (cases.iter())
                .filter(|(_, sql, _)| sql.starts_with("SELECT") || sql.starts_with("WITH"))
                .map(|(caller, sql, users)| (session(&db, *caller), sql, users.contains(&user)))
                .collect();
            let streams: Vec<_> = (readers.iter())
                .map(|(session, sql, ends)| (session.execute_stream(sql).unwrap(), sql, *ends))
                .collect();
            let targets: Vec<_> = (targets.iter())
                .map(|(caller, name, users)| {
                    let session = session(&db, *caller);
                    let target = session.ingest_target(name).unwrap();
                    (session, target, name, users.contains(&user))
                })
                .collect();
            db.sql(change);
            for (stream, sql, ends) in streams {
                let what = format!("stream of {sql} after {change}");
                match stream.collect::<Result<Vec<_>>>() {
                    Ok(batches) => assert!(!ends && !batches.is_empty(), "{what}"),
                    Err(error) => {
                        assert!(ends, "{what}: {error}");
                        ended(error, &what);
                    }
                }
            }
            for (session, statement, sql, ends) in &mut open {
                let what = format!("{sql} for {:?} after {change}", session.user());
                session.execute("BEGIN").unwrap();
                match session.execute_prepared(statement, &[]) {
                    Ok(_) => assert!(!*ends, "{what}"),
                    Err(error) => {
                        assert!(*ends, "{what}: {error}");
                        ended(error, &what);
                    }
                }
                session.execute("ROLLBACK").unwrap();
            }
            for (mut session, target, name, ends) in targets {
                let what = format!("target {name} for {:?} after {change}", session.user());
                let delta = [delta_for(
                    &target,
                    &[(vec![Value::Int64(9), Value::Int64(1)], 1)],
                )];
                match session.check_zset(&delta) {
                    Ok(_) => assert!(!ends, "{what}"),
                    Err(error) => assert!(
                        ends && matches!(error, Error::IngestTargetInvalid(_)),
                        "{what}: {error:?}"
                    ),
                }
            }
        }
    }
}

#[test]
fn every_method_of_a_session_runs_as_its_user() {
    let db = TestDb::new("read_methods");
    db.sql(EXAMPLE);
    let mut s = session(&db, Some("reports"));
    let one = [Value::Int64(1)];
    let count = |stream: Result<fdb::SqlBatchStream<'_>>| -> Result<usize> {
        let mut rows = 0;
        for batch in stream? {
            rows += batch?.batch.num_rows();
        }
        Ok(rows)
    };
    let rows = |result: Result<SqlResult>| result.map(|r| lines(Ok(r)).len());
    let sql = "SELECT * FROM tasks WHERE id >= $1";
    let hidden = "SELECT * FROM members WHERE space >= $1";
    let price = "SELECT * FROM tasks WHERE price >= $1";
    for (sql, error) in [
        (sql, None),
        (hidden, Some("table 'members' not found")),
        (price, Some("unknown column")),
    ] {
        let check = |method: &str, found: Result<usize>| match (found, error) {
            (Ok(rows), None) => assert_eq!(rows, 1, "{method}"),
            (Err(found), Some(error)) => {
                assert!(found.to_string().contains(error), "{method}: {found}");
            }
            (found, _) => panic!("{method}: {found:?}"),
        };
        let literal = sql.replace("$1", "1");
        check("execute", rows(s.execute(&literal)));
        check("execute_params", rows(s.execute_params(sql, &one)));
        let batch = s.execute_batch(&format!("BEGIN; {literal}; COMMIT"));
        check(
            "execute_batch",
            batch.and_then(|mut b| rows(Ok(b.remove(1)))),
        );
        if s.in_transaction() {
            s.execute("ROLLBACK").unwrap();
        }
        check("execute_stream", count(s.execute_stream(&literal)));
        let stream = s.execute_stream_params(sql, &one);
        check("execute_stream_params", count(stream));
        let token = fdb::CancelToken::new;
        let stream = s.execute_stream_params_with_token(sql, &one, token());
        check("execute_stream_params_with_token", count(stream));
        for prepared in [s.prepare(sql), s.prepare_unoptimized(sql)] {
            let prepared = match prepared {
                Ok(prepared) => prepared,
                Err(error) => {
                    check("prepare", Err(error));
                    continue;
                }
            };
            let result = s.execute_prepared(&prepared, &one);
            check("execute_prepared", rows(result));
            let stream = s.execute_prepared_stream(&prepared, &one);
            check("execute_prepared_stream", count(stream));
            let stream = s.execute_prepared_stream_with_token(&prepared, &one, token());
            check("execute_prepared_stream_with_token", count(stream));
        }
    }
    // `permission_zset_tests.rs` has more about these.
    let target = s.ingest_target("tasks").unwrap();
    let columns = target.schema().fields().iter();
    let columns: Vec<_> = columns.map(|c| c.name().as_str()).collect();
    assert_eq!(columns, ["space", "id", "title", "done"]);
    let error = s.ingest_target("members").unwrap_err().to_string();
    assert!(error.contains("table 'members' not found"), "{error}");
    let of_host = [db.delta("tasks", &[])];
    for result in [s.check_zset(&of_host), s.apply_zset(&of_host)] {
        assert!(matches!(result, Err(Error::IngestTargetInvalid(_))));
    }
    // These are for the host and do not depend on the user.
    assert!(Arc::ptr_eq(s.db(), &db));
    s.set_setting("worker_threads", Value::Int64(1)).unwrap();
    assert_eq!(s.setting("worker_threads").unwrap(), Value::Int64(1));
    let _ = (s.settings(), s.last_exec_stats());
    s.set_view_boundaries(true);
    assert_eq!(lines(s.execute("SELECT id FROM tasks")), ["1"]);
}

/// Who may run a statement.
#[derive(Clone, Copy, PartialEq)]
enum For {
    /// A user with every right that the host can grant.
    Users,
    /// The host and the creator of the relation.
    Creator,
    Host,
}

/// One statement of every kind, and who may run it.
const STATEMENTS: [(&str, &str, For); 52] = [
    ("Query", "SELECT 1", For::Users),
    ("CreateTable", "CREATE TABLE n (a BIGINT)", For::Users),
    (
        "CreateTableAs",
        "CREATE TABLE n2 AS SELECT 1 AS a",
        For::Users,
    ),
    ("Truncate", "TRUNCATE t", For::Creator),
    ("RenameTable", "ALTER TABLE t RENAME TO n4", For::Creator),
    (
        "AlterTableAddColumn",
        "ALTER TABLE t ADD COLUMN z BIGINT",
        For::Creator,
    ),
    ("AlterDatabaseSetCdc", "ALTER DATABASE RESET CDC", For::Host),
    ("AlterTableSetCdc", "ALTER TABLE t ENABLE CDC", For::Host),
    (
        "AlterTableSetCdcRetention",
        "ALTER TABLE t RESET CDC RETENTION",
        For::Host,
    ),
    (
        "AlterViewSetTtl",
        "ALTER MATERIALIZED VIEW m SET (ttl_secs = 60)",
        For::Host,
    ),
    (
        "AlterViewSetCdcRetention",
        "ALTER MATERIALIZED VIEW m RESET CDC RETENTION",
        For::Host,
    ),
    ("ShowCdcConfig", "SHOW CDC CONFIG", For::Host),
    ("ShowCdcObjects", "SHOW CDC OBJECTS", For::Host),
    ("ShowIngestStreams", "SHOW INGEST STREAMS", For::Host),
    ("ShowSubscriptions", "SHOW SUBSCRIPTIONS", For::Host),
    ("ChangeRights", "GRANT SELECT ON t TO u", For::Host),
    ("ShowUsers", "SHOW USERS", For::Host),
    ("ShowGrants", "SHOW GRANTS", For::Host),
    ("DropTable", "DROP TABLE t", For::Creator),
    ("CreateIndex", "CREATE INDEX i ON t (a)", For::Creator),
    ("DropIndex", "DROP INDEX t_pkey", For::Creator),
    ("ShowIndexes", "SHOW INDEXES", For::Users),
    (
        "CreateView",
        "CREATE VIEW nv AS SELECT a FROM t",
        For::Users,
    ),
    ("DropView", "DROP VIEW v", For::Creator),
    (
        "CreateMaterializedView",
        "CREATE MATERIALIZED VIEW nm AS SELECT a FROM t",
        For::Users,
    ),
    (
        "DropMaterializedView",
        "DROP MATERIALIZED VIEW m",
        For::Creator,
    ),
    (
        "CreateTrigger",
        "CREATE TRIGGER g INSTEAD OF DELETE ON v FOR EACH ROW BEGIN DELETE FROM t; END",
        For::Host,
    ),
    ("DropTrigger", "DROP TRIGGER g ON v", For::Host),
    ("ShowTriggers", "SHOW TRIGGERS", For::Host),
    (
        "CreateFunction",
        "CREATE FUNCTION f_perm(a BIGINT) RETURNS BIGINT LANGUAGE native IMMUTABLE AS '7f454c46'",
        For::Host,
    ),
    ("DropFunction", "DROP FUNCTION f_perm", For::Host),
    ("ShowFunctions", "SHOW FUNCTIONS", For::Users),
    ("Insert", "INSERT INTO t VALUES (1, 1)", For::Users),
    ("Update", "UPDATE t SET b = 1", For::Users),
    ("Delete", "DELETE FROM t", For::Users),
    ("ViewWrite", "UPDATE v SET b = 1", For::Users),
    (
        "Merge",
        "MERGE INTO t USING t AS s ON t.a = s.a WHEN MATCHED THEN DELETE",
        For::Users,
    ),
    ("BeginTxn", "BEGIN", For::Users),
    ("CommitTxn", "COMMIT", For::Users),
    ("RollbackTxn", "ROLLBACK", For::Users),
    ("ShowTables", "SHOW TABLES", For::Users),
    ("DescribeTable", "DESCRIBE t", For::Users),
    ("Vacuum", "VACUUM", For::Host),
    ("Checkpoint", "CHECKPOINT", For::Host),
    ("SetSetting", "SET worker_threads = 1", For::Host),
    ("ResetSetting", "RESET ALL", For::Host),
    ("ShowSetting", "SHOW ALL", For::Host),
    ("Explain", "EXPLAIN SELECT 1", For::Host),
    // Further forms.
    ("CreateTableAs", "SELECT a INTO n3 FROM t", For::Users),
    ("Explain", "DESCRIBE SELECT 1", For::Host),
    ("CreateTable", "CREATE TEMP TABLE n5 (a BIGINT)", For::Host),
    ("CreateTableAs", "SELECT a INTO TEMP n6 FROM t", For::Host),
];

/// Without a wildcard, so that a new statement needs an entry above.
fn kind(statement: &BoundStatement) -> &'static str {
    use BoundStatement as S;
    match statement {
        S::Query(_) => "Query",
        S::CreateTable { .. } => "CreateTable",
        S::CreateTableAs { .. } => "CreateTableAs",
        S::Truncate { .. } => "Truncate",
        S::RenameTable { .. } => "RenameTable",
        S::AlterTableAddColumn { .. } => "AlterTableAddColumn",
        S::AlterDatabaseSetCdc { .. } => "AlterDatabaseSetCdc",
        S::AlterTableSetCdc { .. } => "AlterTableSetCdc",
        S::AlterTableSetCdcRetention { .. } => "AlterTableSetCdcRetention",
        S::AlterViewSetTtl { .. } => "AlterViewSetTtl",
        S::AlterViewSetCdcRetention { .. } => "AlterViewSetCdcRetention",
        S::ShowCdcConfig => "ShowCdcConfig",
        S::ShowCdcObjects => "ShowCdcObjects",
        S::ShowIngestStreams => "ShowIngestStreams",
        S::ShowSubscriptions => "ShowSubscriptions",
        S::ChangeRights(_) => "ChangeRights",
        S::ShowUsers => "ShowUsers",
        S::ShowGrants { .. } => "ShowGrants",
        S::CreateFunction { .. } => "CreateFunction",
        S::DropFunction { .. } => "DropFunction",
        S::ShowFunctions => "ShowFunctions",
        S::DropTable { .. } => "DropTable",
        S::CreateIndex { .. } => "CreateIndex",
        S::DropIndex { .. } => "DropIndex",
        S::ShowIndexes { .. } => "ShowIndexes",
        S::CreateView { .. } => "CreateView",
        S::DropView { .. } => "DropView",
        S::CreateMaterializedView { .. } => "CreateMaterializedView",
        S::DropMaterializedView { .. } => "DropMaterializedView",
        S::CreateTrigger { .. } => "CreateTrigger",
        S::DropTrigger { .. } => "DropTrigger",
        S::ShowTriggers { .. } => "ShowTriggers",
        S::Insert(_) => "Insert",
        S::Update(_) => "Update",
        S::Delete(_) => "Delete",
        S::ViewWrite(_) => "ViewWrite",
        S::Merge(_) => "Merge",
        S::BeginTxn => "BeginTxn",
        S::CommitTxn => "CommitTxn",
        S::RollbackTxn => "RollbackTxn",
        S::ShowTables => "ShowTables",
        S::DescribeTable { .. } => "DescribeTable",
        S::Vacuum { .. } => "Vacuum",
        S::Checkpoint => "Checkpoint",
        S::SetSetting { .. } => "SetSetting",
        S::ResetSetting { .. } => "ResetSetting",
        S::ShowSetting { .. } => "ShowSetting",
        S::Explain { .. } => "Explain",
    }
}

#[test]
fn every_kind_of_statement_is_allowed_or_refused() {
    let db = TestDb::new("read_statements");
    db.sql(
        "CREATE TABLE t (a BIGINT PRIMARY KEY, b BIGINT); CREATE VIEW v AS SELECT a, b FROM t;
         CREATE MATERIALIZED VIEW m AS SELECT b, COUNT(*) AS n FROM t GROUP BY b;
         CREATE USER u; CREATE USER blind;
         GRANT SELECT, INSERT, UPDATE, DELETE ON t TO u;
         GRANT SELECT, INSERT, UPDATE, DELETE ON v TO u;
         GRANT SELECT ON m TO u; GRANT CREATE TABLE, CREATE VIEW ON DATABASE TO u",
    );
    let mut kinds = std::collections::BTreeSet::new();
    for (name, sql, who) in STATEMENTS {
        let allowed = who == For::Users;
        let bound = parse_and_bind(&db, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(kind(&bound), name, "{sql}");
        kinds.insert(name);
        let mut s = session(&db, Some("u"));
        if matches!(name, "CommitTxn" | "RollbackTxn") {
            s.execute("BEGIN").unwrap();
        }
        let result = s.execute(sql);
        match &result {
            Ok(_) => assert!(allowed, "{sql} was accepted"),
            Err(e) => assert!(!allowed && is_denied(e), "{sql}: {e:?}"),
        }
        // Who created the relation is only looked at when it is dropped.
        if name.starts_with("Drop") && who == For::Creator {
            assert!(s.prepare(sql).is_ok(), "{sql}");
            continue;
        }
        assert_eq!(s.prepare(sql).is_ok(), allowed, "{sql}");
        if !allowed {
            assert!(is_denied(&s.execute_stream(sql).err().unwrap()), "{sql}");
            // The refusal does not depend on whether the relations exist.
            let mut hidden = error(&db, "blind", sql).to_string();
            for name in ["'t'", "'t_pkey'"] {
                hidden = hidden.replace(name, "'nothing'");
            }
            let renamed = (sql.split(' '))
                .map(|word| match word {
                    "t" | "v" | "m" | "t;" | "t_pkey" => "nothing",
                    word => word,
                })
                .collect::<Vec<_>>()
                .join(" ");
            let missing = error(&db, "blind", &renamed).to_string();
            if !matches!(name, "CreateTrigger" | "Merge") {
                assert_eq!(hidden, missing, "{sql}");
            }
        }
    }
    // Four entries are further forms of a statement.
    assert_eq!(kinds.len(), STATEMENTS.len() - 4);
    // Nothing else had an effect.
    assert_eq!(db.list_tables(), ["n", "n2", "n3", "t"]);
    assert_eq!(db.list_views(), ["m", "nm"]);
}

#[test]
fn a_refused_statement_does_not_show_which_relations_exist() {
    let db = TestDb::new("read_refused");
    db.sql(EXAMPLE);
    db.sql("CREATE USER u; CREATE VIEW shown AS SELECT id FROM tasks");
    for sql in [
        "DESCRIBE DROP TABLE @",
        "DESCRIBE UPDATE @ SET id = 1",
        "DESC DELETE FROM @",
        "EXPLAIN SELECT * FROM @",
        "EXPLAIN ANALYZE SELECT * FROM @",
        "EXPLAIN LOGICAL SELECT * FROM @",
        "EXPLAIN DBSP SELECT * FROM @",
        "EXPLAIN @",
        "ALTER DATABASE SET CDC CAPTURE TABLES (@)",
        "ALTER TABLE @ ADD COLUMN x BIGINT",
        "SELECT * INTO @ FROM generate_series(1, 2)",
        "CREATE TABLE x AS SELECT * FROM @",
        "CREATE VIEW x AS SELECT * FROM @",
        "CREATE TEMP TABLE @ (x BIGINT)",
        "INSERT INTO @ SELECT 1",
        "WITH x AS (SELECT 1) INSERT INTO @ SELECT * FROM x",
        "WITH x AS (DELETE FROM @ RETURNING id) SELECT * FROM x",
        "VACUUM @",
        "SHOW GRANTS ON @",
        "SHOW TRIGGERS ON @",
        "SELECT * FROM @",
        "SELECT @.id FROM (SELECT 1 AS id) AS s",
        "SHOW INDEXES ON @",
        "DESCRIBE @",
        "; ; DROP TABLE @",
        "DROP TABLE @",
        "DROP VIEW @",
        "TRUNCATE @",
        "ALTER TABLE @ RENAME TO x",
        "ALTER TABLE @ DROP COLUMN id",
        "ALTER TABLE @ ENABLE CDC",
        "CREATE INDEX x ON @ (id)",
        "UPDATE @ SET id = 1",
        "DELETE FROM @",
        "INSERT INTO @ VALUES (1)",
        "INSERT INTO @ (nothing) VALUES (1) RETURNING *",
        "UPDATE s SET id = 1 FROM @",
        "MERGE INTO @ USING (SELECT 1 AS id) AS s ON TRUE WHEN MATCHED THEN DELETE",
    ] {
        let of = |name: &str| {
            let text = error(&db, "u", &sql.replace('@', name)).to_string();
            // Some errors repeat the statement.
            text.replace(name, "@")
        };
        let missing = of("nothing");
        for name in ["tasks", "shown", "members"] {
            assert_eq!(of(name), missing, "{sql} with {name}");
        }
    }
}

#[test]
fn an_error_inside_a_view_does_not_quote_hidden_values() {
    let db = TestDb::new("read_errors");
    db.sql(
        "CREATE TABLE t (id BIGINT, code VARCHAR);
         INSERT INTO t VALUES (1, '10'), (2, 'secret');
         CREATE VIEW v AS SELECT id FROM t WHERE CAST(code AS BIGINT) > 0;
         CREATE USER u; GRANT SELECT ON v TO u; GRANT SELECT (id) ON t TO u WHERE id = 1",
    );
    let mut s = session(&db, Some("u"));
    assert!(s.last_original_error().is_none());
    let withheld = |s: &SqlSession, error: Error| {
        assert!(matches!(error, Error::Withheld), "{error:?}");
        let original = s.last_original_error().unwrap().to_string();
        assert!(original.contains("secret"), "{original}");
    };
    let error = s.execute("SELECT id FROM v").unwrap_err();
    withheld(&s, error);
    let error = match s.execute_stream("SELECT COUNT(*) FROM v") {
        Ok(mut stream) => stream.next_batch().unwrap().unwrap_err(),
        Err(error) => error,
    };
    withheld(&s, error);
    // Errors on rows of the user itself stay readable.
    let error = s
        .execute("SELECT 1 / (id - 1) FROM t")
        .unwrap_err()
        .to_string();
    assert!(error.contains("division by zero"), "{error}");
    assert_eq!(s.last_original_error().unwrap().to_string(), error);
    let mut stream = s.execute_stream("SELECT 1 / (id - 1) FROM t");
    let error = match &mut stream {
        Ok(stream) => stream.next_batch().unwrap().unwrap_err(),
        Err(error) => std::mem::replace(error, Error::Cancelled),
    };
    assert!(error.to_string().contains("division by zero"), "{error}");
    // Without a user, nothing is recorded.
    drop(stream);
    let before = s.last_original_error().unwrap().to_string();
    s.set_user(None).unwrap();
    assert!(s.execute("SELECT * FROM nothing").is_err());
    assert_eq!(s.last_original_error().unwrap().to_string(), before);
}

#[test]
fn invalidated_statements_do_not_name_the_relations_below_a_view() {
    let db = TestDb::new("read_invalidated");
    db.sql(
        "CREATE TABLE below (id BIGINT); INSERT INTO below VALUES (1);
         CREATE VIEW v AS SELECT id FROM below; CREATE USER u; GRANT SELECT ON v TO u",
    );
    let mut s = session(&db, Some("u"));
    let prepared = s.prepare("SELECT * FROM v").unwrap();
    db.sql("ALTER TABLE below ADD COLUMN x BIGINT");
    let error = s.execute_prepared(&prepared, &[]).unwrap_err();
    assert!(matches!(error, Error::StatementInvalidated(_)), "{error:?}");
    assert!(!error.to_string().contains("below"), "{error}");
    let original = s.last_original_error().unwrap();
    assert!(original.to_string().contains("below"), "{original}");
    assert_eq!(lines(s.execute("SELECT * FROM v")), ["1"]);
}

/// A host can write the buffers of a batch out as they are, for example as Arrow IPC.
#[test]
fn batches_of_a_user_have_no_bytes_of_hidden_rows() {
    let db = TestDb::new("read_buffers");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, name VARCHAR, other VARCHAR,
            names VARCHAR[]);
         CREATE MATERIALIZED VIEW m AS SELECT id, space, name, names FROM t;
         CREATE USER app",
    );
    let table = db.table_id("t").unwrap();
    let mut txn = db.begin_txn();
    for id in 0..2000 {
        // Few hidden rows and commits of several sizes, because sparse buffers are copied anyway.
        let hidden = id % 4 == 0;
        if [4, 12, 40, 400].contains(&id) {
            std::mem::replace(&mut txn, db.begin_txn())
                .commit()
                .unwrap();
        }
        let name = match hidden {
            true => "the text of a hidden row".to_string(),
            false => format!("the text of row number {id}"),
        };
        let names = Value::List {
            elem: ScalarType::VarChar,
            depth: NonZeroU8::MIN,
            values: vec![Value::VarChar(name.clone())],
        };
        let row = vec![
            Value::Int64(id),
            Value::Int64(i64::from(hidden)),
            Value::VarChar(name),
            Value::VarChar("the text of a hidden column".into()),
            names,
        ];
        txn.insert(table, row).unwrap();
    }
    txn.commit().unwrap();
    db.sql(
        "GRANT SELECT (id, space, name, names) ON t TO app WHERE space = 0;
         GRANT SELECT (id, space, name, names) ON m TO app WHERE space = 0",
    );
    let columns_of = |session: &SqlSession, sql: &str| {
        let mut stream = session.execute_stream(sql).unwrap();
        let mut found = [false; 2];
        let mut rows = 0;
        while let Some(batch) = stream.next_batch() {
            let batch = batch.unwrap();
            rows += batch.num_rows();
            found[0] |= buffers_contain(&batch, b"the text of a hidden row");
            found[1] |= buffers_contain(&batch, b"the text of a hidden column");
        }
        assert!(rows > 0, "{sql}");
        found
    };
    let app = session(&db, Some("app"));
    for relation in ["t", "m"] {
        for sql in [
            "SELECT name, names FROM r",
            "SELECT * FROM r WHERE id > 7",
            "SELECT name FROM r LIMIT 3",
            "SELECT name FROM r WHERE id = 7",
            "SELECT name FROM r UNION ALL SELECT name FROM r",
            "SELECT a.name, b.names FROM r a LEFT JOIN r b ON a.id = b.id + 1",
            "SELECT CASE WHEN id < 9 THEN name END FROM r",
        ] {
            let sql = sql.replace(" r", &format!(" {relation}"));
            assert_eq!(columns_of(&app, &sql), [false; 2], "{sql}");
        }
    }
    // Otherwise the test would show nothing: the host gets the shared buffers.
    let host = session(&db, None);
    let sql = "SELECT name FROM m WHERE space = 0";
    assert_eq!(columns_of(&host, sql), [true, false]);
}

#[test]
fn a_user_cannot_change_the_random_seed_of_the_session() {
    let db = TestDb::new("read_seed");
    db.sql("CREATE USER u");
    let mut s = session(&db, None);
    let before = s.setting("random_seed").unwrap();
    s.set_user(Some("u")).unwrap();
    s.execute("SELECT setseed(0.25)").unwrap();
    assert_eq!(s.setting("random_seed").unwrap(), before);
    s.set_user(None).unwrap();
    s.execute("SELECT setseed(0.25)").unwrap();
    assert_eq!(s.setting("random_seed").unwrap(), Value::Float64(0.25));
}

#[test]
fn a_right_with_a_condition_can_use_an_index_join() {
    let db = TestDb::new("read_index_join");
    db.sql(
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR, hidden BOOLEAN NOT NULL);
         CREATE TABLE orders (id BIGINT PRIMARY KEY, uid BIGINT, amount BIGINT, space BIGINT);
         CREATE INDEX by_uid ON orders (uid);
         INSERT INTO users SELECT g, 'n', FALSE FROM generate_series(1, 2000) AS g;
         INSERT INTO orders SELECT g, g % 2000, g, g % 4 FROM generate_series(1, 20000) AS g;
         CREATE USER u; GRANT SELECT (id, name) ON users TO u WHERE NOT hidden;
         GRANT SELECT (id, uid, amount) ON orders TO u WHERE space = 1",
    );
    let sql = "SELECT u.name, o.amount FROM users u LEFT JOIN orders o ON o.uid = u.id
        WHERE u.id = 5";
    let mut s = session(&db, Some("u"));
    let plan = s.prepare(sql).unwrap().plan().explain();
    assert!(plan.contains("IndexNestedLoopJoin"), "{plan}");
    assert_eq!(lines(s.execute(sql)).len(), 10);
}

#[test]
fn the_command_line_runs_sql_as_a_user() {
    let dir = std::env::temp_dir().join(format!("fdb_read_cli_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let run = |user: &[&str], sql: &str| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_fdb-sql"))
            .arg(&dir)
            .args(user)
            .args(["-c", sql])
            .output()
            .unwrap();
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        let code = output.status.code();
        (code, text(&output.stdout), text(&output.stderr))
    };
    assert_eq!(run(&[], EXAMPLE).0, Some(0));
    let reports = ["--user", "reports"];
    let (code, out, _) = run(&reports, "SELECT * FROM tasks");
    assert!(
        code == Some(0) && out.contains("Paint") && !out.contains("Gift"),
        "{out}"
    );
    let (code, _, err) = run(&reports, "SELECT * FROM members");
    assert!(code == Some(1) && err.contains("not found"), "{err}");
    let (code, _, err) = run(&["--user", "nobody"], "SELECT 1");
    assert!(
        code == Some(1) && err.contains("user 'nobody' not found"),
        "{err}"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// FI-32: `last_original_error` is cleared on every user-scoped `SqlSession` entry and stream /
/// view-reader pull, while remaining untouched when the session has no user.
#[test]
fn last_original_error_is_cleared_on_every_user_call_and_stream_pull() {
    let db = TestDb::new("read_clear_last_error");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, code VARCHAR);
         INSERT INTO t VALUES (1, '10'), (2, 'secret');
         CREATE VIEW v AS SELECT id FROM t WHERE CAST(code AS BIGINT) > 0;
         CREATE USER u;
         GRANT CREATE VIEW ON DATABASE TO u;
         GRANT SELECT ON v TO u;
         GRANT SELECT, INSERT ON t TO u WHERE id = 1",
    );
    let mut s = session(&db, Some("u"));
    assert!(s.last_original_error().is_none());

    // 1. Failing call records original error; succeeding execute clears it.
    let err = s.execute("SELECT id FROM v").unwrap_err();
    assert!(matches!(err, Error::Withheld));
    assert!(
        s.last_original_error()
            .unwrap()
            .to_string()
            .contains("secret")
    );
    s.execute("SELECT id FROM t").unwrap();
    assert!(s.last_original_error().is_none());

    // 2. Failing call followed by prepare / execute_prepared / execute_batch clears it.
    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    let stmt = s.prepare("SELECT id FROM t").unwrap();
    assert!(s.last_original_error().is_none());

    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    s.execute_prepared(&stmt, &[]).unwrap();
    assert!(s.last_original_error().is_none());

    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    s.execute_batch("SELECT id FROM t").unwrap();
    assert!(s.last_original_error().is_none());

    // 3. Failing call followed by SqlBatchStream::next_batch clears it.
    let mut stream = s.execute_stream("SELECT id FROM t").unwrap();
    // Trigger an error on another call? We borrow `s` while streaming, so trigger error BEFORE
    // opening stream, verify open clears it, and trigger an error then check stream pulls!
    assert!(stream.next_batch().unwrap().is_ok());
    assert!(stream.next_batch().is_none());
    drop(stream);

    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    assert!(s.last_original_error().is_some());
    let mut stream = s.execute_stream("SELECT id FROM t").unwrap();
    assert!(s.last_original_error().is_none());
    assert!(stream.next_batch().unwrap().is_ok());
    assert!(s.last_original_error().is_none());
    drop(stream);

    // 4. Failing call followed by non-withheld error (SqlParse) replaces the older private error.
    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    assert!(
        s.last_original_error()
            .unwrap()
            .to_string()
            .contains("secret")
    );
    let parse_err = s.execute("SELECT FROM").unwrap_err();
    assert!(matches!(parse_err, Error::SqlParse(_)));
    let orig = s.last_original_error().unwrap();
    assert!(matches!(*orig, Error::SqlParse(_)), "{orig:?}");
    assert!(!orig.to_string().contains("secret"));

    // 5. Failing call followed by ingest_target / check_zset / open_view_cdc_reader clears it.
    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    let _target = s.ingest_target("t").unwrap();
    assert!(s.last_original_error().is_none());

    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    s.check_zset(&[]).unwrap();
    assert!(s.last_original_error().is_none());

    s.execute("CREATE MATERIALIZED VIEW mv IN MEMORY AS SELECT id FROM t")
        .unwrap();
    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    let (mut reader, mut vrows) = s.open_view_cdc_reader_with_snapshot("mv").unwrap();
    assert!(s.last_original_error().is_none());

    // Pull on ViewReader / ViewRows clears a subsequent error on the shared session slot.
    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    assert!(s.last_original_error().is_some());
    assert!(reader.next_batch().unwrap().is_none());
    assert!(s.last_original_error().is_none());

    assert!(matches!(
        s.execute("SELECT id FROM v"),
        Err(Error::Withheld)
    ));
    assert!(s.last_original_error().is_some());
    assert!(vrows.next_batch().unwrap().is_some());
    assert!(s.last_original_error().is_none());
}

#[test]
fn get_by_key_and_get_many_by_key_enforce_rights_and_match_select() {
    let db = TestDb::new("get_by_key_rights");
    db.sql(EXAMPLE);
    db.sql(
        "CREATE TABLE no_pk (a BIGINT, b VARCHAR);
         INSERT INTO no_pk VALUES (1, 'x');
         CREATE TABLE i32_pk (k INT PRIMARY KEY, v VARCHAR NOT NULL);
         INSERT INTO i32_pk VALUES (7, 'seven');
         CREATE VIEW tasks_v AS SELECT space, id, title FROM tasks;
         CREATE USER no_pk_col;
         GRANT SELECT (space, title, done) ON tasks TO no_pk_col;
         CREATE USER del_only;
         GRANT DELETE ON tasks TO del_only;
         GRANT SELECT ON tasks_v TO reports;
         GRANT SELECT ON no_pk TO reports;
         GRANT SELECT ON i32_pk TO reports;",
    );

    // 1. Host lookups: composite PK, missing key, NULL, numeric coercion, errors.
    let mut host = session(&db, None);
    assert_eq!(
        host.get_by_key("tasks", &[int(1), int(1)]).unwrap(),
        Some(vec![
            int(1),
            int(1),
            text("Paint"),
            int(50),
            Value::Bool(false),
            Value::Bool(false),
        ])
    );
    assert_eq!(host.get_by_key("tasks", &[int(1), int(999)]).unwrap(), None);
    assert_eq!(
        host.get_by_key("tasks", &[int(1), Value::Null]).unwrap(),
        None
    );
    // Cross-width numeric coercion: Int64 -> INT32 in range matches, out of range returns None.
    assert_eq!(
        host.get_by_key("i32_pk", &[int(7)]).unwrap(),
        Some(vec![Value::Int32(7), text("seven")])
    );
    assert_eq!(host.get_by_key("i32_pk", &[int(i64::MAX)]).unwrap(), None);
    assert!(matches!(
        host.get_by_key("tasks", &[int(1)]),
        Err(Error::SqlPlan(_))
    ));
    assert!(matches!(
        host.get_by_key("tasks", &[text("bad"), int(1)]),
        Err(Error::SqlExec(_))
    ));
    assert!(matches!(
        host.get_by_key("no_pk", &[int(1)]),
        Err(Error::SqlPlan(_))
    ));
    assert!(matches!(
        host.get_by_key("missing", &[int(1)]),
        Err(Error::TableNotFound(_))
    ));

    // 2. User `reports`: readable columns only, row filter hides archived & other space.
    let reports = session(&db, Some("reports"));
    let k_visible = [int(1), int(1)];
    let k_archived = [int(1), int(2)];
    let k_other_space = [int(2), int(3)];
    let k_missing = [int(1), int(999)];
    let k_null = [int(1), Value::Null];

    let batch = reports
        .get_many_by_key(
            "tasks",
            &[
                &k_visible,
                &k_archived,
                &k_other_space,
                &k_missing,
                &k_null,
                &k_visible,
            ],
        )
        .unwrap();
    let expected_visible = vec![int(1), int(1), text("Paint"), Value::Bool(false)];
    assert_eq!(
        batch,
        vec![
            Some(expected_visible.clone()),
            None,
            None,
            None,
            None,
            Some(expected_visible.clone()),
        ]
    );

    // Compare directly against parameterized SELECT on every probe key.
    let mut reports_sql = session(&db, Some("reports"));
    let prepared = reports_sql
        .prepare("SELECT * FROM tasks WHERE space = $1 AND id = $2")
        .unwrap();
    for key in [
        &k_visible[..],
        &k_archived[..],
        &k_other_space[..],
        &k_missing[..],
        &k_null[..],
    ] {
        let SqlResult::Query { rows, .. } = reports_sql.execute_prepared(&prepared, key).unwrap()
        else {
            panic!("expected query result");
        };
        assert_eq!(
            reports.get_by_key("tasks", key).unwrap(),
            rows.into_iter().next()
        );
    }

    // Hidden table fails identically to missing table; DELETE-only table returns AccessDenied;
    // view returns SqlPlan.
    assert!(is_missing(
        &reports
            .get_by_key("members", &[int(1), text("ana")])
            .unwrap_err(),
        "members"
    ));
    assert!(is_missing(
        &reports.get_by_key("nothing", &[int(1)]).unwrap_err(),
        "nothing"
    ));
    let del_only = session(&db, Some("del_only"));
    assert!(is_denied(
        &del_only.get_by_key("tasks", &[int(1), int(1)]).unwrap_err()
    ));
    assert!(matches!(
        reports.get_by_key("tasks_v", &[int(1), int(1)]),
        Err(Error::SqlPlan(_))
    ));

    // 3. Hidden primary key column MUST return AccessDenied even before checking key arity!
    let no_pk_col = session(&db, Some("no_pk_col"));
    assert!(is_denied(
        &no_pk_col
            .get_by_key("tasks", &[int(1), int(1)])
            .unwrap_err()
    ));
    assert!(is_denied(
        &no_pk_col.get_by_key("tasks", &[int(1)]).unwrap_err()
    ));
    assert!(is_denied(
        &no_pk_col.get_many_by_key("tasks", &[]).unwrap_err()
    ));

    // 4. Explicit transaction visibility and MVCC updates.
    host.execute("BEGIN").unwrap();
    host.execute("UPDATE tasks SET title = 'Repaint', done = TRUE WHERE space = 1 AND id = 1")
        .unwrap();
    host.execute("INSERT INTO tasks VALUES (1, 10, 'Fresh', 5, FALSE, FALSE)")
        .unwrap();
    // Uncommitted writes visible inside the same session (even when switched to `reports`!).
    host.set_user(Some("reports")).unwrap();
    assert_eq!(
        host.get_by_key("tasks", &[int(1), int(1)]).unwrap(),
        Some(vec![int(1), int(1), text("Repaint"), Value::Bool(true)])
    );
    assert_eq!(
        host.get_by_key("tasks", &[int(1), int(10)]).unwrap(),
        Some(vec![int(1), int(10), text("Fresh"), Value::Bool(false)])
    );
    // Invisible to another session before commit.
    assert_eq!(
        reports.get_by_key("tasks", &[int(1), int(10)]).unwrap(),
        None
    );
    host.set_user(None).unwrap();
    host.execute("ROLLBACK").unwrap();
    assert_eq!(
        reports.get_by_key("tasks", &[int(1), int(1)]).unwrap(),
        Some(expected_visible.clone())
    );

    // 5. StatementKind::Query, CancelToken, and clearing `last_original_error`.
    let mut restricted = session(&db, Some("reports"));
    restricted.set_allowed(&[fdb::StatementKind::Write]);
    assert!(matches!(
        restricted.get_by_key("tasks", &[int(1), int(1)]),
        Err(Error::StatementNotAllowed(fdb::StatementKind::Query))
    ));
    restricted.set_allowed(&[fdb::StatementKind::Query]);
    let cancel = fdb::CancelToken::new();
    cancel.cancel();
    restricted.set_cancel_token(Some(cancel));
    assert!(matches!(
        restricted.get_by_key("tasks", &[int(1), int(1)]),
        Err(Error::Cancelled)
    ));
    restricted.set_cancel_token(None);
    // Trigger an error so `last_original_error` is populated, then verify `get_by_key` clears it.
    let _ = restricted.execute("SELECT * FROM members");
    assert!(restricted.last_original_error().is_some());
    assert_eq!(
        restricted.get_by_key("tasks", &[int(1), int(1)]).unwrap(),
        Some(expected_visible)
    );
    assert!(restricted.last_original_error().is_none());

    // 6. Twin / zero-leakage check: two databases differing ONLY in hidden rows and hidden
    //    columns must yield identical results for `reports`.
    let twin = TestDb::new("get_by_key_twin");
    twin.sql(EXAMPLE);
    twin.sql(
        "UPDATE tasks SET price = 999999 WHERE space = 1 AND id = 1;
         DELETE FROM tasks WHERE space = 2;
         INSERT INTO tasks VALUES (1, 20, 'HiddenArchived', 1, FALSE, TRUE),
                                  (2, 3, 'DifferentSecret', 42, TRUE, FALSE);",
    );
    let twin_reports = session(&twin, Some("reports"));
    for key in [
        &[int(1), int(1)][..],
        &[int(1), int(2)][..],
        &[int(1), int(20)][..],
        &[int(2), int(3)][..],
        &[int(9), int(9)][..],
    ] {
        assert_eq!(
            reports.get_by_key("tasks", key).unwrap(),
            twin_reports.get_by_key("tasks", key).unwrap(),
            "twin mismatch on key {key:?}"
        );
    }
}

/// The recursion fails in a late round, and a row that it has found before ends it.
#[test]
fn a_hidden_row_does_not_end_a_recursion() {
    let db = TestDb::new("hidden_end");
    db.sql(
        "CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL, owner VARCHAR NOT NULL);
         INSERT INTO edges SELECT i, i + 1, CASE WHEN i = 2 THEN 'y' ELSE 'x' END
             FROM generate_series(1, 20) AS g(i);
         CREATE VIEW distances AS
             WITH RECURSIVE r(node, owner, d) USING KEY (node) AS (
                 SELECT CAST(1 AS BIGINT), 'x', 0 UNION
                 SELECT e.dst, MAX(e.owner), MIN(r.d) + 1 FROM r JOIN edges e ON e.src = r.node
                 WHERE NOT EXISTS (SELECT 1 FROM recurring.r k WHERE k.node = e.dst)
                     AND 10 / (6 - r.d) > 0
                 GROUP BY e.dst)
             SELECT * FROM r;
         CREATE USER u;
         GRANT SELECT ON distances TO u WHERE owner = 'x'",
    );
    let get = |node: i64| {
        let sql = format!("SELECT node, d FROM distances WHERE node = {node}");
        match session(&db, Some("u")).execute(&sql) {
            Ok(rows) => Ok(lines(Ok(rows))),
            Err(error) => Err(error.to_string()),
        }
    };
    assert_eq!(get(2), Ok(vec!["2|1".to_string()]));
    let (hidden, missing) = (get(3), get(99));
    assert_eq!(hidden, missing);
    assert!(missing.is_err(), "{missing:?}");
}
