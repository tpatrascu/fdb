//! Users and their rights: the statements that change them, what they refuse, and what is left
//! after a reopen, a rename or a drop.

mod support;

use fdb::{CdcReadEvent, CdcSubscription, Error, Result, SqlResult, SqlSession, Value};
use support::*;

const SCHEMA: &str = "CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR, price DOUBLE,
        at TIMESTAMP, ok BOOLEAN, n INTEGER, tags VARCHAR[]);
    CREATE VIEW v AS SELECT id, name FROM t;
    CREATE MATERIALIZED VIEW m AS SELECT name, COUNT(*) AS n FROM t GROUP BY name;
    CREATE USER u;
    CREATE USER w;";

fn run(db: &TestDb, sql: &str) -> Result<SqlResult> {
    SqlSession::new(std::sync::Arc::clone(db)).execute(sql)
}

fn refused(db: &TestDb, sql: &str) -> String {
    match run(db, sql) {
        Err(err @ (Error::SqlParse(_) | Error::SqlPlan(_))) => err.to_string(),
        other => panic!("{sql}: {other:?}"),
    }
}

/// The rows as text, with `-` for `NULL`.
fn show(db: &TestDb, sql: &str) -> Vec<String> {
    let SqlResult::Query { rows, .. } = run(db, sql).unwrap() else {
        panic!("{sql} returned no rows")
    };
    let text = |value: &Value| match value {
        Value::VarChar(text) => text.clone(),
        Value::Null => "-".into(),
        other => panic!("{other:?}"),
    };
    let line = |row: &Vec<Value>| row.iter().map(text).collect::<Vec<_>>().join("|");
    rows.iter().map(line).collect()
}

fn grants(db: &TestDb) -> Vec<String> {
    show(db, "SHOW GRANTS")
}

#[test]
fn show_grants_lists_rights_by_user_and_relation() {
    let mut db = TestDb::new("rights_show");
    db.sql(SCHEMA);
    db.sql("CREATE USER \"Big One\"; create user Folded");
    db.sql(
        "GRANT SELECT ON t TO u;
         GRANT SELECT (name, id), INSERT (id), UPDATE, DELETE ON v TO w;
         grant select, update on m to \"Big One\" where m.n > 3 -- end
         ;
         GRANT CREATE VIEW, CREATE TABLE ON DATABASE TO u;",
    );
    let users = ["Big One", "folded", "u", "w"];
    let all = [
        "Big One|SELECT|m|-|m.n > 3|-",
        "Big One|UPDATE|m|-|m.n > 3|-",
        "u|CREATE TABLE|-|-|-|-",
        "u|CREATE VIEW|-|-|-|-",
        "u|SELECT|t|-|-|-",
        "w|SELECT|v|id, name|-|-",
        "w|INSERT|v|id|-|-",
        "w|UPDATE|v|-|-|-",
        "w|DELETE|v|-|-|-",
    ];
    for _ in 0..2 {
        assert_eq!(show(&db, "SHOW USERS"), users);
        assert_eq!(grants(&db), all);
        assert_eq!(show(&db, "SHOW GRANTS ON m"), all[..2]);
        assert_eq!(show(&db, "SHOW GRANTS FOR u;"), all[2..5]);
        assert!(show(&db, "SHOW GRANTS FOR folded").is_empty());
        db.reopen();
    }
    // Rows also arrive as a stream, and a transaction may be open.
    let mut session = SqlSession::new(std::sync::Arc::clone(&db));
    session.execute("BEGIN").unwrap();
    let mut rows = 0;
    for batch in session.execute_stream("SHOW GRANTS").unwrap() {
        rows += batch.unwrap().batch.num_rows();
    }
    assert_eq!(rows, all.len());
    session.execute("SHOW USERS").unwrap();
    session.execute("ROLLBACK").unwrap();
    for (sql, what) in [
        ("ON zz", "zz"),
        ("FOR zz", "zz"),
        ("ON fdb_rights", "fdb_rights"),
    ] {
        match run(&db, &format!("SHOW GRANTS {sql}")) {
            Err(Error::TableNotFound(name) | Error::UserNotFound(name)) => assert_eq!(name, what),
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn a_later_grant_replaces_a_right_and_revoke_removes_it() {
    let mut db = TestDb::new("rights_replace");
    db.sql(SCHEMA);
    db.sql("GRANT SELECT (id, name), DELETE ON t TO u WHERE id > 1");
    db.sql("GRANT SELECT (price) ON t TO u");
    db.sql("GRANT SELECT ON t TO w WHERE ok");
    let deletes = "u|DELETE|t|-|id > 1|-";
    let others = "w|SELECT|t|-|ok|-";
    assert_eq!(grants(&db), ["u|SELECT|t|price|-|-", deletes, others]);
    db.sql("GRANT SELECT ON t TO u WHERE name LIKE 'a%'");
    assert_eq!(
        grants(&db),
        ["u|SELECT|t|-|name LIKE 'a%'|-", deletes, others]
    );
    db.sql("REVOKE SELECT, UPDATE ON t FROM u");
    assert_eq!(grants(&db), [deletes, others]);
    // Nothing is left to revoke.
    db.sql("REVOKE SELECT ON t FROM u; REVOKE ALL ON v FROM w");
    db.sql("REVOKE CREATE TABLE, CREATE VIEW ON DATABASE FROM u");
    db.reopen();
    assert_eq!(grants(&db), [deletes, others]);
    db.sql("GRANT CREATE TABLE, CREATE VIEW ON DATABASE TO u");
    db.sql("REVOKE CREATE VIEW ON DATABASE FROM u; REVOKE ALL ON t FROM u");
    assert_eq!(grants(&db), ["u|CREATE TABLE|-|-|-|-", others]);
    db.sql("DROP USER u; CREATE USER u");
    assert_eq!(grants(&db), [others]);
    db.reopen();
    assert_eq!(grants(&db), [others]);
}

#[test]
fn malformed_statements_are_refused() {
    let db = TestDb::new("rights_malformed");
    db.sql(SCHEMA);
    db.sql("GRANT SELECT ON t TO u");
    let before = grants(&db);
    for sql in [
        "CREATE USER",
        "CREATE USER a b",
        "CREATE USER a.b",
        "CREATE USER 'a'",
        "CREATE USER \"\"",
        "CREATE USER u",
        "CREATE USER x; CREATE USER y",
        "DROP USER",
        "DROP USER IF EXISTS u",
        "GRANT ON t TO u",
        "GRANT SELECT t TO u",
        "GRANT SELECT ON t",
        "GRANT SELECT ON t TO",
        "GRANT SELECT ON t FROM u",
        "GRANT SELECT ON t TO u, w",
        "GRANT SELECT ON t TO u WHERE",
        "GRANT SELECT ON t TO u WHEN ok",
        "GRANT SELECT, ON t TO u",
        "GRANT SELECT () ON t TO u",
        "GRANT SELECT (id ON t TO u",
        "GRANT SELECT (id,) ON t TO u",
        "GRANT SELECT (id, id) ON t TO u",
        "GRANT SELECT (zz) ON t TO u",
        "GRANT SELECT (_row_id) ON t TO u",
        "GRANT SELECT (price) ON v TO u",
        "GRANT DELETE (id) ON t TO u",
        "GRANT SELECT, SELECT ON t TO u",
        "GRANT ALL ON t TO u",
        "GRANT TRUNCATE ON t TO u",
        "GRANT CREATE ON DATABASE TO u",
        "GRANT CREATE INDEX ON DATABASE TO u",
        "GRANT CREATE TABLE (id) ON DATABASE TO u",
        "GRANT CREATE TABLE ON DATABASE TO u WHERE true",
        "GRANT CREATE TABLE ON t TO u",
        "GRANT SELECT ON DATABASE TO u",
        "GRANT SELECT, CREATE VIEW ON DATABASE TO u",
        "REVOKE SELECT ON t TO u",
        "REVOKE SELECT (id) ON t FROM u",
        "REVOKE SELECT ON t FROM u WHERE id = 1",
        "REVOKE ALL ON DATABASE FROM u",
        "REVOKE CREATE VIEW ON t FROM u",
        "SHOW USERS u",
        "SHOW GRANTS u",
        "SHOW GRANTS ON",
        "SHOW GRANTS ON t FOR u",
    ] {
        refused(&db, sql);
    }
    for sql in [
        "DROP USER zz",
        "GRANT SELECT ON t TO zz",
        "REVOKE ALL ON t FROM zz",
    ] {
        let err = run(&db, sql).unwrap_err();
        assert!(matches!(&err, Error::UserNotFound(n) if n == "zz"), "{err}");
    }
    for sql in [
        "GRANT SELECT ON zz TO u",
        "REVOKE ALL ON zz FROM u",
        "GRANT SELECT ON fdb_rights TO u",
        "GRANT SELECT ON \"database\" TO u",
    ] {
        let err = run(&db, sql).unwrap_err();
        assert!(matches!(err, Error::TableNotFound(_)), "{sql}: {err}");
    }
    assert_eq!(grants(&db), before);
    assert_eq!(show(&db, "SHOW USERS"), ["u", "w"]);
}

#[test]
fn changes_need_to_be_outside_a_transaction() {
    let db = TestDb::new("rights_transaction");
    db.sql(SCHEMA);
    let mut session = SqlSession::new(std::sync::Arc::clone(&db));
    session.execute("BEGIN").unwrap();
    for sql in [
        "CREATE USER x",
        "DROP USER u",
        "GRANT SELECT ON t TO u",
        "REVOKE ALL ON t FROM u",
    ] {
        let err = session.execute(sql).unwrap_err();
        assert!(matches!(err, Error::SqlExec(_)), "{sql}: {err}");
    }
    session.execute("COMMIT").unwrap();
    // Explaining a change does not make it.
    session.execute("EXPLAIN DROP USER u").unwrap();
    assert_eq!(show(&db, "SHOW USERS"), ["u", "w"]);
}

#[test]
fn a_condition_that_could_fail_is_refused() {
    let db = TestDb::new("rights_conditions");
    db.sql(SCHEMA);
    let good = [
        "true",
        "ok",
        "NOT ok OR id = 1 AND name <> 'x'",
        "t.id >= -5 OR n = -1 OR price < -1.5",
        "id = n",
        "id < price",
        "id > 1.5",
        "id BETWEEN 1 AND 10",
        "NOT price BETWEEN 1 AND 2.5",
        "id IN (1, -2, NULL)",
        "name NOT IN ('a', 'b')",
        "name LIKE 'a%'",
        "name NOT ILIKE name",
        "name IS NULL OR at IS NOT NULL",
        "name IS DISTINCT FROM 'x'",
        "at > TIMESTAMP '2026-01-01 00:00:00'",
        "tags IS NOT NULL",
        "id > 1 -- a comment",
        "name = 'it''s; not the end'",
        "name = '\u{e4}\u{1f980}' /* \u{e4} */ AND ok",
    ];
    for sql in good {
        run(&db, &format!("GRANT SELECT ON t TO u WHERE {sql}"))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(
        grants(&db),
        [format!("u|SELECT|t|-|{}|-", good.last().unwrap())]
    );

    // Arithmetic, casts, implicit ones too, functions and everything that depends on more than
    // the row.
    let can_fail = [
        "id = 1 + 1",
        "id + 1 = 2",
        "id - 1 = 2",
        "id * 2 = 2",
        "id / 0 = 1",
        "1 / 0 = 1",
        "id % 2 = 0",
        "-id < 0",
        "- -1 < id",
        "id & 1 = 1",
        "at - at > INTERVAL '1 day'",
        "at + INTERVAL '1 day' > at",
        "id::VARCHAR = '1'",
        "CAST(name AS BIGINT) = 1",
        "id = '1'",
        "id = 'x'",
        "id > name",
        "ok = 'true'",
        "at > 'yesterday'",
        "id BETWEEN name AND 3",
        "id IN ('1')",
        "id IN (1, n)",
        "id LIKE '1%'",
        "name || 'x' = 'yx'",
        "LENGTH(name) = 1",
        "UPPER(name) = 'X'",
        "ABS(id) = 1",
        "COALESCE(ok, true)",
        "NULLIF(ok, true)",
        "CASE WHEN ok THEN ok ELSE id / 0 = 1 END",
        "tags[1] = 'x'",
        "name = ANY(tags)",
        // The part that can fail is hidden behind one that decides.
        "false AND id / 0 = 1",
        "ok OR id / 0 = 1",
        "NOT (ok AND id + 1 = 2)",
        "(id / 0) IS NULL",
        "(id + 1 = 2) = ok",
    ];
    for sql in can_fail {
        let err = refused(&db, &format!("GRANT SELECT ON t TO u WHERE {sql}"));
        assert!(!err.contains("unknown"), "{sql}: {err}");
    }
    for sql in [
        "id",
        "1",
        "NULL",
        "name",
        "ok = $1",
        "$1",
        // Parameters have no value here, although this cannot fail.
        "$1 IS NULL",
        "random() > 0.5",
        "_row_id = 1",
        "zz = 1",
        "w.id = 1",
        "v.id = 1",
        "id = (SELECT 1)",
        "id IN (SELECT 1)",
        "EXISTS (SELECT 1 FROM t)",
        "SUM(id) > 1",
        "COUNT(*) > 1",
        "ROW_NUMBER() OVER () = 1",
        "ok ok",
        "ok, ok",
        "(ok",
        "ok)",
        "ok GROUP BY id",
        "ok; DROP TABLE t",
    ] {
        refused(&db, &format!("GRANT SELECT ON t TO u WHERE {sql}"));
    }
    // A refused statement leaves the right as it was.
    assert_eq!(grants(&db).len(), 1);
    // The columns of views, and only those.
    db.sql("GRANT SELECT ON v TO u WHERE v.name = 'x'; GRANT SELECT ON m TO u WHERE m.n = 1");
    refused(&db, "GRANT SELECT ON v TO u WHERE ok");
    refused(&db, "GRANT SELECT ON m TO u WHERE id = 1");
}

#[test]
fn change_rights_applies_all_statements_or_none() {
    let mut db = TestDb::new("rights_batch");
    db.sql(SCHEMA);
    db.sql("GRANT SELECT ON t TO u");
    let before = (show(&db, "SHOW USERS"), grants(&db));
    let good = [
        "CREATE USER app;",
        "GRANT SELECT, INSERT ON t TO app WHERE id > 3",
        "REVOKE INSERT ON t FROM app",
        "DROP USER u",
        "CREATE USER u",
        "CREATE USER gone",
        "GRANT SELECT ON t TO gone",
        "DROP USER gone",
    ];
    for bad in [
        "GRANT SELECT ON t TO gone",
        "GRANT SELECT ON zz TO app",
        "GRANT SELECT ON t TO app WHERE 1 / id = 1",
        "CREATE USER app",
        "SHOW USERS",
        "SELECT 1",
        "",
        "DROP TABLE t",
        "CREATE USER a; CREATE USER b",
    ] {
        let mut statements = good.to_vec();
        statements.push(bad);
        assert!(db.change_rights(&statements).is_err(), "{bad}");
        assert_eq!((show(&db, "SHOW USERS"), grants(&db)), before, "{bad}");
    }
    db.change_rights(&[]).unwrap();
    db.change_rights(&good).unwrap();
    for _ in 0..2 {
        assert_eq!(show(&db, "SHOW USERS"), ["app", "u", "w"]);
        assert_eq!(grants(&db), ["app|SELECT|t|-|id > 3|-"]);
        db.reopen();
    }
}

#[test]
fn many_rights_with_long_conditions_survive_a_reopen() {
    let mut db = TestDb::new("rights_many");
    db.sql(SCHEMA);
    let names = |i: usize| -> String {
        let names: Vec<_> = (0..200).map(|n| format!("'name {i} {n}'")).collect();
        format!("name IN ({})", names.join(", "))
    };
    let mut statements = Vec::new();
    for i in 0..500 {
        statements.push(format!("CREATE USER user_{i:03}"));
        statements.push(format!(
            "GRANT SELECT (id, name), DELETE ON t TO user_{i:03} WHERE {}",
            names(i)
        ));
    }
    let statements: Vec<_> = statements.iter().map(String::as_str).collect();
    db.change_rights(&statements).unwrap();
    // One of them alone changes and the others stay.
    db.sql("GRANT DELETE ON t TO user_007 WHERE id = 7; DROP USER user_008");
    for _ in 0..2 {
        let grants = grants(&db);
        assert_eq!(grants.len(), 998);
        for (at, grant) in grants.iter().enumerate() {
            let user = at / 2 + usize::from(at >= 16);
            let (action, columns) = [("SELECT", "id, name"), ("DELETE", "-")][at % 2];
            let condition = if at == 15 {
                "id = 7".into()
            } else {
                names(user)
            };
            let expected = format!("user_{user:03}|{action}|t|{columns}|{condition}|-");
            assert_eq!(*grant, expected);
        }
        db.reopen();
    }
}

#[test]
fn a_right_follows_a_renamed_relation_and_ends_with_a_dropped_one() {
    let mut db = TestDb::new("rights_rename");
    db.sql("CREATE TABLE a (id BIGINT, x BIGINT); CREATE USER u");
    db.sql("GRANT SELECT (x) ON a TO u WHERE a.id > 1; GRANT DELETE ON a TO u");
    db.sql("ALTER TABLE a RENAME TO b; CREATE TABLE a (other VARCHAR)");
    let renamed = ["u|SELECT|b|x|a.id > 1|-", "u|DELETE|b|-|-|-"];
    for _ in 0..2 {
        assert_eq!(grants(&db), renamed);
        db.reopen();
    }
    // A new condition uses the new name, and positions do not move.
    refused(&db, "GRANT SELECT ON b TO u WHERE a.id > 1");
    db.sql("ALTER TABLE b ADD COLUMN y BIGINT; GRANT UPDATE (y, id) ON b TO u WHERE b.y > 1");
    let all = [renamed[0], "u|UPDATE|b|id, y|b.y > 1|-", renamed[1]];
    for _ in 0..2 {
        assert_eq!(grants(&db), all);
        db.reopen();
    }
    db.sql("DROP TABLE b; ALTER TABLE a RENAME TO b");
    for _ in 0..2 {
        assert!(grants(&db).is_empty());
        db.reopen();
    }

    // Views too, durable or not.
    db.sql(SCHEMA.split_once("CREATE USER").unwrap().0);
    db.sql("CREATE MATERIALIZED VIEW mem IN MEMORY AS SELECT id FROM t");
    let views = [
        ("v", "VIEW v", "VIEW v AS SELECT id FROM t"),
        (
            "m",
            "MATERIALIZED VIEW m",
            "MATERIALIZED VIEW m AS SELECT id FROM t",
        ),
        (
            "mem",
            "MATERIALIZED VIEW mem",
            "MATERIALIZED VIEW mem IN MEMORY AS SELECT id FROM t",
        ),
    ];
    for (name, drop, create) in views {
        db.sql(&format!("GRANT SELECT ON {name} TO u"));
        assert_eq!(grants(&db), [format!("u|SELECT|{name}|-|-|-")]);
        db.sql(&format!("DROP {drop}; CREATE {create}"));
        assert!(grants(&db).is_empty(), "{name}");
    }
}

/// An in-memory view does not survive a reopen, and its ID is used again.
#[test]
fn a_right_to_an_in_memory_view_ends_with_the_database() {
    let mut db = TestDb::new("rights_memory");
    db.sql(SCHEMA);
    let create = "CREATE MATERIALIZED VIEW mem IN MEMORY AS SELECT id FROM t";
    db.sql(create);
    db.sql("GRANT SELECT ON mem TO u WHERE id = 1; GRANT SELECT ON m TO u WHERE n = 1");
    assert_eq!(grants(&db).len(), 2);
    db.reopen();
    db.sql(create);
    assert_eq!(grants(&db), ["u|SELECT|m|-|n = 1|-"]);
}

#[test]
fn the_id_of_a_dropped_user_is_not_used_again() {
    let mut db = TestDb::new("rights_ids");
    db.sql("CREATE TABLE t (a BIGINT); CREATE USER one; CREATE USER two; DROP USER two");
    db.reopen();
    db.sql("CREATE USER three; GRANT SELECT ON t TO three");
    db.checkpoint().unwrap();
    // The row of the right has the ID of its user.
    let inspected = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .args([db.dir().to_str().unwrap(), "summary"])
        .output()
        .unwrap();
    let text = String::from_utf8(inspected.stdout).unwrap();
    for line in ["user 'one' (id=1)", "user 'three' (id=3)", "next user ID 4"] {
        assert!(text.contains(line), "{line}: {text}");
    }
    let right = format!("user 3 may SELECT on table {}", db.table_id("t").unwrap().0);
    assert!(text.contains(&right), "{text}");
}

#[test]
fn a_slot_for_all_tables_does_not_see_users_and_rights() {
    let db = TestDb::new("rights_cdc");
    db.sql("CREATE TABLE t (id BIGINT)");
    db.create_cdc_slot("all", 0, CdcSubscription::AllTables)
        .unwrap();
    // The first statement creates the system table.
    db.sql("CREATE USER u; GRANT SELECT ON t TO u WHERE id > 1; CREATE USER x; DROP USER x");
    db.sql("INSERT INTO t VALUES (7); REVOKE ALL ON t FROM u");
    let mut reader = db.open_cdc_slot("all").unwrap();
    let mut batches = Vec::new();
    while let Some(event) = reader.next_event().unwrap() {
        match event {
            CdcReadEvent::Batch(batch) => batches.push(batch),
            CdcReadEvent::Progress { .. } => {}
        }
    }
    assert_eq!(batches.len(), 1, "{batches:?}");
    assert_eq!(batches[0].entries.len(), 1, "{batches:?}");
}

/// FI-34b: `Database::apply_rights` and `Database::set_user_grants` manage users/rights without
/// SQL string assembly, preserve live views when grants are unchanged, revoke them on change,
/// and reject adversarial condition payloads safely on a normal thread stack.
#[test]
fn structured_rights_api_and_set_user_grants() {
    use fdb::{Action, Error, RightsStatement, SqlResult, SqlSession, TableGrantSpec, Value};
    use std::sync::Arc;

    let mut db = TestDb::new("fi34b_structured_rights");
    db.sql(
        "CREATE TABLE items (id BIGINT PRIMARY KEY, space BIGINT, secret VARCHAR, body VARCHAR);
         INSERT INTO items VALUES (1, 7, 's1', 'b1'), (2, 8, 's2', 'b2'), (3, 7, 's3', 'b3');",
    );

    // `apply_rights` rejects malformed structured statements atomically.
    for bad in [
        RightsStatement::CreateUser(String::new()),
        RightsStatement::Grant {
            actions: vec![],
            relation: Some("items".into()),
            user: "app".into(),
            condition: None,
        },
        RightsStatement::Grant {
            actions: vec![(Action::Select, None)],
            relation: None,
            user: "app".into(),
            condition: None,
        },
        RightsStatement::Grant {
            actions: vec![(Action::CreateView, None)],
            relation: Some("items".into()),
            user: "app".into(),
            condition: None,
        },
        RightsStatement::Grant {
            actions: vec![(Action::Delete, Some(vec!["id".into()]))],
            relation: Some("items".into()),
            user: "app".into(),
            condition: None,
        },
        RightsStatement::Grant {
            actions: vec![(Action::Select, Some(vec![]))],
            relation: Some("items".into()),
            user: "app".into(),
            condition: None,
        },
        RightsStatement::Grant {
            actions: vec![(Action::CreateView, None)],
            relation: None,
            user: "app".into(),
            condition: Some("true".into()),
        },
        RightsStatement::Revoke {
            actions: vec![],
            relation: Some("items".into()),
            user: "app".into(),
        },
    ] {
        let err = db
            .apply_rights(&[RightsStatement::CreateUser("app".into()), bad.clone()])
            .unwrap_err();
        assert!(matches!(err, Error::SqlPlan(_)), "{bad:?} -> {err:?}");
        assert!(show(&db, "SHOW USERS").is_empty(), "{bad:?}");
    }

    // `set_user_grants` creates the user if absent and sets database + relation grants atomically,
    // supporting multiple `TableGrantSpec`s for distinct actions on the same table.
    let initial_grants = vec![
        TableGrantSpec {
            relation: "items".into(),
            actions: vec![(Action::Select, Some(vec!["id".into(), "body".into()]))],
            condition: Some("space = 7".into()),
        },
        TableGrantSpec {
            relation: "items".into(),
            actions: vec![(Action::Update, Some(vec!["body".into()]))],
            condition: Some("space = 7 AND id > 1".into()),
        },
    ];
    db.set_user_grants("app", &[Action::CreateView], &initial_grants)
        .unwrap();

    // User sees only allowed columns/rows and can create an in-memory view.
    {
        let mut session = SqlSession::new(Arc::clone(&db));
        session.set_user(Some("app")).unwrap();
        let res = session
            .execute("SELECT id, body FROM items ORDER BY id")
            .unwrap();
        assert_eq!(
            res,
            SqlResult::Query {
                columns: vec![
                    fdb::ColumnMeta::new("id", fdb::DataType::Int64, false),
                    fdb::ColumnMeta::new("body", fdb::DataType::VarChar, true),
                ],
                rows: vec![
                    vec![Value::Int64(1), Value::VarChar("b1".into())],
                    vec![Value::Int64(3), Value::VarChar("b3".into())],
                ],
            }
        );
        assert!(matches!(
            session.execute("SELECT secret FROM items").unwrap_err(),
            Error::SqlPlan(_)
        ));
        session
            .execute("CREATE MATERIALIZED VIEW app_v IN MEMORY AS SELECT id, body FROM items")
            .unwrap();
    }

    // Re-applying identical grants preserves the user's RightsStamp and live view.
    let (mut reader, _rows) = {
        let mut s = SqlSession::new(Arc::clone(&db));
        s.set_user(Some("app")).unwrap();
        s.open_view_cdc_reader_with_snapshot("app_v").unwrap()
    };
    db.set_user_grants("app", &[Action::CreateView], &initial_grants)
        .unwrap();
    assert!(
        db.get_view("app_v").is_some(),
        "unchanged grants must keep live view"
    );
    assert!(reader.next_batch().unwrap().is_none());

    // Duplicate (relation, action) across specs is rejected without modifying existing rights.
    let dup = vec![
        TableGrantSpec {
            relation: "items".into(),
            actions: vec![(Action::Select, None)],
            condition: None,
        },
        TableGrantSpec {
            relation: "items".into(),
            actions: vec![(Action::Select, None)],
            condition: Some("space = 8".into()),
        },
    ];
    assert!(db.set_user_grants("app", &[], &dup).is_err());
    assert!(db.get_view("app_v").is_some());

    // Adversarial SQL injection payloads and deeply nested parentheses fail cleanly on a 2 MiB
    // thread stack without touching the database or existing grants.
    let db_for_thread = Arc::clone(&db);
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let deep = format!("{}space = 7{}", "(".repeat(500), ")".repeat(500));
            for payload in [
                "true; DROP TABLE items",
                "true) TO other",
                "true UNION SELECT 1",
                "1 / space = 1",
                deep.as_str(),
            ] {
                let bad_spec = vec![TableGrantSpec {
                    relation: "items".into(),
                    actions: vec![(Action::Select, None)],
                    condition: Some(payload.to_string()),
                }];
                assert!(
                    db_for_thread
                        .set_user_grants("app", &[], &bad_spec)
                        .is_err(),
                    "payload should have been rejected: {payload}"
                );
            }
        })
        .unwrap()
        .join()
        .unwrap();
    assert!(db.table_exists("items"));
    assert!(db.get_view("app_v").is_some());

    // Changing the read condition atomically replaces grants and revokes the affected live view.
    let updated_grants = vec![TableGrantSpec {
        relation: "items".into(),
        actions: vec![(Action::Select, Some(vec!["id".into(), "body".into()]))],
        condition: Some("space = 8".into()),
    }];
    db.set_user_grants("app", &[], &updated_grants).unwrap();
    assert!(db.get_view("app_v").is_none());
    assert!(matches!(
        reader.next_batch().err(),
        Some(Error::RightsChanged(_))
    ));
    drop(_rows);
    drop(reader);

    // Verify durability across reopen and `apply_rights` cleanup.
    db.reopen();
    assert_eq!(show(&db, "SHOW USERS"), ["app"]);
    assert_eq!(grants(&db), ["app|SELECT|items|id, body|space = 8|-"]);

    db.apply_rights(&[
        RightsStatement::Revoke {
            actions: vec![Action::Select],
            relation: Some("items".into()),
            user: "app".into(),
        },
        RightsStatement::DropUser("app".into()),
    ])
    .unwrap();
    assert!(show(&db, "SHOW USERS").is_empty());
}
