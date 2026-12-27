//! Z-sets of a user: `SqlSession::ingest_target`, `apply_zset` and `check_zset`.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use fdb::{
    ConflictKind, DatabaseSource, Error, IngestCounts, IngestDelta, OwnedTransaction,
    ReplicationScope, Result, SqlSession, SubscriptionOptions, Value,
};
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

type Row = Vec<Value>;

fn session(db: &TestDb, user: Option<&str>) -> SqlSession {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(user).unwrap();
    session
}

fn delta_of(session: &SqlSession, relation: &str, rows: &[(Row, i64)]) -> IngestDelta {
    delta_for(&session.ingest_target(relation).unwrap(), rows)
}

/// Apply after checking that `check_zset` says the same and changes nothing.
fn apply(session: &mut SqlSession, delta: &[IngestDelta]) -> Result<IngestCounts> {
    let checked = session.check_zset(delta);
    let again = session.check_zset(delta);
    let applied = session.apply_zset(delta);
    assert_eq!(format!("{checked:?}"), format!("{applied:?}"));
    assert_eq!(format!("{again:?}"), format!("{applied:?}"));
    applied
}

fn push(db: &TestDb, user: &str, relation: &str, rows: &[(Row, i64)]) -> Result<IngestCounts> {
    let mut session = session(db, Some(user));
    let delta = delta_of(&session, relation, rows);
    apply(&mut session, &[delta])
}

#[track_caller]
fn assert_denied<T: std::fmt::Debug>(result: Result<T>, action: &str, relation: &str) {
    match result {
        Err(Error::AccessDenied {
            action: a,
            relation: Some(r),
        }) => assert_eq!((a.as_str(), r.as_str()), (action, relation)),
        other => panic!("expected no {action} right to {relation}, got {other:?}"),
    }
}

fn task(space: i64, id: i64, title: &str, done: bool) -> Row {
    vec![int(space), int(id), text(title), Value::Bool(done)]
}

fn counts(inserted: u64, updated: u64, deleted: u64) -> IngestCounts {
    IngestCounts {
        inserted,
        updated,
        deleted,
    }
}

#[test]
fn deltas_of_the_example_are_applied_or_denied() {
    let mut db = TestDb::new("zset_example");
    db.sql(EXAMPLE);
    let target = session(&db, Some("reports"))
        .ingest_target("tasks")
        .unwrap();
    let names: Vec<_> = target.schema().fields().iter().map(|f| f.name()).collect();
    assert_eq!(names, ["space", "id", "title", "done"]);

    let paint = |done| task(1, 1, "Paint", done);
    let done = push(
        &db,
        "reports",
        "tasks",
        &[(paint(false), -1), (paint(true), 1)],
    );
    assert_eq!(done.unwrap(), counts(0, 1, 0));
    let stored = query(&db, "SELECT price, done FROM tasks WHERE id = 1");
    assert_eq!(stored, [[int(50), Value::Bool(true)]]);

    let title = [(paint(true), -1), (task(1, 1, "Other", true), 1)];
    assert_denied(push(&db, "reports", "tasks", &title), "UPDATE", "tasks");
    let gone = [(paint(true), -1)];
    assert_denied(push(&db, "reports", "tasks", &gone), "DELETE", "tasks");
    let new = [(task(1, 9, "New", false), 1)];
    assert_denied(push(&db, "reports", "tasks", &new), "INSERT", "tasks");
    // Without the right, it does not matter whether the row exists.
    let unknown = [(task(1, 77, "None", false), -1)];
    assert_denied(push(&db, "reports", "tasks", &unknown), "DELETE", "tasks");
    // A new key is a new row.
    let moved = [(paint(true), -1), (task(1, 9, "Paint", true), 1)];
    assert_denied(push(&db, "reports", "tasks", &moved), "DELETE", "tasks");
    // Rows of another space and archived ones do not exist, whatever the user claims to know.
    for hidden in [task(2, 3, "Gift", false), task(1, 2, "Sweep", true)] {
        let mut changed = hidden.clone();
        changed[3] = Value::Bool(true);
        if changed == hidden {
            changed[3] = Value::Bool(false);
        }
        let found = conflicts(push(&db, "reports", "tasks", &[(hidden, -1), (changed, 1)]));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].kind, ConflictKind::RowMissing);
        assert_eq!(found[0].current, None);
    }

    let all = |id: i64, price: i64| {
        let mut row = vec![int(2), int(id), text("Gift"), int(price)];
        row.extend([Value::Bool(false), Value::Bool(false)]);
        row
    };
    let delta = [(all(3, 777), -1), (all(3, 5), 1), (all(4, 6), 1)];
    let applied = push(&db, "tasks_app", "tasks", &delta).unwrap();
    assert_eq!(applied, counts(1, 1, 0));

    let session = session(&db, Some("reports"));
    let missing = session.ingest_target("nothing").unwrap_err().to_string();
    let hidden = session.ingest_target("members").unwrap_err().to_string();
    assert_eq!(hidden.replace("members", "nothing"), missing);
    drop(session);
    db.reopen();
    let stored = query(&db, "SELECT id, price, done FROM tasks ORDER BY id");
    let row = |id, price, done| vec![int(id), int(price), Value::Bool(done)];
    let expected = [
        row(1, 50, true),
        row(2, 10, true),
        row(3, 5, false),
        row(4, 6, false),
    ];
    assert_eq!(stored, expected);
}

#[test]
fn a_target_needs_select_and_readable_columns_that_identify_a_row() {
    let db = TestDb::new("zset_targets");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, code BIGINT NOT NULL, n BIGINT);
         CREATE UNIQUE INDEX t_code ON t (code);
         CREATE TABLE bag (a BIGINT, b BIGINT); CREATE UNIQUE INDEX bag_a ON bag (a);
         CREATE VIEW v AS SELECT id, n FROM t; CREATE VIEW sums AS SELECT SUM(n) AS s FROM t;
         INSERT INTO t VALUES (1, 10, 100); CREATE USER u",
    );
    let target = |rights: &str, relation: &str| {
        db.sql(&format!(
            "REVOKE ALL ON {relation} FROM u; GRANT {rights} TO u"
        ));
        session(&db, Some("u")).ingest_target(relation)
    };
    assert_denied(target("INSERT, UPDATE, DELETE ON t", "t"), "SELECT", "t");
    for rights in [
        "SELECT ON t",
        "SELECT (id) ON t",
        "SELECT (n, id) ON t",
        "SELECT (code) ON t",
    ] {
        target(rights, "t").unwrap();
    }
    target("SELECT ON bag", "bag").unwrap();
    for (rights, relation) in [
        ("SELECT (n) ON t", "t"),
        // The code can be NULL, so it does not identify a row.
        ("SELECT (a) ON bag", "bag"),
        ("SELECT (n) ON v", "v"),
        ("SELECT ON sums", "sums"),
    ] {
        let mut session = {
            let _ = target(rights, relation);
            session(&db, Some("u"))
        };
        let error = session.ingest_target(relation).unwrap_err();
        assert!(matches!(error, Error::IngestTargetInvalid(_)), "{error:?}");
        // The reason names the table below the view, but only for the host.
        assert!(!error.to_string().contains('\''), "{error}");
        let original = session.last_original_error().unwrap().to_string();
        assert!(original.contains(&format!("'{relation}'")), "{original}");
        session.set_user(None).unwrap();
    }

    // A user that reads the code, but not the primary key.
    target("SELECT (code, n), UPDATE (n) ON t", "t").unwrap();
    let edit = [(ints(&[10, 100]), -1), (ints(&[10, 101]), 1)];
    assert_eq!(push(&db, "u", "t", &edit).unwrap(), counts(0, 1, 0));
    // There is no default for the hidden key, so nobody without it can insert.
    db.sql("GRANT INSERT ON t TO u");
    let new = [(ints(&[11, 1]), 1)];
    assert_denied(push(&db, "u", "t", &new), "INSERT", "t");
}

#[test]
fn a_target_ends_with_the_rights_and_the_user_it_was_made_for() {
    let db = TestDb::new("zset_stale");
    db.sql(EXAMPLE);
    db.sql("CREATE USER other; GRANT SELECT, UPDATE ON tasks TO other");
    let edit = [
        (task(1, 1, "Paint", false), -1),
        (task(1, 1, "Paint", true), 1),
    ];
    let mut user = session(&db, Some("reports"));
    let delta = [delta_of(&user, "tasks", &edit)];
    user.check_zset(&delta).unwrap();
    for somebody in [Some("tasks_app"), Some("other"), None] {
        let mut somebody = session(&db, somebody);
        assert!(is_stale(somebody.apply_zset(&delta)));
        assert!(is_stale(somebody.check_zset(&delta)));
    }
    // The host has no other way around it either.
    assert!(is_stale(db.apply(&delta)));
    let mut stream = db.open_ingest_stream("s").unwrap();
    assert!(matches!(
        stream.push(1, &delta),
        Err(Error::IngestTargetInvalid(_))
    ));
    // Nor can a user use a target of the host.
    let of_host = db.delta("tasks", &[]);
    let error = apply(&mut user, std::slice::from_ref(&of_host)).unwrap_err();
    assert!(matches!(error, Error::IngestTargetInvalid(_)), "{error:?}");
    assert_ne!(delta[0].target, of_host.target);
    assert_eq!(delta[0].target, user.ingest_target("tasks").unwrap());

    // Not when somebody else gets other rights, but with any change of its own.
    db.sql("GRANT DELETE ON tasks TO other");
    user.check_zset(&delta).unwrap();
    assert_eq!(delta[0].target, user.ingest_target("tasks").unwrap());
    db.sql("GRANT SELECT ON members TO reports");
    assert!(is_stale(apply(&mut user, &delta)));
    assert_ne!(delta[0].target, user.ingest_target("tasks").unwrap());
    let delta = [delta_of(&user, "tasks", &edit)];
    user.execute("BEGIN").unwrap();
    db.sql("REVOKE UPDATE ON tasks FROM reports");
    assert!(is_stale(apply(&mut user, &delta)));
    let delta = [delta_of(&user, "tasks", &edit)];
    assert_denied(apply(&mut user, &delta), "UPDATE", "tasks");
    db.sql("REVOKE ALL ON tasks FROM reports");
    let error = user.ingest_target("tasks").unwrap_err();
    assert!(
        matches!(&error, Error::TableNotFound(name) if name == "tasks"),
        "{error:?}"
    );
    user.execute("ROLLBACK").unwrap();

    db.sql("DROP USER reports; CREATE USER reports; GRANT SELECT, UPDATE ON tasks TO reports");
    assert!(matches!(
        user.ingest_target("tasks"),
        Err(Error::UserNotFound(_))
    ));
    assert!(matches!(
        user.apply_zset(&delta),
        Err(Error::UserNotFound(_))
    ));
    assert!(matches!(
        user.check_zset(&delta),
        Err(Error::UserNotFound(_))
    ));
    // A change of the table makes it stale too.
    let mut user = session(&db, Some("reports"));
    let delta = [delta_of(&user, "tasks", &[])];
    db.sql("ALTER TABLE tasks ADD COLUMN secret BIGINT");
    let error = apply(&mut user, &delta).unwrap_err().to_string();
    assert!(!error.contains("'tasks'"), "{error}");
    assert_eq!(query(&db, "SELECT * FROM tasks WHERE done").len(), 1);
}

/// Nothing about them may be known before the write: not that the key is taken, nor by which row.
/// The databases have the same relations and users, and so the same IDs and numbers.
#[test]
fn a_target_does_not_outlive_its_database() {
    let mut db = TestDb::new("zset_reopened");
    let other = TestDb::new("zset_other");
    for db in [&db, &other] {
        db.sql(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT NOT NULL);
             CREATE USER app; CREATE USER second",
        );
    }
    db.sql("GRANT SELECT, INSERT ON t TO app WHERE space = 2");
    other.sql("GRANT SELECT, INSERT ON t TO app WHERE space = 1");
    let assert_invalid = |db: &TestDb, delta: &IngestDelta| {
        let mut session = session(db, Some("app"));
        for result in [
            session.check_zset(std::slice::from_ref(delta)),
            session.apply_zset(std::slice::from_ref(delta)),
        ] {
            assert!(
                matches!(result, Err(Error::IngestTargetInvalid(_))),
                "{result:?}"
            );
        }
        assert_eq!(query(db, "SELECT * FROM t").len(), 0);
    };
    let row = [(vec![int(1), int(2)], 1)];
    assert_invalid(&other, &delta_of(&session(&db, Some("app")), "t", &row));

    // The right changes after the target was resolved, and the number of changes since the last
    // reopen is the same again.
    db.reopen();
    let old = delta_of(&session(&db, Some("app")), "t", &row);
    db.sql("GRANT SELECT, INSERT ON t TO app WHERE space = 1");
    assert_invalid(&db, &old);
    db.reopen();
    assert_invalid(&db, &old);
    // Even if nothing has changed.
    let same = delta_of(
        &session(&db, Some("app")),
        "t",
        &[(vec![int(1), int(1)], 1)],
    );
    db.reopen();
    assert_invalid(&db, &same);
}

#[test]
fn keys_that_a_user_may_not_insert_are_not_probed() {
    let db = TestDb::new("zset_probe");
    db.sql(EXAMPLE);
    db.sql(
        "GRANT SELECT, INSERT, DELETE ON tasks TO reports WHERE space = 1;
         CREATE VIEW open AS SELECT * FROM tasks; GRANT INSERT ON open TO reports;
         GRANT SELECT ON open TO reports WHERE space = 1",
    );
    let row = |space: i64, id: i64| {
        let mut row = vec![int(space), int(id), text("New"), int(0)];
        row.extend([Value::Bool(false), Value::Bool(false)]);
        row
    };
    for relation in ["tasks", "open"] {
        let taken = push(&db, "reports", relation, &[(row(2, 3), 1)]);
        let free = push(&db, "reports", relation, &[(row(2, 4), 1)]);
        assert_eq!(format!("{taken:?}"), format!("{free:?}"));
        assert_denied(taken, "INSERT", relation);
        // The same if another row of the delta is in conflict.
        let both = [(row(1, 1), 1), (row(2, 3), 1)];
        assert_denied(push(&db, "reports", relation, &both), "INSERT", relation);
        let taken = conflicts(push(&db, "reports", relation, &[(row(1, 1), 1)]));
        assert_eq!(taken[0].kind, ConflictKind::KeyExists);
        assert!(taken[0].current.is_some());
    }
}

#[test]
fn a_user_can_change_and_exchange_unique_values_with_the_update_right() {
    for key in ["PRIMARY KEY", "NOT NULL"] {
        let db = TestDb::new(&format!("zset_swap_{}", key.len()));
        db.sql(&format!(
            "CREATE TABLE t (id BIGINT {key}, name VARCHAR NOT NULL, secret BIGINT DEFAULT 5);
             CREATE UNIQUE INDEX t_id ON t (id); CREATE UNIQUE INDEX t_name ON t (name);
             INSERT INTO t VALUES (1, 'a', 11), (2, 'b', 12), (3, 'c', 13);
             CREATE USER u; GRANT SELECT (id, name), UPDATE (name) ON t TO u"
        ));
        let row = |id, name: &str| vec![int(id), text(name)];
        let swap = [
            (row(1, "a"), -1),
            (row(2, "b"), -1),
            (row(1, "b"), 1),
            (row(2, "a"), 1),
        ];
        push(&db, "u", "t", &swap).unwrap();
        // Without any other right, the hidden column has to survive.
        let stored = query(&db, "SELECT id, name, secret FROM t ORDER BY id");
        let whole = |id, name: &str, secret| vec![int(id), text(name), int(secret)];
        assert_eq!(
            stored,
            [whole(1, "b", 11), whole(2, "a", 12), whole(3, "c", 13)]
        );
        let taken = [(row(1, "b"), -1), (row(1, "c"), 1)];
        let found = conflicts(push(&db, "u", "t", &taken));
        assert_eq!(found[0].kind, ConflictKind::UniqueTaken("t_name".into()));
    }
}

#[test]
fn errors_name_only_what_the_target_shows() {
    let db = TestDb::new("zset_errors");
    db.sql(
        "CREATE TABLE hush (id BIGINT PRIMARY KEY, label VARCHAR NOT NULL, hush_a BIGINT NOT NULL
             DEFAULT 4711, hush_b VARCHAR DEFAULT 'h');
         CREATE UNIQUE INDEX hush_index ON hush (hush_a);
         CREATE UNIQUE INDEX hush_label ON hush (label);
         CREATE VIEW hush_view AS SELECT * FROM hush WHERE id < 100;
         CREATE VIEW v AS SELECT id, label AS name FROM hush_view;
         CREATE VIEW w AS SELECT id, label AS name FROM hush;
         CREATE VIEW failing AS SELECT id, label AS name, CAST(hush_b AS BIGINT) AS n FROM hush;
         INSERT INTO hush VALUES (1, 'a', 1, 'hush'), (2, 'b', 2, 'hush'), (200, 'z', 4711, 'hush');
         CREATE USER u;
         GRANT SELECT, INSERT, UPDATE, DELETE ON v TO u;
         GRANT SELECT, INSERT, UPDATE, DELETE ON w TO u WHERE id <> 2;
         GRANT SELECT, INSERT, UPDATE, DELETE ON failing TO u",
    );
    let row = |id, name: &str| vec![int(id), text(name)];
    let mut user = session(&db, Some("u"));
    let mut errors = Vec::new();
    let mut fail = |user: &mut SqlSession, delta: &[IngestDelta]| {
        let error = apply(user, delta).unwrap_err();
        assert!(user.last_original_error().is_some());
        errors.push(format!("{error} {error:?}"));
        error
    };
    let one = |user: &SqlSession, relation: &str, rows: &[(Row, i64)]| {
        vec![delta_of(user, relation, rows)]
    };
    // The default of a hidden column is taken, and the key by a hidden row.
    let delta = one(&user, "w", &[(row(9, "n"), 1)]);
    let found = conflicts(Err(fail(&mut user, &delta)));
    assert_eq!(found[0].kind, ConflictKind::UniqueTaken(String::new()));
    let delta = one(&user, "v", &[(row(200, "n"), 1)]);
    let error = fail(&mut user, &delta);
    assert!(rejection(Err(error)).contains("filter of a view"));
    let delta = one(&user, "w", &[(row(1, "b"), 1)]);
    let found = conflicts(Err(fail(&mut user, &delta)));
    assert!(found.iter().any(|c| c.kind == ConflictKind::KeyExists));
    // Two new rows with the same default, two views of one table, a wrong row.
    let delta = one(&user, "v", &[(row(8, "n"), 1), (row(9, "m"), 1)]);
    assert!(rejection(Err(fail(&mut user, &delta))).contains("in a unique index"));
    let delta = [delta_of(&user, "v", &[]), delta_of(&user, "w", &[])];
    assert!(rejection(Err(fail(&mut user, &delta))).contains("two deltas"));
    let delta = one(&user, "w", &[(row(1, "x"), -1)]);
    let found = conflicts(Err(fail(&mut user, &delta)));
    assert_eq!(found[0].kind, ConflictKind::RowChanged);
    // A row that the user could not read afterwards.
    let delta = one(&user, "w", &[(row(2, "n"), 1)]);
    assert_denied::<()>(Err(fail(&mut user, &delta)), "INSERT", "w");
    let delta = one(&user, "failing", &[(vec![int(1), text("a"), int(1)], -1)]);
    let error = fail(&mut user, &delta);
    assert!(matches!(error, Error::Withheld), "{error:?}");
    for error in errors {
        for secret in ["hush", "4711", "read_ts: 1", "read_ts: 2"] {
            assert!(!error.contains(secret), "{secret} in {error}");
        }
    }
    // The host sees everything.
    let original = user.last_original_error().unwrap().to_string();
    assert!(original.contains("stored row"), "{original}");
}

#[test]
fn a_missing_value_is_named_like_the_column_of_the_target() {
    let db = TestDb::new("zset_not_null");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, must BIGINT NOT NULL);
         CREATE MATERIALIZED VIEW m AS SELECT id, name AS label, must FROM t;
         INSERT INTO t VALUES (1, 'a', 5);
         CREATE USER u; GRANT SELECT, INSERT, UPDATE ON m TO u;
         CREATE USER half; GRANT SELECT (id, label), INSERT, UPDATE ON m TO half",
    );
    // The columns of a materialized view can be nullable although those of the table are not.
    let target = session(&db, Some("u")).ingest_target("m").unwrap();
    if target.schema().field(1).is_nullable() {
        let row = vec![int(2), Value::Null, int(1)];
        match push(&db, "u", "m", &[(row, 1)]) {
            Err(Error::NotNullViolation { column }) => assert_eq!(column, "label"),
            other => panic!("{other:?}"),
        }
    }
    let new = [(vec![int(2), text("b")], 1)];
    assert_denied(push(&db, "half", "m", &new), "INSERT", "m");
    let edit = [(vec![int(1), text("a")], -1), (vec![int(1), text("b")], 1)];
    assert_eq!(push(&db, "half", "m", &edit).unwrap(), counts(0, 1, 0));
}

/// A new row starts with the defaults in all columns that the user may not set.
#[test]
fn columns_without_the_insert_right_hold_their_defaults() {
    let db = TestDb::new("zset_defaults");
    db.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT DEFAULT 3, b BIGINT, hidden BIGINT DEFAULT 4);
         CREATE USER u; GRANT SELECT (id, a, b), INSERT (id) ON t TO u",
    );
    for (a, b, allowed) in [
        (int(3), Value::Null, true),
        (int(4), Value::Null, false),
        (int(3), int(0), false),
        (Value::Null, Value::Null, false),
    ] {
        let result = push(&db, "u", "t", &[(vec![int(1), a, b], 1)]);
        match allowed {
            true => assert_eq!(result.unwrap(), counts(1, 0, 0)),
            false => assert_denied(result, "INSERT", "t"),
        }
    }
    let stored = query(&db, "SELECT * FROM t");
    assert_eq!(stored, [[int(1), int(3), Value::Null, int(4)]]);
}

#[test]
fn calls_of_users_and_of_the_host_share_a_transaction() {
    let db = TestDb::new("zset_mixed");
    db.sql(EXAMPLE);
    db.sql("CREATE TABLE outbox (n BIGINT PRIMARY KEY); INSERT INTO outbox VALUES (0)");
    let mut s = session(&db, None);
    let paint = |title: &str, done| task(1, 1, title, done);
    s.execute("BEGIN").unwrap();
    s.set_user(Some("reports")).unwrap();
    let edit = [(paint("Paint", false), -1), (paint("Paint", true), 1)];
    let delta = [delta_of(&s, "tasks", &edit)];
    apply(&mut s, &delta).unwrap();
    assert!(s.in_transaction());

    // Refused by the rights. The transaction goes on, for everybody with their own limits.
    let title = [(paint("Paint", true), -1), (paint("Other", true), 1)];
    let forbidden = [delta_of(&s, "tasks", &title)];
    assert_denied(apply(&mut s, &forbidden), "UPDATE", "tasks");
    s.set_user(None).unwrap();
    s.execute("INSERT INTO outbox VALUES (1)").unwrap();
    s.execute("UPDATE tasks SET title = 'Host' WHERE id = 1")
        .unwrap();
    s.set_user(Some("tasks_app")).unwrap();
    let full = |title: &str, price: i64| {
        let mut row = vec![int(1), int(1), text(title), int(price)];
        row.extend([Value::Bool(true), Value::Bool(false)]);
        row
    };
    let edit = [(full("Host", 50), -1), (full("App", 60), 1)];
    let delta = [delta_of(&s, "tasks", &edit)];
    apply(&mut s, &delta).unwrap();
    let error = s.ingest_target("outbox").unwrap_err();
    assert!(matches!(error, Error::TableNotFound(_)));
    s.set_user(Some("reports")).unwrap();
    let title = [(paint("App", true), -1), (paint("Other", true), 1)];
    let forbidden = [delta_of(&s, "tasks", &title)];
    assert_denied(apply(&mut s, &forbidden), "UPDATE", "tasks");

    // A write that fails when it is already in the storage: somebody else has changed the row.
    let mut other = db.begin_owned_txn();
    let id = db.table_id("tasks").unwrap();
    let gift = find(&other, id, 3);
    other.update(id, gift, &[(4, Value::Bool(true))]).unwrap();
    s.set_user(Some("tasks_app")).unwrap();
    let mut row = vec![int(2), int(3), text("Gift"), int(777)];
    row.extend([Value::Bool(false), Value::Bool(false)]);
    let mut new = row.clone();
    new[3] = int(1);
    let delta = [delta_of(&s, "tasks", &[(row, -1), (new, 1)])];
    s.check_zset(&delta).unwrap();
    let error = s.apply_zset(&delta).unwrap_err();
    match error {
        Error::WriteConflict { row_id, .. } => assert_eq!(row_id, 0),
        other => panic!("{other:?}"),
    }
    other.abort().unwrap();
    s.set_user(None).unwrap();
    s.execute("INSERT INTO outbox VALUES (2)").unwrap();
    let delta = [delta_of(&s, "outbox", &[(ints(&[3]), 1)])];
    s.apply_zset(&delta).unwrap();
    s.set_user(Some("reports")).unwrap();
    let forbidden = [delta_of(&s, "tasks", &title)];
    assert_denied(apply(&mut s, &forbidden), "UPDATE", "tasks");
    s.execute("COMMIT").unwrap();

    assert_eq!(query(&db, "SELECT * FROM outbox").len(), 4);
    let stored = query(&db, "SELECT title, price, done FROM tasks WHERE id = 1");
    assert_eq!(stored, [[text("App"), int(60), Value::Bool(true)]]);
}

fn find(txn: &OwnedTransaction, table: fdb::TableId, id: i64) -> fdb::RowId {
    let mut ids = (0..100).map(fdb::RowId);
    let is_wanted = |row_id: &fdb::RowId| {
        let row = txn.get(table, *row_id).unwrap();
        row.is_some_and(|row| row.values[1] == int(id))
    };
    ids.find(is_wanted).unwrap()
}

/// A host without a user gets the same as from the transaction and the database.
#[test]
fn a_session_without_a_user_applies_deltas_without_limits() {
    let db = TestDb::new("zset_host");
    db.sql(PRODUCTS);
    db.sql("CREATE VIEW catalog AS SELECT id, name, price FROM products WHERE listed");
    let mut s = session(&db, None);
    for relation in ["products", "catalog"] {
        let target = s.ingest_target(relation).unwrap();
        assert_eq!(target, db.ingest_target(relation).unwrap());
    }
    assert!(matches!(
        s.ingest_target("nothing"),
        Err(Error::TableNotFound(_))
    ));
    let edit = [(product(1, "Pen", 20), -1), (product(1, "Pen", 25), 1)];
    let delta = [delta_of(&s, "catalog", &edit)];
    assert_eq!(apply(&mut s, &delta).unwrap(), counts(0, 1, 0));
    match apply(&mut s, &delta) {
        Err(Error::IngestConflict { read_ts, .. }) => assert_eq!(read_ts, db.latest_commit_ts()),
        other => panic!("{other:?}"),
    }
    // The limits of the session apply, also in a transaction.
    let rows: Vec<_> = (100..3000).map(|n| (product(n, "Many", n), 1)).collect();
    let delta = [delta_of(&s, "catalog", &rows)];
    s.set_setting("statement_memory_limit_bytes", int(100_000))
        .unwrap();
    for sql in ["COMMIT", "BEGIN", "ROLLBACK"] {
        let result = s.check_zset(&delta);
        assert!(
            matches!(result, Err(Error::MemoryLimitExceeded { .. })),
            "{result:?}"
        );
        assert!(s.apply_zset(&delta).is_err());
        let _ = s.execute(sql);
    }
}

#[test]
fn a_change_of_a_replicated_table_can_be_checked_but_not_applied() {
    let source = TestDb::new("zset_replica_source");
    let db = TestDb::new("zset_replica");
    source.sql(EXAMPLE);
    let scope = ReplicationScope::Tables(vec![("tasks".into(), None)]);
    let options = SubscriptionOptions::new(scope);
    let from = Box::new(DatabaseSource::new(Arc::clone(&source)));
    let _subscription = db.create_subscription("sub", from, options).unwrap();
    db.sql(
        "CREATE USER u; GRANT SELECT (space, id, title, done), UPDATE (done) ON tasks TO u
             WHERE space = 1 AND NOT archived",
    );
    let edit = [
        (task(1, 1, "Paint", false), -1),
        (task(1, 1, "Paint", true), 1),
    ];
    let mut user = session(&db, Some("u"));
    let delta = [delta_of(&user, "tasks", &edit)];
    assert_eq!(user.check_zset(&delta).unwrap(), counts(0, 1, 0));
    assert!(matches!(user.apply_zset(&delta), Err(Error::Withheld)));
    let original = user.last_original_error().unwrap();
    assert!(matches!(*original, Error::ReplicatedTableReadOnly { .. }));
    let title = [
        (task(1, 1, "Paint", false), -1),
        (task(1, 1, "Other", false), 1),
    ];
    let delta = [delta_of(&user, "tasks", &title)];
    assert_denied(user.check_zset(&delta), "UPDATE", "tasks");
    let mut host = session(&db, None);
    let delta = [delta_of(&host, "tasks", &[])];
    assert_eq!(host.check_zset(&delta).unwrap(), counts(0, 0, 0));
}

// ---------------------------------------------------------------------------------------------
// A model that decides about each row by hand.

/// The columns of the table. `must` has no default.
const COLUMNS: [&str; 6] = ["id", "a", "b", "c", "must", "h"];
const DEFAULTS: [Option<i64>; 6] = [None, Some(0), None, Some(3), None, Some(5)];
const ID: usize = 0;
const B: usize = 2;

type Cells = Vec<Option<i64>>;

/// Comparisons of columns with numbers, all joined by `AND` or by `OR`.
#[derive(Clone, Debug)]
struct Condition {
    terms: Vec<(usize, &'static str, i64)>,
    any: bool,
}

impl Condition {
    fn random(rng: &mut Rng, columns: &[usize]) -> Self {
        let term = |rng: &mut Rng| {
            let op = rng.pick(&["<", "<", ">", "<>", "<="]);
            let n = if op == ">" { 1 } else { 6 } + rng.below(3) as i64;
            (rng.pick(columns), op, n)
        };
        let terms = (0..1 + rng.below(2)).map(|_| term(rng)).collect();
        Self {
            terms,
            any: rng.below(3) == 0,
        }
    }

    fn holds(&self, row: &Cells) -> bool {
        let term = |&(column, op, n): &(usize, &str, i64)| {
            let value = row[column];
            value.is_some_and(|v| match op {
                "<" => v < n,
                ">" => v > n,
                "<=" => v <= n,
                _ => v != n,
            })
        };
        match self.any {
            true => self.terms.iter().any(term),
            false => self.terms.iter().all(term),
        }
    }

    fn sql(&self, names: &dyn Fn(usize) -> String) -> String {
        let terms = self.terms.iter();
        let terms = terms.map(|(column, op, n)| format!("{} {op} {n}", names(*column)));
        let op = if self.any { " OR " } else { " AND " };
        terms.collect::<Vec<_>>().join(op)
    }
}

/// Columns are positions in the table.
#[derive(Clone, Debug)]
struct Grant {
    columns: Vec<usize>,
    condition: Option<Condition>,
}

impl Grant {
    fn random(rng: &mut Rng, shown: &[usize], all: bool, conditions: bool) -> Self {
        let mut columns = shown.to_vec();
        if !all {
            columns.retain(|_| rng.below(4) > 0);
        }
        if columns.is_empty() {
            columns.push(ID);
        }
        let condition = (conditions && rng.below(3) > 0).then(|| Condition::random(rng, shown));
        Self { columns, condition }
    }

    fn admits(&self, row: &Cells) -> bool {
        self.condition.as_ref().is_none_or(|c| c.holds(row))
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Relation {
    Table,
    View,
    /// Two views, of which the user only knows the upper one.
    Chain,
    Materialized,
    Async,
}

struct Model {
    relation: Relation,
    /// How the table identifies its rows.
    key: &'static str,
    unique_b: bool,
    /// The columns of the relation, and the filters below the right.
    shown: Vec<usize>,
    filters: Vec<Condition>,
    select: Grant,
    insert: Option<Grant>,
    update: Option<Grant>,
    delete: Option<Grant>,
    rows: Vec<Cells>,
}

#[derive(Debug, Default)]
struct Verdict {
    denied: bool,
    conflict: bool,
    rejected: bool,
    rows: Vec<Cells>,
}

impl Model {
    fn new(rng: &mut Rng) -> Self {
        let relation = rng.pick(&[
            Relation::Table,
            Relation::Table,
            Relation::View,
            Relation::Chain,
            Relation::Materialized,
            Relation::Async,
        ]);
        let key = rng.pick(&["PRIMARY KEY", "PRIMARY KEY", "NOT NULL UNIQUE", ""]);
        let mut shown: Vec<usize> = (0..COLUMNS.len()).collect();
        let mut filters = Vec::new();
        if relation != Relation::Table {
            if !key.is_empty() {
                shown.retain(|&c| c == ID || rng.below(4) > 0);
            }
            let levels = if relation == Relation::Chain { 2 } else { 1 };
            let all: Vec<_> = (0..COLUMNS.len()).collect();
            filters = (0..levels)
                .map(|level| Condition::random(rng, if level == 0 { &all } else { &shown }))
                .collect();
        }
        let mut model = Self {
            relation,
            key,
            unique_b: rng.below(3) == 0,
            shown,
            filters,
            select: Grant {
                columns: Vec::new(),
                condition: None,
            },
            insert: None,
            update: None,
            delete: None,
            rows: Vec::new(),
        };
        model.change_rights(rng);
        for id in 0..12 {
            let row = model.random_row(rng, id);
            if !model.breaks_unique(&row) {
                model.rows.push(row);
            }
        }
        model
    }

    fn keyed(&self) -> bool {
        !self.key.is_empty()
    }

    fn change_rights(&mut self, rng: &mut Rng) {
        let shown = self.shown.clone();
        let all = !self.keyed() || rng.below(3) == 0;
        self.select = Grant::random(rng, &shown, all, true);
        if !self.select.columns.contains(&ID) {
            self.select.columns.insert(0, ID);
        }
        let action = |rng: &mut Rng| {
            let all = rng.below(2) == 0;
            (rng.below(8) > 0).then(|| Grant::random(rng, &shown, all, true))
        };
        self.insert = action(rng);
        self.update = action(rng);
        self.delete = action(rng).map(|grant| Grant {
            columns: shown.clone(),
            ..grant
        });
    }

    fn random_row(&self, rng: &mut Rng, id: i64) -> Cells {
        (0..COLUMNS.len())
            .map(|column| match column {
                ID => Some(id),
                B if rng.below(4) == 0 => None,
                B => Some(rng.below(if self.unique_b { 60 } else { 9 }) as i64),
                _ => Some(rng.below(9) as i64),
            })
            .collect()
    }

    fn breaks_unique(&self, new: &Cells) -> bool {
        (self.rows.iter()).any(|row| {
            self.keyed() && row[ID] == new[ID]
                || self.unique_b && row[B].is_some() && row[B] == new[B]
        })
    }

    /// The name of a column in the relation.
    fn column(&self, column: usize) -> String {
        match self.relation {
            Relation::Table => COLUMNS[column].into(),
            _ => format!("v_{}", COLUMNS[column]),
        }
    }

    fn setup(&self) -> String {
        let id = match self.key {
            "NOT NULL UNIQUE" => "NOT NULL",
            key => key,
        };
        let mut sql = format!(
            "CREATE TABLE t (id BIGINT {id}, a BIGINT NOT NULL DEFAULT 0, b BIGINT, c BIGINT NOT \
             NULL DEFAULT 3, must BIGINT NOT NULL, h BIGINT DEFAULT 5); CREATE USER u;"
        );
        if self.key == "NOT NULL UNIQUE" {
            sql += "CREATE UNIQUE INDEX t_id ON t (id);";
        }
        if self.unique_b {
            sql += "CREATE UNIQUE INDEX t_b ON t (b);";
        }
        for row in &self.rows {
            let values: Vec<_> = (row.iter())
                .map(|v| v.map_or("NULL".into(), |v| v.to_string()))
                .collect();
            sql += &format!("INSERT INTO t VALUES ({});", values.join(", "));
        }
        let plain = |c: usize| COLUMNS[c].to_string();
        let renamed: Vec<_> = (self.shown.iter())
            .map(|&c| format!("{} AS {}", COLUMNS[c], self.column(c)))
            .collect();
        let renamed = renamed.join(", ");
        let view = |kind: &str, name: &str| {
            let filter = self.filters[0].sql(&plain);
            format!("CREATE {kind} VIEW {name} AS SELECT {renamed} FROM t WHERE {filter};")
        };
        sql += &match self.relation {
            Relation::Table => String::new(),
            Relation::View => view("", "r"),
            Relation::Materialized => view("MATERIALIZED", "r"),
            Relation::Async => view("MATERIALIZED", "r REFRESH ASYNC"),
            Relation::Chain => {
                let upper = self.filters[1].sql(&|c| self.column(c));
                let upper = format!("CREATE VIEW r AS SELECT * FROM below WHERE {upper};");
                view("", "below") + &upper
            }
        };
        sql + &self.grants()
    }

    fn name(&self) -> &'static str {
        match self.relation {
            Relation::Table => "t",
            _ => "r",
        }
    }

    fn grants(&self) -> String {
        let name = self.name();
        let mut sql = format!("REVOKE ALL ON {name} FROM u;");
        let actions = [
            ("SELECT", Some(&self.select)),
            ("INSERT", self.insert.as_ref()),
            ("UPDATE", self.update.as_ref()),
            ("DELETE", self.delete.as_ref()),
        ];
        for (action, grant) in actions {
            let Some(grant) = grant else {
                continue;
            };
            let columns: Vec<_> = grant.columns.iter().map(|&c| self.column(c)).collect();
            let columns = match action {
                "DELETE" => String::new(),
                _ => format!(" ({})", columns.join(", ")),
            };
            sql += &format!("GRANT {action}{columns} ON {name} TO u");
            if let Some(condition) = &grant.condition {
                sql += &format!(" WHERE {}", condition.sql(&|c| self.column(c)));
            }
            sql.push(';');
        }
        sql
    }

    fn passes_filters(&self, row: &Cells) -> bool {
        self.filters.iter().all(|filter| filter.holds(row))
    }

    /// What the user reads of a stored row.
    fn image(&self, row: &Cells) -> Option<Cells> {
        let visible = self.passes_filters(row) && self.select.admits(row);
        visible.then(|| self.select.columns.iter().map(|&c| row[c]).collect())
    }

    fn check_new(&self, row: &Cells, grant: Option<&Grant>, verdict: &mut Verdict) {
        verdict.rejected |= !self.passes_filters(row);
        verdict.denied |= !self.select.admits(row) || !grant.is_some_and(|g| g.admits(row));
    }

    fn judge(&self, delta: &BTreeMap<Cells, i64>) -> Verdict {
        let mut verdict = Verdict::default();
        let columns = &self.select.columns;
        let mut stay: Vec<Option<Cells>> = self.rows.iter().cloned().map(Some).collect();
        let mut added = Vec::new();
        let id = columns.iter().position(|&c| c == ID).unwrap();
        let new_ids: Vec<_> = (delta.iter())
            .filter(|(_, weight)| **weight > 0)
            .map(|(new, _)| new[id])
            .collect();
        for (i, new) in new_ids.iter().enumerate() {
            verdict.rejected |= self.keyed() && new_ids[..i].contains(new);
        }
        for (old, weight) in delta.iter().filter(|(_, w)| **w < 0) {
            let new: Vec<_> = (delta.iter())
                .filter(|(new, w)| self.keyed() && **w > 0 && new[id] == old[id])
                .collect();
            let action = match new.is_empty() {
                true => &self.delete,
                false => &self.update,
            };
            verdict.denied |= action.is_none();
            verdict.rejected |= self.keyed() && *weight < -1;
            for _ in 0..-weight {
                let found = (stay.iter())
                    .position(|row| row.as_ref().and_then(|r| self.image(r)).as_ref() == Some(old));
                let Some(found) = found else {
                    verdict.conflict = true;
                    continue;
                };
                let stored = stay[found].take().unwrap();
                verdict.denied |= !action.as_ref().is_some_and(|g| g.admits(&stored));
                if let Some((new, _)) = new.first() {
                    let mut row = stored.clone();
                    for (value, &column) in new.iter().zip(columns) {
                        row[column] = *value;
                        let may = self.update.as_ref();
                        let may = may.is_some_and(|g| g.columns.contains(&column));
                        verdict.denied |= stored[column] != *value && !may;
                    }
                    self.check_new(&row, self.update.as_ref(), &mut verdict);
                    added.push(row);
                }
            }
        }
        for (new, weight) in delta.iter().filter(|(_, w)| **w > 0) {
            verdict.rejected |= self.keyed() && *weight > 1;
            let same_key = |(old, w): (&Cells, &i64)| *w < 0 && old[id] == new[id];
            if self.keyed() && delta.iter().any(same_key) {
                continue;
            }
            let mut row = DEFAULTS.to_vec();
            for (value, &column) in new.iter().zip(columns) {
                row[column] = *value;
            }
            let may = |c: usize| self.insert.as_ref().is_some_and(|g| g.columns.contains(&c));
            verdict.denied |= (0..row.len()).any(|c| !may(c) && row[c] != DEFAULTS[c]);
            // Nobody can set a hidden column that has no default.
            verdict.denied |= !columns.contains(&4);
            self.check_new(&row, self.insert.as_ref(), &mut verdict);
            added.extend(std::iter::repeat_n(row, *weight as usize));
        }
        let taken = |a: &Cells, b: &Cells| {
            self.keyed() && a[ID] == b[ID] || self.unique_b && a[B].is_some() && a[B] == b[B]
        };
        for (i, new) in added.iter().enumerate() {
            verdict.rejected |= added[..i].iter().any(|other| taken(new, other));
            verdict.conflict |= stay.iter().flatten().any(|row| taken(new, row));
        }
        verdict.rows = stay.into_iter().flatten().chain(added).collect();
        verdict
    }

    /// Mostly changes that make sense.
    fn random_delta(&self, rng: &mut Rng) -> Vec<(Cells, i64)> {
        let columns = &self.select.columns;
        let show = |row: &Cells| -> Cells { columns.iter().map(|&c| row[c]).collect() };
        let mut delta = Vec::new();
        for _ in 0..1 + rng.below(3) {
            let choice = rng.below(10);
            if choice < 7 && !self.rows.is_empty() {
                let readable: Vec<_> = (self.rows.iter())
                    .filter(|row| self.image(row).is_some())
                    .collect();
                let row = match readable.is_empty() || rng.below(12) == 0 {
                    true => rng.pick(&self.rows),
                    false => rng.pick(&readable).clone(),
                };
                let mut old = show(&row);
                if rng.below(25) == 0 {
                    let column = rng.below(old.len());
                    old[column] = Some(8);
                }
                delta.push((old.clone(), -1));
                if choice < 5 {
                    let mut new = old;
                    let id = rng.below(16) as i64;
                    let other = self.random_row(rng, id);
                    for _ in 0..1 + rng.below(2) {
                        let column = rng.below(new.len());
                        // Another key only now and then.
                        if columns[column] != ID || rng.below(3) == 0 {
                            new[column] = other[columns[column]];
                        }
                    }
                    delta.push((new, 1));
                }
            } else {
                let id = if rng.below(4) == 0 { 12 } else { 30 };
                let id = rng.below(id) as i64;
                let mut row = self.random_row(rng, id);
                let may = |c: usize| self.insert.as_ref().is_some_and(|g| g.columns.contains(&c));
                for column in 1..row.len() {
                    if !may(column) && rng.below(10) > 0 && column != 4 {
                        row[column] = DEFAULTS[column];
                    }
                }
                delta.push((show(&row), if rng.below(30) == 0 { 2 } else { 1 }));
            }
        }
        delta
    }
}

fn values(row: &Cells) -> Row {
    let value = |cell: &Option<i64>| cell.map_or(Value::Null, Value::Int64);
    row.iter().map(value).collect()
}

fn stored(db: &TestDb) -> Vec<Cells> {
    let cell = |value: &Value| match value {
        Value::Int64(n) => Some(*n),
        _ => None,
    };
    let rows = query(db, "SELECT * FROM t");
    let mut rows: Vec<Cells> = (rows.iter())
        .map(|row| row.iter().map(cell).collect())
        .collect();
    rows.sort();
    rows
}

/// Compare a random world with the model. Counts applied, denied, conflicting and rejected deltas.
fn compare_with_model(seed: u64, steps: usize) -> [usize; 4] {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut model = Model::new(&mut rng);
    let db = TestDb::new(&format!("zset_model_{seed}"));
    db.sql(&model.setup());
    let mut user = session(&db, Some("u"));
    let mut outcomes = [0; 4];
    for step in 0..steps {
        if rng.below(12) == 0 {
            model.change_rights(&mut rng);
            db.sql(&model.grants());
        }
        model.rows.sort();
        let input = model.random_delta(&mut rng);
        let mut folded = BTreeMap::new();
        for (row, weight) in &input {
            *folded.entry(row.clone()).or_insert(0) += weight;
        }
        folded.retain(|_, weight| *weight != 0);
        let verdict = model.judge(&folded);
        let at = format!(
            "seed {seed}, step {step}: {input:?}\n{:?} {}\n{}\n{:?}\n{verdict:?}",
            model.relation,
            model.key,
            model.setup(),
            model.rows
        );
        // The target has the columns in the order of the relation.
        let target = user.ingest_target(model.name()).unwrap_or_else(|e| {
            let original = user.last_original_error();
            panic!("{at}\n{e}: {original:?}")
        });
        let fields = target.schema().fields().iter();
        let names: Vec<_> = fields.map(|f| f.name().clone()).collect();
        let shown = model.select.columns.iter();
        assert_eq!(names, shown.map(|&c| model.column(c)).collect::<Vec<_>>());
        let rows: Vec<_> = input.iter().map(|(row, w)| (values(row), *w)).collect();
        let delta = [delta_for(&target, &rows)];

        let in_transaction = rng.below(3) == 0;
        if in_transaction {
            user.execute("BEGIN").unwrap();
        }
        let checked = user.check_zset(&delta);
        assert_eq!(
            stored(&db),
            model.rows,
            "{at}\ncheck_zset changed something"
        );
        let applied = user.apply_zset(&delta);
        assert_eq!(format!("{checked:?}"), format!("{applied:?}"), "{at}");
        if in_transaction {
            // An error leaves the transaction usable.
            user.execute("COMMIT")
                .unwrap_or_else(|e| panic!("{at}\n{e}"));
        }
        let allowed = !verdict.denied && !verdict.conflict && !verdict.rejected;
        let outcome = match &applied {
            Ok(counts) => {
                assert!(allowed, "{at}\napplied");
                let sum = |sign: i64| -> i64 { folded.values().map(|w| (w * sign).max(0)).sum() };
                assert_eq!((counts.inserted + counts.updated) as i64, sum(1), "{at}");
                assert_eq!((counts.deleted + counts.updated) as i64, sum(-1), "{at}");
                model.rows = verdict.rows;
                0
            }
            Err(Error::AccessDenied { relation, .. }) => {
                assert!(verdict.denied, "{at}\n{applied:?}");
                assert_eq!(relation.as_deref(), Some(model.name()));
                1
            }
            Err(Error::IngestConflict { .. }) => {
                assert!(verdict.conflict, "{at}\n{applied:?}");
                2
            }
            Err(Error::IngestRejected { .. }) => {
                assert!(verdict.rejected, "{at}\n{applied:?}");
                3
            }
            Err(error) => panic!("{at}\n{error:?}: {:?}", user.last_original_error()),
        };
        outcomes[outcome] += 1;
        model.rows.sort();
        assert_eq!(stored(&db), model.rows, "{at}\n{applied:?}");
    }
    outcomes
}

/// `FDB_PERMISSION_ZSETS` sets the number of deltas and `FDB_PERMISSION_SEED` the first seed.
#[test]
fn random_deltas_agree_with_a_model_that_checks_each_row() {
    const STEPS: u64 = 60;
    let from_env =
        |name: &str, default: u64| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let worlds = from_env("FDB_PERMISSION_ZSETS", 6_000).div_ceil(STEPS);
    let first = from_env("FDB_PERMISSION_SEED", 1);
    let next = std::sync::atomic::AtomicU64::new(first);
    let mut total = [0; 4];
    std::thread::scope(|scope| {
        let run = || {
            let mut sum = [0; 4];
            loop {
                let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if seed >= first + worlds {
                    return sum;
                }
                let found = compare_with_model(seed, STEPS as usize);
                (0..4).for_each(|i| sum[i] += found[i]);
            }
        };
        let threads: Vec<_> = (0..4).map(|_| scope.spawn(run)).collect();
        for thread in threads {
            let sum = thread.join().unwrap();
            (0..4).for_each(|i| total[i] += sum[i]);
        }
    });
    println!(
        "seeds {first} to {}: applied, denied, conflict, rejected {total:?}",
        first + worlds - 1
    );
    let all: usize = total.iter().sum();
    assert_eq!(all as u64, worlds * STEPS);
    assert!(total[0] * 8 > all && total[1] * 8 > all, "{total:?}");
    assert!(total[2] * 40 > all && total[3] * 200 > all, "{total:?}");
}

#[test]
fn zset_rows_and_ingest_target_is_valid_match_arrow_zset() {
    let db = TestDb::new("zset_rows_and_validity");
    db.sql(EXAMPLE);
    db.sql(
        "CREATE TABLE kv (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, code BIGINT);
         CREATE UNIQUE INDEX kv_code ON kv (code);
         INSERT INTO kv VALUES (1, 'one', 10), (2, 'two', 20);
         CREATE USER other_user;
         CREATE VIEW tasks_v AS SELECT space, id, title, done FROM tasks WHERE space = 1;
         GRANT SELECT, UPDATE (done) ON tasks_v TO reports;",
    );

    // 1. `IngestTarget::is_valid` and `SqlSession::is_ingest_target_valid` across DBs,
    //    users, unrelated rights, own rights, schema changes, and indexes.
    let other_db = TestDb::new("zset_rows_other_db");
    other_db.sql(EXAMPLE);
    other_db.sql(
        "CREATE TABLE kv (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, code BIGINT);
         CREATE UNIQUE INDEX kv_code ON kv (code);",
    );

    let host_kv = db.ingest_target("kv").unwrap();
    assert!(host_kv.is_valid(&db));
    assert!(!host_kv.is_valid(&other_db));

    let mut host_s = session(&db, None);
    assert!(host_s.is_ingest_target_valid(&host_kv));

    let mut rep_s = session(&db, Some("reports"));
    let rep_tasks = rep_s.ingest_target("tasks").unwrap();
    assert!(rep_tasks.is_valid(&db));
    assert!(!rep_tasks.is_valid(&other_db));
    assert!(rep_s.is_ingest_target_valid(&rep_tasks));
    // Host target is rejected for a user session, and user target is rejected for host/other user.
    assert!(!rep_s.is_ingest_target_valid(&host_kv));
    assert!(!host_s.is_ingest_target_valid(&rep_tasks));
    let tasks_app_s = session(&db, Some("tasks_app"));
    assert!(!tasks_app_s.is_ingest_target_valid(&rep_tasks));

    // Changing another user's rights keeps `reports`'s target valid.
    db.sql("GRANT SELECT ON kv TO other_user");
    assert!(rep_tasks.is_valid(&db));
    assert!(rep_s.is_ingest_target_valid(&rep_tasks));

    // Changing `reports`'s own rights invalidates `rep_tasks`.
    db.sql("GRANT SELECT ON kv TO reports");
    assert!(!rep_tasks.is_valid(&db));
    assert!(!rep_s.is_ingest_target_valid(&rep_tasks));
    let rep_tasks = rep_s.ingest_target("tasks").unwrap();
    assert!(rep_s.is_ingest_target_valid(&rep_tasks));

    // 2. Host `OwnedTransaction::{check_zset_rows, apply_zset_rows}`: insert, update, delete,
    //    canceling duplicates (net 0), zero-weight entries, unique conflict, type/arity errors.
    let host_rows = vec![
        // Update id=1 in place
        (vec![int(1), text("one"), int(10)], -1),
        (vec![int(1), text("ONE"), int(10)], 1),
        // Delete id=2
        (vec![int(2), text("two"), int(20)], -1),
        // Insert id=3
        (vec![int(3), text("three"), int(30)], 1),
        // Duplicate insert+retract that cancel to weight 0
        (vec![int(99), text("cancel"), int(99)], 1),
        (vec![int(99), text("cancel"), int(99)], -1),
        // Explicit zero weight row (still validated!)
        (vec![int(100), text("zero"), Value::Null], 0),
    ];
    let mut txn = db.begin_owned_txn();
    let checked = txn
        .check_zset_rows(&[fdb::IngestRowsDelta {
            target: &host_kv,
            rows: &host_rows,
        }])
        .unwrap();
    assert_eq!(checked, counts(1, 1, 1));
    let applied = txn
        .apply_zset_rows(&[fdb::IngestRowsDelta {
            target: &host_kv,
            rows: &host_rows,
        }])
        .unwrap();
    assert_eq!(applied, counts(1, 1, 1));
    txn.commit().unwrap();
    assert_eq!(
        query(&db, "SELECT id, name, code FROM kv ORDER BY id"),
        vec![
            vec![int(1), text("ONE"), int(10)],
            vec![int(3), text("three"), int(30)],
        ]
    );

    // Unique conflict matches `apply_zset`:
    let conflict_rows = [(vec![int(4), text("dup"), int(30)], 1)];
    let arrow_err = host_s
        .check_zset(&[delta_for(&host_kv, &conflict_rows)])
        .unwrap_err();
    let slice_err = host_s
        .check_zset_rows(&[fdb::IngestRowsDelta {
            target: &host_kv,
            rows: &conflict_rows,
        }])
        .unwrap_err();
    assert_eq!(format!("{arrow_err:?}"), format!("{slice_err:?}"));

    // Validation errors on host table: wrong column count, NOT NULL, wrong type.
    assert!(matches!(
        host_s.check_zset_rows(&[fdb::IngestRowsDelta {
            target: &host_kv,
            rows: &[(vec![int(5), text("short")], 1)],
        }]),
        Err(Error::IngestRejected { .. })
    ));
    assert!(matches!(
        host_s.check_zset_rows(&[fdb::IngestRowsDelta {
            target: &host_kv,
            rows: &[(vec![int(5), Value::Null, int(50)], 1)],
        }]),
        Err(Error::NotNullViolation { column }) if column == "name"
    ));
    assert!(matches!(
        host_s.check_zset_rows(&[fdb::IngestRowsDelta {
            target: &host_kv,
            rows: &[(vec![int(5), int(123), int(50)], 1)],
        }]),
        Err(Error::TypeMismatch { column, .. }) if column == "name"
    ));

    // 3. User `SqlSession::{check_zset_rows, apply_zset_rows}`: identical rights & errors.
    let paint_false = task(1, 1, "Paint", false);
    let paint_true = task(1, 1, "Paint", true);
    let ok_delta = [(paint_false.clone(), -1), (paint_true.clone(), 1)];
    let rep_checked = rep_s
        .check_zset_rows(&[fdb::IngestRowsDelta {
            target: &rep_tasks,
            rows: &ok_delta,
        }])
        .unwrap();
    assert_eq!(rep_checked, counts(0, 1, 0));
    let rep_applied = rep_s
        .apply_zset_rows(&[fdb::IngestRowsDelta {
            target: &rep_tasks,
            rows: &ok_delta,
        }])
        .unwrap();
    assert_eq!(rep_applied, counts(0, 1, 0));
    // Hidden column `price` is preserved.
    assert_eq!(
        query(&db, "SELECT price, done FROM tasks WHERE id = 1"),
        vec![vec![int(50), Value::Bool(true)]]
    );

    // Denied actions, hidden rows, NOT NULL on shown column, wrong type, wrong width.
    let denied_update = [(paint_true.clone(), -1), (task(1, 1, "Other", true), 1)];
    assert_denied(
        rep_s.apply_zset_rows(&[fdb::IngestRowsDelta {
            target: &rep_tasks,
            rows: &denied_update,
        }]),
        "UPDATE",
        "tasks",
    );
    let hidden_edit = [
        (task(2, 3, "Gift", false), -1),
        (task(2, 3, "Gift", true), 1),
    ];
    let hidden_arrow = rep_s
        .check_zset(&[delta_for(&rep_tasks, &hidden_edit)])
        .unwrap_err();
    let hidden_rows = rep_s
        .check_zset_rows(&[fdb::IngestRowsDelta {
            target: &rep_tasks,
            rows: &hidden_edit,
        }])
        .unwrap_err();
    assert_eq!(format!("{hidden_arrow:?}"), format!("{hidden_rows:?}"));
    // Wrong column type on user target returns sanitized IngestRejected (not Withheld).
    assert!(matches!(
        rep_s.check_zset_rows(&[fdb::IngestRowsDelta {
            target: &rep_tasks,
            rows: &[(vec![int(1), int(1), int(999), Value::Bool(true)], 1)],
        }]),
        Err(Error::IngestRejected { relation, .. }) if relation == "tasks"
    ));

    // View target works through `apply_zset_rows`.
    let rep_view = rep_s.ingest_target("tasks_v").unwrap();
    let back_delta = [(paint_true, -1), (paint_false, 1)];
    assert_eq!(
        rep_s
            .apply_zset_rows(&[fdb::IngestRowsDelta {
                target: &rep_view,
                rows: &back_delta,
            }])
            .unwrap(),
        counts(0, 1, 0)
    );

    // 4. Schema/index changes invalidate cached target; `is_ingest_target_valid` reports false.
    db.sql("CREATE INDEX kv_name ON kv (name)");
    assert!(!host_kv.is_valid(&db));
    assert!(!host_s.is_ingest_target_valid(&host_kv));
    assert!(matches!(
        host_s.apply_zset_rows(&[fdb::IngestRowsDelta {
            target: &host_kv,
            rows: &[],
        }]),
        Err(Error::IngestTargetInvalid(_))
    ));

    // 5. `StatementKind::Write`, `CancelToken`, and `last_original_error` clearing.
    rep_s.set_allowed(&[fdb::StatementKind::Query]);
    assert!(matches!(
        rep_s.apply_zset_rows(&[]),
        Err(Error::StatementNotAllowed(fdb::StatementKind::Write))
    ));
    assert!(matches!(
        rep_s.check_zset_rows(&[]),
        Err(Error::StatementNotAllowed(fdb::StatementKind::Write))
    ));
    rep_s.set_allowed(&[fdb::StatementKind::Write]);
    let _ = rep_s.execute("SELECT * FROM members");
    assert!(rep_s.last_original_error().is_some());
    rep_s.check_zset_rows(&[]).unwrap();
    assert!(rep_s.last_original_error().is_none());

    // 6. `IngestConfig::max_rows_per_txn` is enforced identically.
    let limited = TestDb::with_config(
        "zset_rows_limit",
        fdb::DbConfig {
            ingest: fdb::IngestConfig {
                max_rows_per_txn: 2,
            },
            ..Default::default()
        },
    );
    limited.sql("CREATE TABLE lim (id BIGINT PRIMARY KEY)");
    let lim_target = limited.ingest_target("lim").unwrap();
    let mut lim_s = session(&limited, None);
    assert!(matches!(
        lim_s.apply_zset_rows(&[fdb::IngestRowsDelta {
            target: &lim_target,
            rows: &[(vec![int(1)], 1), (vec![int(2)], 1), (vec![int(3)], 1)],
        }]),
        Err(Error::IngestRejected { .. })
    ));
}
