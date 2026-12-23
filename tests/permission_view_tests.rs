//! Views that users create: with whose rights they run, and what a change of rights does to them.

mod support;

use std::sync::Arc;
use std::sync::mpsc::channel;
use std::time::Duration;

use fdb::{
    CdcReadEvent, Error, IngestCounts, Result, SqlResult, SqlSession, Value, ViewRefreshMode,
};
use support::*;

/// `app` reads some columns and rows of `items` and may create views. `reader` has no rights yet.
const SCHEMA: &str = "
    CREATE TABLE items (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, title VARCHAR NOT NULL,
        price BIGINT NOT NULL DEFAULT 5, secret VARCHAR);
    INSERT INTO items VALUES (1, 1, 'Paint', 50, 'x'), (2, 1, 'Sweep', 10, 'y'),
        (3, 2, 'Gift', 777, 'z');
    CREATE USER app;
    CREATE USER reader;
    GRANT CREATE VIEW ON DATABASE TO app;
    GRANT SELECT (id, space, title, price) ON items TO app WHERE space = 1;";

fn session(db: &TestDb, user: &str) -> SqlSession {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(Some(user)).unwrap();
    session
}

fn run(db: &TestDb, user: &str, sql: &str) {
    let result = session(db, user).execute(sql);
    result.unwrap_or_else(|e| panic!("{user}: {sql}: {e}"));
}

fn lines(result: Result<SqlResult>) -> Result<Vec<String>> {
    let SqlResult::Query { rows, .. } = result? else {
        panic!("no query")
    };
    let line = |row: &Vec<Value>| {
        let row: Vec<_> = row.iter().map(fdb::sql::types::format_value).collect();
        row.join("|")
    };
    Ok(rows.iter().map(line).collect())
}

fn read(db: &TestDb, user: &str, sql: &str) -> Vec<String> {
    lines(session(db, user).execute(sql)).unwrap_or_else(|e| panic!("{user}: {sql}: {e}"))
}

fn host(db: &TestDb, sql: &str) -> Result<Vec<String>> {
    lines(SqlSession::new(Arc::clone(db)).execute(sql))
}

fn error(db: &TestDb, user: &str, sql: &str) -> Error {
    match session(db, user).execute(sql) {
        Err(error) => error,
        Ok(result) => panic!("{user}: {sql}: {result:?}"),
    }
}

#[track_caller]
fn assert_changed<T: std::fmt::Debug>(result: Result<T>, view: &str) {
    match result {
        Err(Error::RightsChanged(what)) => assert_eq!(what, format!("view '{view}'")),
        other => panic!("{other:?}"),
    }
}

#[track_caller]
fn assert_denied<T: std::fmt::Debug>(result: Result<T>, action: &str) {
    match result {
        Err(Error::AccessDenied { action: found, .. }) => assert_eq!(found, action),
        other => panic!("{other:?}"),
    }
}

fn exists(db: &TestDb, view: &str) -> bool {
    db.get_view(view).is_some()
}

fn push(
    db: &TestDb,
    user: Option<&str>,
    relation: &str,
    rows: &[(Vec<Value>, i64)],
) -> Result<IngestCounts> {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(user).unwrap();
    let delta = [delta_for(&session.ingest_target(relation)?, rows)];
    let checked = session.check_zset(&delta);
    let applied = session.apply_zset(&delta);
    assert_eq!(format!("{checked:?}"), format!("{applied:?}"));
    applied
}

#[test]
fn a_view_shows_what_its_creator_reads() {
    let mut db = TestDb::new("view_creator");
    db.sql(SCHEMA);
    for sql in [
        "CREATE VIEW v AS SELECT * FROM items",
        "CREATE VIEW nested AS SELECT id, title FROM v WHERE price > 20",
        "CREATE MATERIALIZED VIEW m AS SELECT * FROM items",
        "CREATE MATERIALIZED VIEW total AS SELECT COUNT(*) AS n, SUM(price) AS p FROM m",
        "CREATE MATERIALIZED VIEW lazy REFRESH ASYNC AS SELECT space, COUNT(*) AS n FROM m
            GROUP BY space",
    ] {
        run(&db, "app", sql);
    }
    // The views of the host read everything.
    db.sql("CREATE VIEW all_items AS SELECT id FROM items");
    db.sql(
        "GRANT SELECT ON v TO reader; GRANT SELECT ON nested TO reader;
         GRANT SELECT ON total TO reader; GRANT SELECT ON lazy TO reader;
         GRANT SELECT (id, title) ON m TO reader WHERE price > 20;
         GRANT SELECT ON all_items TO reader",
    );
    for round in 0..2 {
        let v = ["1|1|Paint|50", "2|1|Sweep|10"];
        for user in ["app", "reader"] {
            assert_eq!(read(&db, user, "SELECT * FROM v ORDER BY id"), v);
            assert_eq!(read(&db, user, "SELECT * FROM nested"), ["1|Paint"]);
            assert_eq!(read(&db, user, "SELECT * FROM total"), ["2|60"]);
        }
        assert_eq!(host(&db, "SELECT * FROM v ORDER BY id").unwrap(), v);
        assert_eq!(host(&db, "SELECT * FROM m ORDER BY id").unwrap(), v);
        // Its own right limits the reader further.
        assert_eq!(read(&db, "reader", "SELECT * FROM m"), ["1|Paint"]);
        assert_eq!(
            read(&db, "reader", "SELECT COUNT(*) FROM all_items"),
            [if round == 0 { "3" } else { "4" }]
        );
        assert!(matches!(
            error(&db, "reader", "SELECT * FROM items"),
            Error::TableNotFound(_)
        ));
        let now = db.latest_commit_ts();
        assert!(db.wait_for_view_commit_ts("lazy", now, None).unwrap());
        assert_eq!(read(&db, "reader", "SELECT * FROM lazy"), ["1|2"]);
        // A hidden row does not reach the views, also not after a restart.
        if round == 0 {
            db.sql("INSERT INTO items VALUES (4, 2, 'Hidden', 1, NULL)");
        }
        db.reopen();
    }
}

#[test]
fn creating_and_dropping_views_needs_the_rights() {
    let db = TestDb::new("view_ddl");
    db.sql(SCHEMA);
    db.sql("CREATE VIEW h AS SELECT id FROM items; CREATE TABLE hidden (a BIGINT)");
    for kind in ["VIEW", "MATERIALIZED VIEW"] {
        let create = |name: &str, query: &str| format!("CREATE {kind} {name} AS {query}");
        let drop = format!("DROP {kind}");
        let sql = create("x", "SELECT 1 AS a");
        assert_denied(session(&db, "reader").execute(&sql), "CREATE VIEW");
        // Without telling whether the relation exists.
        let sql = create("x", "SELECT * FROM hidden");
        assert_denied(session(&db, "reader").execute(&sql), "CREATE VIEW");
        for query in ["SELECT a FROM hidden", "SELECT id FROM h"] {
            let failed = error(&db, "app", &create("x", query));
            assert!(matches!(failed, Error::TableNotFound(_)), "{failed:?}");
        }
        let failed = error(&db, "app", &create("x", "SELECT secret FROM items")).to_string();
        assert!(failed.contains("unknown column 'secret'"), "{failed}");

        run(&db, "app", &create("mine", "SELECT id FROM items"));
        let missing = |user, name: &str| {
            run(&db, user, &format!("{drop} IF EXISTS {name}"));
            error(&db, user, &format!("{drop} {name}")).to_string()
        };
        assert_eq!(
            missing("reader", "mine").replace("mine", "nothing"),
            missing("reader", "nothing")
        );
        // The same for a relation of another kind.
        assert_eq!(
            missing("reader", "hidden").replace("hidden", "nothing"),
            missing("reader", "nothing")
        );
        db.sql("GRANT SELECT ON mine TO reader");
        for sql in [format!("{drop} mine"), format!("{drop} IF EXISTS mine")] {
            assert_denied(session(&db, "reader").execute(&sql), &drop);
            // The right to create views is not the right to drop those of others.
            db.sql("GRANT CREATE VIEW ON DATABASE TO reader");
            assert_denied(session(&db, "reader").execute(&sql), &drop);
            db.sql("REVOKE CREATE VIEW ON DATABASE FROM reader");
        }

        // Dependent views are named only to those who read them.
        db.sql(&create("above", "SELECT id FROM mine"));
        let failed = error(&db, "app", &format!("{drop} mine")).to_string();
        assert!(
            failed.contains("other views read it") && !failed.contains("above"),
            "{failed}"
        );
        db.sql("GRANT SELECT ON above TO app");
        let failed = error(&db, "app", &format!("{drop} mine")).to_string();
        assert!(failed.contains("above"), "{failed}");
        db.sql(&format!("{drop} above"));
        run(&db, "app", &format!("{drop} mine"));
        assert!(host(&db, "SELECT * FROM mine").is_err());
    }
    for sql in [
        "ALTER MATERIALIZED VIEW h SET (ttl_secs = 1)",
        "CREATE TRIGGER g INSTEAD OF DELETE ON h FOR EACH ROW BEGIN DELETE FROM items; END",
        "ALTER TABLE hidden ENABLE CDC",
    ] {
        assert!(matches!(
            error(&db, "app", sql),
            Error::AccessDenied { relation: None, .. }
        ));
    }
    // The reason why a view cannot be maintained does not contain the condition of the right.
    db.sql("REVOKE SELECT ON items FROM app");
    db.sql("GRANT SELECT ON items TO app WHERE space = 1 AND title <> 'Confidential'");
    let sql = "CREATE MATERIALIZED VIEW x AS SELECT id FROM items ORDER BY id";
    let failed = error(&db, "app", sql);
    assert!(
        matches!(&failed, Error::ViewNotIncremental(_)),
        "{failed:?}"
    );
    let sql = "CREATE MATERIALIZED VIEW x AS WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL
        SELECT r.n + 1 FROM r JOIN (SELECT id FROM items LIMIT 3) i ON i.id = r.n
        WHERE EXISTS (SELECT 1 FROM items j JOIN r q ON q.n = j.id)) SELECT * FROM r";
    let failed = error(&db, "app", sql).to_string();
    assert!(!failed.contains("Confidential"), "{failed}");
}

#[test]
fn an_ordinary_view_follows_the_rights_of_its_creator() {
    let mut db = TestDb::new("view_ordinary");
    db.sql(SCHEMA);
    run(
        &db,
        "app",
        "CREATE VIEW v AS SELECT id, price FROM items WHERE price > 0",
    );
    run(&db, "app", "CREATE VIEW top AS SELECT id FROM v");
    db.sql(
        "CREATE VIEW hosts AS SELECT id FROM top; GRANT SELECT ON hosts TO reader;
         GRANT SELECT ON v TO reader; CREATE VIEW other AS SELECT id FROM items",
    );
    let count = |db: &TestDb| host(db, "SELECT COUNT(*) FROM hosts");
    assert_eq!(count(&db).unwrap(), ["2"]);

    // Another condition changes what the views show at the next use.
    db.sql("GRANT SELECT (id, price) ON items TO app WHERE space = 2");
    assert_eq!(count(&db).unwrap(), ["1"]);
    assert_eq!(read(&db, "reader", "SELECT * FROM v"), ["3|777"]);

    let mut prepared = SqlSession::new(Arc::clone(&db));
    let stale = prepared.prepare("SELECT * FROM hosts").unwrap();
    let independent = prepared.prepare("SELECT * FROM other").unwrap();
    for change in [
        "GRANT SELECT (id) ON items TO app",
        "REVOKE SELECT ON items FROM app",
    ] {
        db.sql(change);
        for _ in 0..2 {
            assert_changed(host(&db, "SELECT * FROM v"), "v");
            assert_changed(host(&db, "SELECT * FROM hosts"), "top");
            // The user does not learn the names below the view that it reads.
            assert_changed(
                session(&db, "reader").execute("SELECT * FROM hosts"),
                "hosts",
            );
            assert_changed(session(&db, "reader").execute("SELECT * FROM v"), "v");
            assert_changed(session(&db, "app").execute("SELECT * FROM v"), "v");
            assert_changed(db.ingest_target("v"), "v");
            // The view is there and can be opened, described and dropped.
            db.reopen_with(&mut prepared);
        }
    }
    drop((stale, independent));
    db.sql("GRANT SELECT (id, price) ON items TO app");
    assert_eq!(count(&db).unwrap(), ["3"]);
    run(&db, "app", "DROP VIEW IF EXISTS nothing");
}

/// A reopen while a session exists needs the session to end first.
trait Reopen {
    fn reopen_with(&mut self, session: &mut SqlSession);
}

impl Reopen for TestDb {
    fn reopen_with(&mut self, session: &mut SqlSession) {
        let other = TestDb::new("view_placeholder");
        *session = SqlSession::new(Arc::clone(&other));
        self.reopen();
        *session = SqlSession::new(Arc::clone(self));
        drop(other);
    }
}

#[test]
fn statements_and_streams_of_the_host_end_with_the_rights_of_a_creator() {
    let db = TestDb::new("view_prepared");
    db.sql(SCHEMA);
    run(&db, "app", "CREATE VIEW v AS SELECT id FROM items");
    db.sql("CREATE VIEW above AS SELECT id FROM v; CREATE VIEW other AS SELECT id FROM items");
    let mut session = SqlSession::new(Arc::clone(&db));
    let uses = session.prepare("SELECT * FROM above").unwrap();
    let not = session.prepare("SELECT * FROM other").unwrap();
    let write = session
        .prepare("UPDATE above SET id = id WHERE id = 1")
        .unwrap();
    session.execute_prepared(&uses, &[]).unwrap();
    let reading = SqlSession::new(Arc::clone(&db));
    let mut stream = reading.execute_stream("SELECT * FROM above").unwrap();
    let mut other = reading.execute_stream("SELECT * FROM other").unwrap();
    db.sql("REVOKE SELECT ON items FROM app");
    assert!(matches!(
        stream.next().unwrap(),
        Err(Error::RightsChanged(_))
    ));
    for statement in [&uses, &write] {
        let failed = session.execute_prepared(statement, &[]);
        assert!(matches!(failed, Err(Error::RightsChanged(_))), "{failed:?}");
    }
    // Views of the host do not depend on rights.
    assert!(other.next().unwrap().is_ok());
    session.execute_prepared(&not, &[]).unwrap();
}

/// Every kind of change of what `app` reads.
const REVOCATIONS: &[&str] = &[
    "REVOKE SELECT ON items FROM app",
    "GRANT SELECT (id, space) ON items TO app WHERE space = 1",
    "GRANT SELECT (id, space, title, price) ON items TO app WHERE space = 2",
    "GRANT SELECT (id, space, title, price) ON items TO app",
    "GRANT SELECT ON items TO app WHERE space = 1",
    "DROP USER app",
];

#[test]
fn a_changed_right_drops_the_materialized_views_built_with_it() {
    for (i, change) in REVOCATIONS.iter().enumerate() {
        for mode in ["", " REFRESH ASYNC", " IN MEMORY"] {
            let mut db = TestDb::new(&format!("view_revoke_{i}_{}", mode.len()));
            db.sql(SCHEMA);
            run(
                &db,
                "app",
                &format!("CREATE MATERIALIZED VIEW m{mode} AS SELECT id, title FROM items"),
            );
            // The views above it belong to the host. Before `DROP USER` there must be none.
            let mut names = vec!["m"];
            if !change.starts_with("DROP") {
                db.sql(&format!(
                    "CREATE MATERIALIZED VIEW above{mode} AS SELECT COUNT(*) AS n FROM m;
                     CREATE MATERIALIZED VIEW highest{mode} AS SELECT n FROM above;
                     GRANT SELECT ON above TO reader"
                ));
                names.extend(["above", "highest"]);
            }
            db.sql("CREATE MATERIALIZED VIEW other AS SELECT id FROM items");
            // These change nothing that the view was built with.
            db.sql(
                "GRANT SELECT (id, space, title, price) ON items TO app WHERE space = 1;
                 GRANT INSERT, DELETE ON items TO app; GRANT SELECT ON other TO app;
                 GRANT SELECT ON items TO reader; REVOKE CREATE VIEW ON DATABASE FROM app",
            );
            let views: Vec<_> = names
                .iter()
                .map(|name| db.get_view(name).unwrap())
                .collect();
            let mut session = SqlSession::new(Arc::clone(&db));
            let prepared: Vec<_> = names
                .iter()
                .map(|name| session.prepare(&format!("SELECT * FROM {name}")).unwrap())
                .collect();
            let reading = SqlSession::new(Arc::clone(&db));
            let mut streams: Vec<_> = (prepared.iter())
                .map(|statement| reading.execute_prepared_stream(statement, &[]).unwrap())
                .collect();
            let mut readers: Vec<_> = (names.iter())
                .map(|name| db.open_view_cdc_reader(name).unwrap())
                .collect();
            // Queued for the readers, but not read before the change.
            db.sql("INSERT INTO items VALUES (9, 1, 'New', 1, NULL)");
            let now = db.latest_commit_ts();
            for name in &names {
                assert!(db.wait_for_view_commit_ts(name, now, None).unwrap());
            }
            db.sql(change);
            for (i, name) in names.iter().enumerate() {
                let what = format!("{change}{mode}: {name}");
                assert!(!exists(&db, name), "{what}");
                assert_changed(views[i].snapshot_output().map(|_| ()), name);
                assert_changed(views[i].materialize_rows(), name);
                assert_changed(views[i].wait_for_commit_ts(now, None), name);
                for _ in 0..2 {
                    assert_changed(readers[i].next_batch().map(|_| ()), name);
                    let timeout = Some(Duration::from_secs(60));
                    assert_changed(readers[i].next_batch_blocking(timeout).map(|_| ()), name);
                }
                assert_changed(streams[i].next().unwrap().map(|_| ()), name);
                assert_changed(session.execute_prepared(&prepared[i], &[]), name);
            }
            drop((streams, readers, views));
            assert_eq!(host(&db, "SELECT COUNT(*) FROM other").unwrap(), ["4"]);
            assert!(!format!("{:?}", host(&db, "SHOW GRANTS")).contains("above"));
            drop((session, reading));
            db.reopen();
            assert!(exists(&db, "other") && names.iter().all(|name| !exists(&db, name)));
            // The names are free.
            db.sql("CREATE MATERIALIZED VIEW m AS SELECT id FROM items");
            db.sql("CREATE TABLE highest (a BIGINT)");
        }
    }
}

#[test]
fn a_right_to_a_view_can_be_what_another_view_was_built_with() {
    let mut db = TestDb::new("view_chain");
    db.sql(SCHEMA);
    db.sql(
        "CREATE MATERIALIZED VIEW base AS SELECT id, price FROM items;
         GRANT SELECT ON base TO app WHERE price < 100",
    );
    run(
        &db,
        "app",
        "CREATE MATERIALIZED VIEW m AS SELECT id FROM base",
    );
    run(
        &db,
        "app",
        "CREATE MATERIALIZED VIEW joined AS SELECT m.id FROM m JOIN items ON m.id = items.id",
    );
    // The right to the view is only bound while the database opens.
    for _ in 0..2 {
        db.reopen();
        assert_eq!(host(&db, "SELECT COUNT(*) FROM joined").unwrap(), ["2"]);
    }
    db.sql("GRANT SELECT ON base TO app WHERE price < 20");
    assert!(exists(&db, "base") && !exists(&db, "m") && !exists(&db, "joined"));
}

#[test]
fn a_changed_right_ends_the_slots_of_a_view() {
    for (i, mode) in [ViewRefreshMode::Sync, ViewRefreshMode::Async]
        .into_iter()
        .enumerate()
    {
        let mut db = TestDb::new(&format!("view_slots_{i}"));
        db.sql(SCHEMA);
        let refresh = ["SYNC", "ASYNC"][i];
        assert_eq!(i == 1, mode == ViewRefreshMode::Async);
        run(
            &db,
            "app",
            &format!("CREATE MATERIALIZED VIEW m REFRESH {refresh} AS SELECT id, title FROM items"),
        );
        db.sql(&format!(
            "CREATE MATERIALIZED VIEW above REFRESH {refresh} AS SELECT COUNT(*) AS n FROM m;
             CREATE MATERIALIZED VIEW other AS SELECT id FROM items"
        ));
        for name in ["m", "above", "other"] {
            let slot = format!("slot_{name}");
            let (created, snapshot) = db.create_view_cdc_slot_with_snapshot(&slot, name).unwrap();
            snapshot.scan(|_| Ok(())).unwrap();
            db.complete_cdc_bootstrap(&slot, created.generation)
                .unwrap();
        }
        let (unread, snapshot) = db
            .create_view_cdc_slot_with_snapshot("bootstrap", "m")
            .unwrap();
        let mut waiting = db.open_cdc_slot("slot_m").unwrap();
        let mut late = db.open_cdc_slot("slot_above").unwrap();
        db.sql("INSERT INTO items VALUES (9, 1, 'New', 1, NULL)");
        loop {
            let timeout = Some(Duration::from_secs(60));
            let event = waiting.next_event_blocking(timeout).unwrap().unwrap();
            if let CdcReadEvent::Batch(_) = event {
                break;
            }
        }
        let (send, received) = channel();
        let thread = std::thread::spawn(move || {
            // Until the change, there is only progress.
            loop {
                match waiting.next_event_blocking(Some(Duration::from_secs(60))) {
                    Ok(Some(CdcReadEvent::Progress { .. })) => {}
                    other => return send.send((other.map(|_| ()), waiting.ack(1))).unwrap(),
                }
            }
        });
        std::thread::sleep(Duration::from_millis(50));
        db.sql("REVOKE SELECT ON items FROM app");
        let (read, acked) = received.recv_timeout(Duration::from_secs(60)).unwrap();
        thread.join().unwrap();
        assert_changed(read, "m");
        assert_changed(acked, "m");
        assert_changed(late.next_event().map(|_| ()), "above");
        assert_changed(snapshot.scan(|_| Ok(())).map(|_| ()), "m");
        let slots = |db: &TestDb| -> Vec<_> {
            let slots = db.list_cdc_slots().into_iter();
            slots.map(|slot| slot.name).collect()
        };
        assert_eq!(slots(&db), ["slot_other"]);
        assert!(!exists(&db, "m") && !exists(&db, "above"));
        assert!(matches!(
            db.create_view_cdc_slot("again", "m", 0, None),
            Err(Error::CdcInvalidSubscription(_))
        ));
        drop((unread, late));
        db.reopen();
        assert_eq!(slots(&db), ["slot_other"]);
        db.sql("INSERT INTO items VALUES (10, 1, 'More', 1, NULL)");
        let mut other = db.open_cdc_slot("slot_other").unwrap();
        assert!(
            other
                .next_event_blocking(Some(Duration::from_secs(60)))
                .unwrap()
                .is_some()
        );
    }
}

fn item(id: i64, title: &str) -> Vec<Value> {
    vec![int(id), int(1), text(title)]
}

#[test]
fn a_write_through_a_view_has_the_rights_of_every_creator() {
    let db = TestDb::new("view_writes");
    db.sql(SCHEMA);
    run(
        &db,
        "app",
        "CREATE VIEW v AS SELECT id, space, title FROM items",
    );
    run(
        &db,
        "app",
        "CREATE MATERIALIZED VIEW m AS SELECT id, space, title FROM items",
    );
    // Neither the right to the view nor the rights of the host replace those of the creator.
    db.sql(
        "CREATE VIEW hosts AS SELECT id, space, title FROM v;
         GRANT SELECT, INSERT, UPDATE, DELETE ON v TO reader;
         GRANT SELECT, INSERT, UPDATE, DELETE ON m TO reader;
         GRANT SELECT, INSERT, UPDATE, DELETE ON hosts TO reader",
    );
    let new = [(item(5, "New"), 1)];
    let renamed = [(item(1, "Paint"), -1), (item(1, "Other"), 1)];
    let gone = [(item(2, "Sweep"), -1)];
    let mut outside = item(6, "Outside");
    outside[1] = int(2);
    let every = [
        ("v", None),
        ("v", Some("reader")),
        ("v", Some("app")),
        ("m", None),
        ("m", Some("reader")),
        ("hosts", None),
        ("hosts", Some("reader")),
    ];
    for (relation, user) in every {
        assert_denied(push(&db, user, relation, &new), "INSERT");
        assert_denied(push(&db, user, relation, &renamed), "UPDATE");
        assert_denied(push(&db, user, relation, &gone), "DELETE");
    }
    let mut sql = SqlSession::new(Arc::clone(&db));
    for (statement, action) in [
        ("INSERT INTO hosts VALUES (5, 1, 'New')", "INSERT"),
        (
            "INSERT INTO hosts SELECT id + 10, 1, title FROM items",
            "INSERT",
        ),
        ("UPDATE hosts SET title = 'Other' WHERE id = 1", "UPDATE"),
        ("DELETE FROM v WHERE id = 2", "DELETE"),
    ] {
        assert_denied(sql.execute(statement), action);
    }
    assert_eq!(host(&db, "SELECT COUNT(*) FROM items").unwrap(), ["3"]);

    db.sql(
        "GRANT INSERT (id, space, title), UPDATE (title) ON items TO app WHERE title <> 'No';
         GRANT DELETE ON items TO app WHERE id > 100",
    );
    // The view was not built with these, so it stays.
    assert!(exists(&db, "m"));
    let undo = "DELETE FROM items WHERE id > 3; UPDATE items SET title = 'Paint' WHERE id = 1;";
    for (relation, user) in every {
        assert_eq!(
            push(&db, user, relation, &new).unwrap().inserted,
            1,
            "{relation}"
        );
        assert_eq!(push(&db, user, relation, &renamed).unwrap().updated, 1);
        assert_denied(push(&db, user, relation, &gone), "DELETE");
        assert_denied(push(&db, user, relation, &[(item(7, "No"), 1)]), "INSERT");
        // The creator could not read this row.
        assert_denied(push(&db, user, relation, &[(outside.clone(), 1)]), "INSERT");
        let moved = [(item(1, "Other"), -1), (outside.clone(), 1)];
        assert!(push(&db, user, relation, &moved).is_err());
        assert_eq!(
            host(&db, "SELECT price FROM items WHERE id = 5").unwrap(),
            ["5"]
        );
        db.sql(undo);
    }
    sql.execute("INSERT INTO hosts VALUES (5, 1, 'New')")
        .unwrap();
    sql.execute("UPDATE hosts SET title = 'Other'").unwrap();
    // A row that the creator does not read is not there.
    assert_eq!(
        host(&db, "SELECT title FROM items WHERE id = 3").unwrap(),
        ["Gift"]
    );
    for (statement, action) in [
        ("INSERT INTO hosts VALUES (6, 2, 'Outside')", "INSERT"),
        ("INSERT INTO v VALUES (6, 1, 'No')", "INSERT"),
        ("UPDATE v SET title = 'No' WHERE id = 1", "UPDATE"),
        ("UPDATE v SET space = 2 WHERE id = 1", "UPDATE"),
        ("DELETE FROM hosts", "DELETE"),
    ] {
        assert_denied(sql.execute(statement), action);
    }
    db.sql(undo);

    // A target is stale once the rights of a creator can be others.
    for relation in ["v", "m", "hosts"] {
        let target = db.ingest_target(relation).unwrap();
        db.sql("GRANT INSERT (id) ON items TO app; GRANT INSERT ON items TO app");
        assert!(is_stale(db.apply(&[delta_for(&target, &new)])));
    }
    // Together with a table without limits.
    db.sql("CREATE TABLE items2 (id BIGINT PRIMARY KEY)");
    let both = [
        delta(&db, "v", &new),
        delta(&db, "items2", &[(vec![int(1)], 1)]),
    ];
    assert_eq!(db.apply(&both).unwrap().inserted, 2);
}

#[test]
fn a_trigger_runs_without_the_limits_of_a_creator() {
    let db = TestDb::new("view_trigger");
    db.sql(SCHEMA);
    db.sql("CREATE TABLE log (id BIGINT)");
    run(&db, "app", "CREATE VIEW v AS SELECT id, title FROM items");
    db.sql(
        "CREATE TRIGGER g INSTEAD OF INSERT ON v FOR EACH ROW BEGIN
            INSERT INTO log VALUES (NEW.id);
            INSERT INTO items (id, space, title) VALUES (NEW.id, 2, NEW.title); END;
         INSERT INTO v VALUES (8, 'Eight')",
    );
    assert_eq!(host(&db, "SELECT id FROM log").unwrap(), ["8"]);
    assert_eq!(
        host(&db, "SELECT space FROM items WHERE id = 8").unwrap(),
        ["2"]
    );
    // The other events still have the limits.
    let mut sql = SqlSession::new(Arc::clone(&db));
    assert_denied(sql.execute("DELETE FROM v"), "DELETE");
}

#[test]
fn dropping_a_user_drops_its_views_unless_somebody_else_uses_them() {
    let mut db = TestDb::new("view_drop_user");
    db.sql(SCHEMA);
    db.sql("GRANT CREATE VIEW ON DATABASE TO reader");
    for sql in [
        "CREATE VIEW v AS SELECT id FROM items",
        "CREATE VIEW nested AS SELECT id FROM v",
        "CREATE MATERIALIZED VIEW m AS SELECT id FROM items",
        "CREATE MATERIALIZED VIEW above AS SELECT COUNT(*) AS n FROM m",
    ] {
        run(&db, "app", sql);
    }
    db.sql("GRANT SELECT ON nested TO reader; GRANT SELECT ON m TO reader");
    let state = |db: &TestDb| {
        let grants = host(db, "SHOW GRANTS").unwrap();
        (grants, host(db, "SHOW TABLES").unwrap(), db.list_views())
    };
    let views = [
        ("VIEW", "CREATE VIEW x AS SELECT id FROM nested", "nested"),
        (
            "MATERIALIZED VIEW",
            "CREATE MATERIALIZED VIEW x AS SELECT id FROM m",
            "m",
        ),
    ];
    for (kind, create, used) in views {
        for creator in [None, Some("reader")] {
            match creator {
                None => db.sql(create),
                Some(user) => run(&db, user, create),
            }
            let before = state(&db);
            let change = ["GRANT SELECT ON items TO reader", "DROP USER app"];
            let failed = db.change_rights(&change).unwrap_err().to_string();
            assert!(
                failed.contains("'x'") && failed.contains(&format!("'{used}'")),
                "{failed}"
            );
            assert_eq!(state(&db), before);
            assert_eq!(read(&db, "app", "SELECT COUNT(*) FROM nested"), ["2"]);
            assert_eq!(read(&db, "app", "SELECT * FROM above"), ["2"]);
            db.sql(&format!("DROP {kind} x"));
        }
    }
    // Both users at once: nobody else is left.
    run(&db, "reader", views[0].1);
    db.change_rights(&["DROP USER app", "DROP USER reader", "CREATE USER app"])
        .unwrap();
    for _ in 0..2 {
        assert!(db.list_views().is_empty());
        for view in ["v", "nested", "x", "m", "above"] {
            assert!(host(&db, &format!("SELECT * FROM {view}")).is_err());
        }
        assert!(host(&db, "SHOW GRANTS").unwrap().is_empty());
        assert_eq!(host(&db, "SELECT COUNT(*) FROM items").unwrap(), ["3"]);
        db.reopen();
    }
    // The new user of the same name got nothing.
    assert!(matches!(
        error(&db, "app", "SELECT * FROM items"),
        Error::TableNotFound(_)
    ));
}

/// A condition that is NULL hides a row as well as one that is FALSE, also from expressions that
/// fail for it.
#[test]
fn building_a_view_evaluates_nothing_on_hidden_rows() {
    for condition in ["space = 1", "visible", "visible AND space = 1"] {
        for value in ["FALSE", "NULL"] {
            let db = TestDb::new("view_hidden_rows");
            db.sql(&format!(
                "CREATE TABLE items (id BIGINT PRIMARY KEY, space BIGINT, visible BOOLEAN,
                    price BIGINT);
                 INSERT INTO items VALUES (1, 1, TRUE, 50),
                    (2, CASE WHEN {value} IS NULL THEN NULL ELSE 2 END, {value}, 777);
                 CREATE USER app; GRANT CREATE VIEW ON DATABASE TO app;
                 GRANT SELECT (id, price) ON items TO app WHERE {condition}"
            ));
            for (i, query) in [
                "SELECT id FROM items WHERE 10 / (price - 777) < 100",
                "SELECT 10 / (price - 777) AS x FROM items WHERE id > 0",
                "SELECT id FROM items WHERE id > 0 EXCEPT
                    SELECT id FROM items WHERE 10 / (price - 777) > 100",
                "SELECT COUNT(*) AS n FROM items a JOIN items b ON a.id = b.id
                    WHERE 10 / (a.price - 777) < 100 AND 10 / (b.price - 777) < 100",
            ]
            .iter()
            .enumerate()
            {
                let what = format!("{condition} {value}: {query}");
                for mode in ["", " IN MEMORY"] {
                    let name = format!("m{i}{}", mode.len());
                    let sql = format!("CREATE MATERIALIZED VIEW {name}{mode} AS {query}");
                    if let Err(e) = session(&db, "app").execute(&sql) {
                        panic!("{what}: {e}");
                    }
                    assert_eq!(read(&db, "app", &format!("SELECT * FROM {name}")).len(), 1);
                }
            }
            // Nor does a later change of a hidden row.
            db.sql("UPDATE items SET id = 3 WHERE price = 777");
        }
    }
}

/// A query that has read rows of a view before the change does not return them after it.
#[test]
fn a_running_query_does_not_return_rows_of_a_revoked_view() {
    let db = TestDb::new("view_running");
    db.sql(SCHEMA);
    let rows: Vec<_> = (100..400).map(|id| format!("({id}, 1, 'x')")).collect();
    db.sql(&format!(
        "INSERT INTO items (id, space, title) VALUES {}",
        rows.join(", ")
    ));
    run(&db, "app", "CREATE VIEW v AS SELECT id FROM items");
    run(
        &db,
        "app",
        "CREATE MATERIALIZED VIEW m AS SELECT id FROM items",
    );
    let (send, started) = channel();
    std::thread::scope(|scope| {
        let readers: Vec<_> = (["v", "m"].into_iter())
            .map(|view| {
                let (db, send) = (&db, send.clone());
                scope.spawn(move || {
                    let mut session = SqlSession::new(Arc::clone(db));
                    // Slow: 27 million combinations.
                    let sql = format!(
                        "SELECT COUNT(*) FROM {view} a, {view} b, {view} c
                         WHERE a.id * b.id + c.id = 7"
                    );
                    let statement = session.prepare(&sql).unwrap();
                    send.send(()).unwrap();
                    session.execute_prepared(&statement, &[])
                })
            })
            .collect();
        for _ in &readers {
            started.recv().unwrap();
        }
        std::thread::sleep(Duration::from_millis(100));
        db.sql("REVOKE SELECT ON items FROM app");
        for reader in readers {
            let result = reader.join().unwrap();
            assert!(matches!(result, Err(Error::RightsChanged(_))), "{result:?}");
        }
    });
}
