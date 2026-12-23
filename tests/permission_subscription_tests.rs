//! Subscriptions with the rights of a user: what they copy, which are refused, and that nothing
//! arrives anymore once a right has changed.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use fdb::ingest::FrameEntry;
use fdb::{
    CdcSlot, CdcSubscription, CdcTableSubscription, Database, DatabaseSource, Error, ExecBatch,
    OnDrop, ReplicationScope, ReplicationSource, Result, SnapshotEvent, SourceEvent,
    SourceIdentity, SourceSlotState, SqlResult, SqlSession, StepOutcome, Subscription,
    SubscriptionActivity, SubscriptionOptions, Value,
};
use support::source::*;
use support::*;

/// `price` 777 is only in rows that `app` does not read: of another space, or without one.
const SCHEMA: &str = "
    CREATE TABLE items (id BIGINT PRIMARY KEY, space BIGINT, price BIGINT NOT NULL, name VARCHAR);
    INSERT INTO items VALUES (1, 1, 50, 'one'), (2, 1, 10, NULL), (3, 2, 777, 'gift'),
        (4, NULL, 777, 'lost');
    CREATE TABLE notes (item BIGINT NOT NULL, text VARCHAR);
    INSERT INTO notes VALUES (1, 'a'), (1, 'a'), (3, 'b');
    CREATE MATERIALIZED VIEW prices REFRESH SYNC AS SELECT id, space, price * 2 AS twice FROM items;
    CREATE USER app;
    CREATE USER other;
    GRANT SELECT ON items TO app WHERE space = 1;
    GRANT SELECT ON notes TO app;
    GRANT SELECT ON prices TO app WHERE space = 1;";

fn world(name: &str) -> (TestDb, TestDb) {
    let source = TestDb::new(&format!("rights_{name}_source"));
    source.sql(SCHEMA);
    (source, TestDb::new(&format!("rights_{name}_replica")))
}

/// What a query of the user returns, sorted.
fn read_as(db: &Arc<Database>, user: &str, sql: &str) -> Vec<String> {
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_user(Some(user)).unwrap();
    let SqlResult::Query { rows, .. } = session
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    else {
        panic!("{sql}: not a query")
    };
    let mut rows: Vec<_> = rows.iter().map(|r| format!("{r:?}")).collect();
    rows.sort();
    rows
}

fn tables(tables: &[(&str, Option<&str>)]) -> ReplicationScope {
    let tables = tables.iter();
    let tables = tables.map(|(name, sql)| ((*name).into(), sql.map(Into::into)));
    ReplicationScope::Tables(tables.collect())
}

fn follow(
    source: &TestDb,
    replica: &TestDb,
    name: &str,
    scope: ReplicationScope,
) -> Result<Subscription> {
    let options = SubscriptionOptions {
        scope,
        name_prefix: format!("{name}_"),
    };
    replica.create_subscription(name, framed_as(source, "app"), options)
}

#[track_caller]
fn assert_changed<T>(result: Result<T>, when: &str) {
    match result {
        Err(Error::RightsChanged(_)) => {}
        Err(error) => panic!("{when}: {error:?}"),
        Ok(_) => panic!("{when}: it succeeded"),
    }
}

fn position(replica: &Database, name: &str) -> u64 {
    let all = replica.list_subscriptions().unwrap().into_iter();
    let mut all = all.filter(|status| status.name == name);
    all.next().unwrap().position
}

/// Apply everything that the source has committed. The changes of a view are written in the
/// background, so they may not be there yet.
fn catch_up(source: &TestDb, replica: &TestDb, sub: &mut Subscription) -> Result<()> {
    let latest = source.latest_commit_ts();
    while position(replica, sub.name()) < latest {
        let outcome = sub.step(Duration::from_secs(20))?;
        assert_ne!(outcome, StepOutcome::Idle, "{}", sub.name());
    }
    Ok(())
}

#[test]
fn a_copy_has_the_rows_that_the_user_reads() {
    let (mut source, mut replica) = world("copy");
    source.sql(
        "GRANT CREATE TABLE ON DATABASE TO app;
         CREATE TABLE plain (n BIGINT); INSERT INTO plain VALUES (1), (2)",
    );
    let mut app = SqlSession::new(Arc::clone(&source));
    app.set_user(Some("app")).unwrap();
    app.execute_batch("CREATE TABLE own (n BIGINT); INSERT INTO own VALUES (7), (8)")
        .unwrap();
    drop(app);
    let copies = [
        ("rows", tables(&[("items", None), ("notes", None)])),
        // The predicate of the subscription fails for the hidden rows.
        (
            "fewer",
            tables(&[
                (
                    "items",
                    Some("100 / (price - 777) >= -2 OR name = 'x' -- why"),
                ),
                ("notes", Some("text = 'a'")),
            ]),
        ),
        ("own", tables(&[("own", Some("n > 7 /* most */"))])),
        ("view", view("prices", None, &["id"]).scope),
        (
            "fewer_of_view",
            view("prices", Some("100 / (twice - 1554) = 0"), &[]).scope,
        ),
    ];
    let queries = [
        ("rows_items", "SELECT * FROM items"),
        ("rows_notes", "SELECT * FROM notes"),
        (
            "fewer_items",
            "SELECT * FROM items WHERE 100 / (price - 777) >= -2 OR name = 'x'",
        ),
        ("fewer_notes", "SELECT * FROM notes WHERE text = 'a'"),
        ("own_own", "SELECT * FROM own WHERE n > 7"),
        ("view_prices", "SELECT * FROM prices"),
        (
            "fewer_of_view_prices",
            "SELECT * FROM prices WHERE 100 / (twice - 1554) = 0",
        ),
    ];
    let mut subs: Vec<_> = copies
        .iter()
        .map(|(name, scope)| follow(&source, &replica, name, scope.clone()).unwrap())
        .collect();
    let compare = |source: &TestDb, replica: &TestDb, when: &str| {
        for (copy, sql) in queries {
            let rows = sorted(replica, &format!("SELECT * FROM {copy}"));
            assert_eq!(rows, read_as(source, "app", sql), "{copy} {when}");
            assert!(!rows.is_empty(), "{copy} {when}");
        }
    };
    compare(&source, &replica, "after the copy");
    // The copy stores what was asked for and not the condition.
    let entry = replica.subscription("fewer").unwrap();
    assert_eq!(entry.scope, copies[1].1);

    // Rows appear, change and leave, for the user and for others.
    let changes = [
        "INSERT INTO items VALUES (5, 1, 60, 'five'), (6, 2, 777, 'six'), (7, NULL, 777, NULL)",
        "UPDATE items SET space = 2, price = 777 WHERE id = 1",
        "UPDATE items SET space = 1, price = 5 WHERE id = 3",
        "UPDATE items SET space = NULL WHERE id = 5; DELETE FROM items WHERE id = 6",
        "INSERT INTO notes VALUES (4, 'a'); DELETE FROM notes WHERE text = 'b'",
        "INSERT INTO own VALUES (9), (1)",
    ];
    for (i, sql) in changes.into_iter().enumerate() {
        if i == 3 {
            subs.clear();
            source.reopen();
            replica.reopen();
        }
        source.sql(sql);
        if i == 3 {
            for (name, _) in &copies {
                let sub = replica.attach_subscription(name, framed_as(&source, "app"));
                subs.push(sub.unwrap());
            }
        }
        for sub in &mut subs {
            catch_up(&source, &replica, sub).unwrap();
        }
        compare(&source, &replica, sql);
    }
}

#[test]
fn scopes_without_the_right_to_whole_rows_are_refused() {
    let (source, replica) = world("refused");
    source.sql(
        "CREATE TABLE hidden (n BIGINT);
         CREATE TABLE some (a BIGINT, b BIGINT);
         GRANT SELECT (a, b) ON some TO app;
         CREATE TABLE written (n BIGINT);
         GRANT INSERT ON written TO app;
         CREATE VIEW ordinary AS SELECT id FROM items;
         GRANT SELECT ON ordinary TO app;",
    );
    let denied = |scope: ReplicationScope, action: &str| {
        for result in [
            source.restrict_scope("app", &scope).map(drop),
            follow(&source, &replica, "sub", scope.clone()).map(drop),
        ] {
            match result {
                Err(Error::AccessDenied { action: found, .. }) => assert_eq!(found, action),
                other => panic!("{scope:?}: {other:?}"),
            }
        }
    };
    denied(ReplicationScope::AllTables, "a subscription to all tables");
    // A list of all columns does not cover those added later.
    denied(tables(&[("some", None)]), "whole-row SELECT");
    denied(tables(&[("items", None), ("written", None)]), "SELECT");
    let refused = |scope: ReplicationScope| {
        let first = source.restrict_scope("app", &scope).err().unwrap();
        let second = follow(&source, &replica, "sub", scope).err().unwrap();
        assert_eq!(first.to_string(), second.to_string());
        first
    };
    for name in ["hidden", "missing", "prices", "ordinary"] {
        let error = refused(tables(&[(name, None)]));
        assert!(matches!(error, Error::TableNotFound(n) if n == name));
    }
    for name in ["items", "ordinary"] {
        let error = refused(view(name, None, &[]).scope);
        assert!(matches!(error, Error::CdcInvalidSubscription(_)), "{name}");
    }
    assert!(matches!(
        refused(view("hidden", None, &[]).scope),
        Error::TableNotFound(_)
    ));
    // A predicate cannot reach beyond its own parentheses.
    for sql in [
        "TRUE) OR (TRUE",
        "TRUE\n) OR (TRUE",
        "TRUE) OR TRUE --",
        "TRUE /*",
        "TRUE, TRUE",
        "",
        "  ",
        "-- nothing",
        "price",
        "missing = 1",
        "_row_id > 0",
        "id IN (SELECT item FROM notes)",
        "price > RANDOM()",
    ] {
        for scope in [
            tables(&[("items", Some(sql))]),
            view("prices", Some(sql), &[]).scope,
        ] {
            let error = refused(scope);
            assert!(
                matches!(error, Error::CdcInvalidSubscription(_)),
                "{sql}: {error:?}"
            );
        }
    }
    let unknown = source.restrict_scope("nobody", &tables(&[("items", None)]));
    assert!(matches!(unknown, Err(Error::UserNotFound(_))));
    let unknown = DatabaseSource::with_user(Arc::clone(&source), "nobody");
    assert!(matches!(unknown, Err(Error::UserNotFound(_))));
    assert!(source.list_cdc_slots().is_empty());
    assert!(replica.list_subscriptions().unwrap().is_empty());
    assert!(replica.list_tables().is_empty());
}

#[test]
fn a_condition_with_an_old_name_of_its_table_has_to_be_granted_again() {
    let (source, replica) = world("renamed");
    source.sql(
        "DROP MATERIALIZED VIEW prices;
         GRANT SELECT ON items TO app WHERE items.space = 1;
         ALTER TABLE items RENAME TO things",
    );
    let error = follow(&source, &replica, "sub", tables(&[("things", None)]));
    let error = error.err().unwrap().to_string();
    assert!(error.contains("grant it again"), "{error}");
    source.sql("GRANT SELECT ON things TO app WHERE things.space = 1");
    let mut sub = follow(&source, &replica, "sub", tables(&[("things", None)])).unwrap();
    // The slot knows the name that the table had when it was created.
    source.sql("ALTER TABLE things RENAME TO items; INSERT INTO items VALUES (9, 1, 1, 'new')");
    catch_up(&source, &replica, &mut sub).unwrap();
    drop(sub);
    let mut sub = replica
        .attach_subscription("sub", framed_as(&source, "app"))
        .unwrap();
    source.sql("INSERT INTO items VALUES (10, 1, 1, 'newer'), (11, 2, 777, 'hidden')");
    catch_up(&source, &replica, &mut sub).unwrap();
    let copy = sorted(&replica, "SELECT * FROM sub_items");
    assert_eq!(copy, read_as(&source, "app", "SELECT * FROM items"));
    assert_eq!(copy.len(), 4);
}

#[test]
fn other_changes_do_not_end_a_subscription() {
    let (mut source, replica) = world("unrelated");
    let scope = || tables(&[("items", None)]);
    let mut subs = vec![
        follow(&source, &replica, "sub", scope()).unwrap(),
        follow(
            &source,
            &replica,
            "of_view",
            view("prices", None, &[]).scope,
        )
        .unwrap(),
    ];
    let changes = [
        "GRANT INSERT, UPDATE (name), DELETE ON items TO app",
        "GRANT SELECT ON items TO app WHERE space = 1",
        "GRANT SELECT ON items TO other",
        "REVOKE SELECT ON notes FROM app",
        "REVOKE INSERT, UPDATE, DELETE ON items FROM app",
        "DROP USER other; CREATE USER third; GRANT CREATE VIEW ON DATABASE TO app",
        "DROP TABLE notes",
        "ALTER TABLE items ADD COLUMN extra BIGINT DEFAULT 4",
        // Nothing checked in between.
        "REVOKE SELECT ON items FROM app; GRANT SELECT ON items TO app WHERE space = 1",
    ];
    for (i, sql) in changes.into_iter().enumerate() {
        source.sql(sql);
        let id = 100 + i;
        source.sql(&format!(
            "INSERT INTO items (id, space, price) VALUES ({id}, 1, 1), ({}, 2, 777)",
            id + 100
        ));
        if i % 3 == 2 {
            subs.clear();
            source.reopen();
            for name in ["sub", "of_view"] {
                let sub = replica.attach_subscription(name, framed_as(&source, "app"));
                subs.push(sub.unwrap_or_else(|e| panic!("{sql}: {e}")));
            }
        }
        for sub in &mut subs {
            catch_up(&source, &replica, sub).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        for (copy, query) in [
            ("sub_items", "SELECT * FROM items"),
            ("of_view_prices", "SELECT * FROM prices"),
        ] {
            let rows = sorted(&replica, &format!("SELECT * FROM {copy}"));
            assert_eq!(rows, read_as(&source, "app", query), "{sql}");
            assert_eq!(rows.len(), 3 + i, "{sql}");
        }
    }
}

#[test]
fn every_change_of_the_right_ends_a_subscription() {
    let changes = [
        "REVOKE SELECT ON items FROM app; REVOKE SELECT ON prices FROM app",
        "REVOKE ALL ON items FROM app; REVOKE ALL ON prices FROM app",
        // The same rows in other words, more rows and fewer.
        "GRANT SELECT ON items TO app WHERE space IN (1);
         GRANT SELECT ON prices TO app WHERE space IN (1)",
        "GRANT SELECT ON items TO app; GRANT SELECT ON prices TO app",
        "GRANT SELECT ON items TO app WHERE space = 1 AND price < 100;
         GRANT SELECT ON prices TO app WHERE space = 1 AND twice < 100",
        "GRANT SELECT (id, space, price, name) ON items TO app WHERE space = 1;
         GRANT SELECT (id, space, twice) ON prices TO app WHERE space = 1",
        "DROP USER app",
        "DROP USER app; CREATE USER app; GRANT SELECT ON items TO app WHERE space = 2;
         GRANT SELECT ON prices TO app WHERE space = 2",
    ];
    for (i, change) in changes.into_iter().enumerate() {
        for reopen in [false, true] {
            let name = format!("ended_{i}_{reopen}");
            let (mut source, mut replica) = world(&name);
            let scopes = [
                ("one", tables(&[("items", None)])),
                ("two", tables(&[("notes", None), ("items", Some("id > 0"))])),
                ("of_view", view("prices", None, &["id"]).scope),
            ];
            let mut subs = Vec::new();
            for (name, scope) in &scopes {
                let mut sub = follow(&source, &replica, name, scope.clone()).unwrap();
                catch_up(&source, &replica, &mut sub).unwrap();
                subs.push(sub);
            }
            let copies = |replica: &TestDb| -> Vec<Vec<String>> {
                let names = ["one_items", "two_items", "two_notes", "of_view_prices"];
                let query = |name| sorted(replica, &format!("SELECT * FROM {name}"));
                names.into_iter().map(query).collect()
            };
            let before = copies(&replica);
            // Not delivered before the change, so never.
            source
                .sql("INSERT INTO items VALUES (8, 1, 1, 'late'); DELETE FROM items WHERE id = 1");
            source.sql(change);
            source.sql("INSERT INTO items VALUES (9, 1, 1, 'later')");
            if !reopen {
                for sub in &mut subs {
                    assert_changed(sub.step(Duration::from_secs(20)), change);
                    let status = replica.list_subscriptions().unwrap().into_iter();
                    let mut status = status.filter(|status| status.name == sub.name());
                    let error = status.next().unwrap().last_error.unwrap();
                    assert!(error.contains("other rights"), "{change}: {error}");
                    // Trying again does not help.
                    let error = sub.step(Duration::from_secs(20)).unwrap_err();
                    let dropped = change.starts_with("DROP USER");
                    assert!(
                        matches!(error, Error::RightsChanged(_)) && !dropped
                            || matches!(error, Error::UserNotFound(_)) && dropped,
                        "{change}: {error}"
                    );
                }
                for status in replica.list_subscriptions().unwrap() {
                    assert_eq!(status.activity, SubscriptionActivity::Halted, "{change}");
                }
            }
            subs.clear();
            if reopen {
                source.reopen();
                replica.reopen();
            }
            for (name, _) in &scopes {
                let as_user = DatabaseSource::with_user(Arc::clone(&source), "app");
                match as_user {
                    Ok(as_user) => {
                        assert_changed(replica.attach_subscription(name, Box::new(as_user)), change)
                    }
                    Err(Error::UserNotFound(_)) => assert_eq!(change, "DROP USER app"),
                    Err(error) => panic!("{change}: {error}"),
                }
            }
            assert_eq!(copies(&replica), before, "{change}");

            // The host cleans up, with or without a source.
            for (name, scope) in &scopes {
                let left = replica.drop_subscription(name, OnDrop::Drop).unwrap();
                let left = left.unwrap();
                source
                    .drop_cdc_slot(&left.slot_name, left.generation)
                    .unwrap();
                if i == 3 {
                    let mut sub = follow(&source, &replica, name, scope.clone()).unwrap();
                    catch_up(&source, &replica, &mut sub).unwrap();
                }
            }
            if i == 3 {
                let rows = sorted(&replica, "SELECT * FROM one_items");
                assert_eq!(rows, sorted(&source, "SELECT * FROM items"));
            } else {
                assert!(source.list_cdc_slots().is_empty());
            }
        }
    }
}

/// The rights to a relation end with it, so nobody can tell whether a last change was still allowed.
#[test]
fn dropping_a_relation_ends_the_subscription() {
    let (source, replica) = world("dropped");
    source.sql("GRANT CREATE TABLE ON DATABASE TO app");
    let mut app = SqlSession::new(Arc::clone(&source));
    app.set_user(Some("app")).unwrap();
    app.execute("CREATE TABLE own (n BIGINT)").unwrap();
    let mut of_table = follow(
        &source,
        &replica,
        "t",
        tables(&[("notes", None), ("items", None)]),
    )
    .unwrap();
    let mut of_own = follow(&source, &replica, "o", tables(&[("own", None)])).unwrap();
    app.execute_batch("INSERT INTO own VALUES (1); DROP TABLE own; CREATE TABLE own (n BIGINT)")
        .unwrap();
    source.sql("INSERT INTO items VALUES (9, 1, 1, 'new'); DROP TABLE notes");
    assert_changed(of_own.step(Duration::ZERO), "own");
    assert_changed(of_table.step(Duration::ZERO), "notes");
    // The source is still attached, so it drops the slots itself.
    for name in ["t", "o"] {
        assert!(
            replica
                .drop_subscription(name, OnDrop::Drop)
                .unwrap()
                .is_none()
        );
    }
    assert!(source.list_cdc_slots().is_empty());

    // A creator needs no right to its table, but it has to exist.
    let mut of_own = follow(&source, &replica, "o", tables(&[("own", None)])).unwrap();
    app.execute("INSERT INTO own VALUES (2)").unwrap();
    source.sql("DROP USER app");
    assert_changed(of_own.step(Duration::ZERO), "own");
    assert!(replica.rows("o_own").is_empty());
}

/// A host can write the buffers of a batch out as they are, for example as Arrow IPC.
#[test]
fn events_have_no_bytes_of_hidden_rows() {
    const HIDDEN: &str = "the text of a hidden row";
    const PRICE: i64 = 0x5EC2_E75E_C2E7;
    let mut config = config();
    // Then batches are parts of larger ones.
    config.exec.target_batch_size = 100;
    let source = TestDb::with_config("rights_buffers", config);
    source.sql(&format!(
        "CREATE TABLE hidden (name VARCHAR);
         CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT, name VARCHAR, price BIGINT);
         CREATE MATERIALIZED VIEW m AS SELECT id, space, name FROM t;
         CREATE MATERIALIZED VIEW prices AS SELECT id, NULLIF(price, {PRICE}) AS price FROM t;
         CREATE USER app;
         GRANT SELECT ON t TO app WHERE space = 0;
         GRANT SELECT ON m TO app WHERE space = 0;
         GRANT SELECT ON prices TO app WHERE id <> 3004",
    ));
    let table = source.table_id("t").unwrap();
    let hidden = source.table_id("hidden").unwrap();
    let insert = |ids: std::ops::Range<i64>| {
        let first = ids.start;
        let mut txn = source.begin_txn();
        for id in ids {
            // Commits of several sizes, because sparse buffers are copied anyway.
            if [4, 12, 40, 400].contains(&(id - first)) {
                std::mem::replace(&mut txn, source.begin_txn())
                    .commit()
                    .unwrap();
            }
            // Many batches without hidden rows, and some with them.
            let (space, name, price) = match id - first >= 3000 && id % 4 == 0 {
                true => (1, HIDDEN.to_string(), PRICE),
                false => (0, format!("the text of row number {id}"), id),
            };
            if id % 100 == 0 {
                let name = Value::VarChar(HIDDEN.into());
                txn.insert(hidden, vec![name]).unwrap();
            }
            let name = Value::VarChar(name);
            let row = vec![
                Value::Int64(id),
                Value::Int64(space),
                name,
                Value::Int64(price),
            ];
            txn.insert(table, row).unwrap();
        }
        txn.commit().unwrap();
    };
    insert(0..4000);
    let mut next = 4000;
    for (slot, scope, all) in [
        ("of_table", tables(&[("t", None)]), false),
        ("of_view", view("m", None, &[]).scope, false),
        ("of_prices", view("prices", None, &[]).scope, true),
    ] {
        let mut user = DatabaseSource::with_user(Arc::clone(&source), "app").unwrap();
        let mut rows_seen = 0;
        let mut check = |rows: &ExecBatch, event: &str| {
            let found = buffers_contain(rows, HIDDEN.as_bytes())
                || buffers_contain(rows, &PRICE.to_le_bytes());
            assert!(!found, "{slot}: {event}");
            rows_seen += rows.num_rows();
        };
        user.snapshot(slot, &scope, &mut |event| {
            if let SnapshotEvent::Rows { rows, .. } = event {
                check(&rows, "snapshot");
            }
            Ok(())
        })
        .unwrap();
        let generation = user.slot_state(slot).unwrap().unwrap().generation;
        user.complete_snapshot(slot, generation).unwrap();
        insert(next..next + 4000);
        next += 4000;
        let latest = source.latest_commit_ts();
        user.resume(slot, generation).unwrap();
        loop {
            match user.next(Duration::from_secs(20)).unwrap().unwrap() {
                SourceEvent::CommitPart(part) => {
                    for entry in part.entries {
                        match entry {
                            FrameEntry::Table { delta, .. } | FrameEntry::View { delta, .. } => {
                                check(&delta, "changes");
                            }
                            FrameEntry::Ddl(_) => {}
                        }
                    }
                    if part.last && part.commit_ts >= latest {
                        break;
                    }
                }
                SourceEvent::Progress { through_commit_ts } if through_commit_ts >= latest => break,
                SourceEvent::Progress { .. } => {}
            }
        }
        let expected = if all { next - 1 } else { next / 16 * 15 };
        assert_eq!(rows_seen as i64, expected, "{slot}");
    }

    // A host that reads slots with a predicate itself. The contents of `later` are in one piece.
    source.sql("CREATE MATERIALIZED VIEW later AS SELECT id, space, name FROM t");
    let check = |rows: ExecBatch, relation: &str| {
        let found = buffers_contain(&rows, HIDDEN.as_bytes());
        assert!(!found, "{relation}: own");
        Ok(())
    };
    for relation in ["m", "later"] {
        let (_, snapshot) = source
            .create_filtered_view_cdc_slot_with_snapshot(relation, relation, "space = 0")
            .unwrap();
        snapshot.scan(|rows| check(rows, relation)).unwrap();
    }
    let only = CdcTableSubscription {
        table_id: table,
        predicate: Some("space = 0".into()),
    };
    let (_, snapshot) = source
        .create_cdc_slot_with_snapshot("t", CdcSubscription::Tables(vec![only]))
        .unwrap();
    snapshot.scan(|_, rows| check(rows, "t")).unwrap();
}

#[test]
fn a_right_can_change_while_the_source_waits() {
    let (source, _) = world("waiting");
    let mut waiting = DatabaseSource::with_user(Arc::clone(&source), "app").unwrap();
    let scope = tables(&[("items", None)]);
    waiting.snapshot("s", &scope, &mut |_| Ok(())).unwrap();
    let generation = waiting.slot_state("s").unwrap().unwrap().generation;
    waiting.complete_snapshot("s", generation).unwrap();
    // A change of rights is committed before it takes effect. Until `REVOKE` returns, the source may
    // report this commit, but nothing later. That is rare, unless the source checks the rights too
    // early. So it must stop without such a report in one of a few rounds.
    let mut inserted = 0;
    loop {
        waiting.resume("s", generation).unwrap();
        while waiting.next(Duration::ZERO).unwrap().is_some() {}
        let (events, revoked) = std::thread::scope(|scope| {
            let thread = scope.spawn(|| {
                let mut reported = Vec::new();
                loop {
                    match waiting.next(Duration::from_secs(20)) {
                        Ok(Some(SourceEvent::Progress { through_commit_ts })) => {
                            reported.push(through_commit_ts);
                        }
                        event => break (reported, event),
                    }
                }
            });
            std::thread::sleep(Duration::from_millis(200));
            source.sql("REVOKE SELECT ON items FROM app");
            let revoked = source.latest_commit_ts();
            let id = 9 + inserted;
            source.sql(&format!("INSERT INTO items VALUES ({id}, 1, 1, 'new')"));
            (thread.join().unwrap(), revoked)
        });
        inserted += 1;
        let (reported, event) = events;
        assert_changed(event, "while waiting");
        assert!(
            reported.iter().all(|&commit| commit <= revoked),
            "{reported:?} after {revoked}"
        );
        source.sql("GRANT SELECT ON items TO app WHERE space = 1");
        if reported.is_empty() {
            break;
        }
        assert!(inserted < 5, "it always reports the change of rights");
    }
    // That event is lost. With the same right again, the slot sends it once more.
    assert!(matches!(
        waiting.next(Duration::ZERO),
        Err(Error::SubscriptionInvalid(_))
    ));
    waiting.resume("s", generation).unwrap();
    let mut rows = 0;
    while let Some(event) = waiting.next(Duration::ZERO).unwrap() {
        if let SourceEvent::CommitPart(part) = event {
            rows += part.entries.len();
        }
    }
    assert_eq!(rows, inserted);
}

/// Changes a right at one of the points between the calls of a source and the events of its
/// snapshot. Panics if anything arrives after that.
struct RevokingSource {
    inner: DatabaseSource,
    source: Arc<Database>,
    change: &'static str,
    calls: Arc<AtomicUsize>,
    at: usize,
    changed: Arc<AtomicBool>,
}

fn point(source: &Database, change: &str, calls: &AtomicUsize, at: usize, changed: &AtomicBool) {
    if calls.fetch_add(1, Ordering::SeqCst) == at {
        source.change_rights(&[change]).unwrap();
        changed.store(true, Ordering::SeqCst);
    }
}

impl RevokingSource {
    fn around<T>(&mut self, call: impl FnOnce(&mut DatabaseSource) -> T) -> T {
        let point = |s: &Self| point(&s.source, s.change, &s.calls, s.at, &s.changed);
        point(self);
        let result = call(&mut self.inner);
        point(self);
        result
    }
}

impl ReplicationSource for RevokingSource {
    fn identity(&mut self) -> Result<SourceIdentity> {
        self.around(DatabaseSource::identity)
    }
    fn slot_state(&mut self, slot: &str) -> Result<Option<SourceSlotState>> {
        self.around(|s| s.slot_state(slot))
    }
    fn snapshot(
        &mut self,
        slot: &str,
        scope: &ReplicationScope,
        sink: &mut dyn FnMut(SnapshotEvent) -> Result<()>,
    ) -> Result<()> {
        let (source, calls) = (Arc::clone(&self.source), Arc::clone(&self.calls));
        let (change, at, changed) = (self.change, self.at, Arc::clone(&self.changed));
        self.around(|s| {
            s.snapshot(slot, scope, &mut |event| {
                assert!(!changed.load(Ordering::SeqCst), "{event:?}");
                sink(event)?;
                point(&source, change, &calls, at, &changed);
                Ok(())
            })
        })
    }
    fn complete_snapshot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.around(|s| s.complete_snapshot(slot, generation))
    }
    fn resume(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.around(|s| s.resume(slot, generation))
    }
    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>> {
        let changed = Arc::clone(&self.changed);
        self.around(|s| {
            let before = changed.load(Ordering::SeqCst);
            let event = s.next(timeout);
            assert!(!before || event.is_err(), "{event:?}");
            event
        })
    }
    fn ack(&mut self, through_commit_ts: u64) -> Result<()> {
        self.around(|s| s.ack(through_commit_ts))
    }
    fn drop_slot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.around(|s| s.drop_slot(slot, generation))
    }
}

#[test]
fn nothing_arrives_after_a_right_was_revoked_between_two_calls() {
    let scopes = [
        (
            "REVOKE SELECT ON items FROM app",
            tables(&[("items", None), ("notes", None)]),
        ),
        (
            "REVOKE SELECT ON prices FROM app",
            view("prices", None, &[]).scope,
        ),
    ];
    for (i, (change, scope)) in scopes.into_iter().enumerate() {
        let (mut created, mut ended) = (0, 0);
        for at in 0.. {
            let (source, replica) = world(&format!("point_{i}_{at}"));
            let changed = Arc::<AtomicBool>::default();
            let revoking = Box::new(RevokingSource {
                inner: DatabaseSource::with_user(Arc::clone(&source), "app").unwrap(),
                source: Arc::clone(&source),
                change,
                calls: Arc::default(),
                at,
                changed: Arc::clone(&changed),
            });
            let options = SubscriptionOptions::new(scope.clone());
            let result = replica.create_subscription("sub", revoking, options);
            let result = result.and_then(|mut sub| {
                created += 1;
                for id in 10..13 {
                    source.sql(&format!(
                        "BEGIN; INSERT INTO items VALUES ({id}, 1, 1, 'x'), ({id}0, 2, 777, 'y');
                         INSERT INTO notes VALUES ({id}, 'z'); COMMIT"
                    ));
                    catch_up(&source, &replica, &mut sub)?;
                }
                Ok(())
            });
            if !changed.load(Ordering::SeqCst) {
                result.unwrap();
                break;
            }
            let Err(error) = result else {
                // The last call had returned already.
                continue;
            };
            ended += 1;
            let refused = matches!(error, Error::TableNotFound(_));
            assert!(
                refused || matches!(error, Error::RightsChanged(_)),
                "{at}: {error}"
            );
            // Nothing is left unless the subscription existed. Then its host has to drop it.
            let kept = replica.subscription("sub").is_some();
            assert_eq!(source.list_cdc_slots().len(), usize::from(kept), "{at}");
            assert_eq!(replica.list_tables().is_empty(), !kept, "{at}");
        }
        assert!(created > 5 && ended > 15, "{created} {ended}");
    }
}

fn slot_over(db: &TestDb, name: &str, scope: &ReplicationScope) -> CdcSlot {
    let ReplicationScope::Tables(tables) = scope else {
        panic!("{scope:?}")
    };
    let table = |(name, predicate): &(String, Option<String>)| CdcTableSubscription {
        table_id: db.table_id(name).unwrap(),
        predicate: predicate.clone(),
    };
    let subscription = CdcSubscription::Tables(tables.iter().map(table).collect());
    db.create_cdc_slot_with_snapshot(name, subscription)
        .unwrap()
        .0
}

#[test]
fn a_host_can_restrict_and_check_its_own_slots() {
    let (source, _) = world("host");
    // It would keep the table from being renamed.
    source.sql("DROP MATERIALIZED VIEW prices");
    let scope = tables(&[("items", Some("price > 0"))]);
    let restricted = source.restrict_scope("app", &scope).unwrap();
    restricted.check().unwrap();
    let slot = slot_over(&source, "good", restricted.scope());
    let rights = source.slot_rights("app", &slot).unwrap();
    rights.check().unwrap();

    // Slots that do not have the condition, or only seem to.
    let ReplicationScope::Tables(good) = restricted.scope() else {
        panic!("another scope")
    };
    let good = good[0].1.clone().unwrap();
    for (i, predicate) in [
        None,
        Some("price > 0".to_owned()),
        Some("space = 1".into()),
        Some(format!("{good} OR TRUE")),
        Some(format!("{good} OR (TRUE\n)")),
        Some(format!("({good}) OR TRUE")),
        Some(format!("NOT {good}")),
    ]
    .iter()
    .enumerate()
    {
        let scope = tables(&[("items", predicate.as_deref())]);
        let slot = slot_over(&source, &format!("bad_{i}"), &scope);
        assert_changed(source.slot_rights("app", &slot), &format!("{predicate:?}"));
    }
    let all = source.create_cdc_slot_with_snapshot("all", CdcSubscription::AllTables);
    assert_changed(source.slot_rights("app", &all.unwrap().0), "all tables");
    // Somebody else with other rights.
    assert_changed(source.slot_rights("other", &slot), "other");
    assert!(matches!(
        source.slot_rights("nobody", &slot),
        Err(Error::UserNotFound(_))
    ));

    // The names were exchanged before the slot was created.
    source.sql(
        "CREATE TABLE secrets (id BIGINT PRIMARY KEY, space BIGINT, price BIGINT NOT NULL,
             name VARCHAR);
         INSERT INTO secrets VALUES (1, 1, 1, 'secret');
         ALTER TABLE items RENAME TO old_items;
         ALTER TABLE secrets RENAME TO items",
    );
    assert_changed(restricted.check(), "another table");
    let wrong = slot_over(&source, "wrong", restricted.scope());
    assert_changed(source.slot_rights("app", &wrong), "another table");
    // The slot from before belongs to the table and not to its name.
    rights.check().unwrap();
    source.slot_rights("app", &slot).unwrap();
    source.sql("REVOKE SELECT ON old_items FROM app");
    assert_changed(rights.check(), "revoked");
    assert_changed(source.slot_rights("app", &slot), "revoked");
}

// ---- Random rights ----

const RANDOM: &str = "
    CREATE TABLE a (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, n BIGINT, name VARCHAR);
    CREATE TABLE b (grp BIGINT NOT NULL, n BIGINT);
    CREATE MATERIALIZED VIEW v REFRESH SYNC AS SELECT id, grp, n FROM a;
    CREATE MATERIALIZED VIEW w REFRESH ASYNC AS SELECT grp, n FROM b;
    CREATE USER app;";
const RELATIONS: [&str; 4] = ["a", "b", "v", "w"];

/// A condition and a predicate of a subscription. The predicate fails only for hidden rows.
fn random_filters(rng: &mut Rng, relation: &str) -> (Option<String>, Option<String>) {
    let atom = |rng: &mut Rng| {
        let (k, m) = (rng.below(4), rng.below(6));
        match rng.below(8) {
            0 => format!("grp = {k}"),
            1 => format!("{relation}.grp IN ({k}, {m})"),
            2 => format!("n > {m}"),
            3 => format!("NOT (n = {m})"),
            4 => format!("n BETWEEN {k} AND {m}"),
            5 => "n IS NULL".into(),
            6 => format!("grp <> {k} -- not this one"),
            _ => format!("(grp = {k} OR n < {m})"),
        }
    };
    let mut condition = (rng.below(5) > 0).then(|| atom(rng));
    if let Some(sql) = &mut condition
        && rng.below(2) == 0
    {
        let op = rng.pick(&["AND", "OR"]);
        *sql = format!("{sql}\n {op} {}", atom(rng));
    }
    if rng.below(3) == 0 {
        // 5 only occurs in hidden rows, also in those for which the condition is `NULL`.
        let sql = condition.map_or("n <> 5".into(), |sql| format!("({sql}\n) AND n <> 5"));
        return (Some(sql), Some("100 / (n - 5) > -30".into()));
    }
    (condition, (rng.below(2) == 0).then(|| atom(rng)))
}

fn random_commit(rng: &mut Rng, source: &TestDb) {
    let mut sql = String::from("BEGIN;");
    for _ in 0..=rng.below(3) {
        let (id, grp, k) = (rng.below(25), rng.below(4), rng.below(4));
        let n = rng.pick(&["NULL", "0", "1", "2", "3", "4", "5", "5", "6"]);
        sql += &match rng.below(8) {
            0..=2 => format!(
                "INSERT INTO a VALUES ({id}, {grp}, {n}, 'x{k}')
                 ON CONFLICT (id) DO UPDATE SET grp = {grp}, n = {n};"
            ),
            3 => format!("UPDATE a SET grp = {grp} WHERE grp = {k};"),
            4 => format!("DELETE FROM a WHERE id = {id};"),
            5 => format!("UPDATE b SET n = {n} WHERE grp = {grp};"),
            6 => format!("DELETE FROM b WHERE grp = {grp} AND n = {k};"),
            _ => format!("INSERT INTO b VALUES ({grp}, {n}), ({k}, {n}), ({k}, {n});"),
        };
    }
    source.sql(&(sql + "COMMIT"));
}

/// A subscription to one relation, and what its copy has to show at each commit of the source.
struct Copy {
    relation: &'static str,
    predicate: Option<String>,
    history: BTreeMap<u64, Vec<String>>,
    sub: Option<Subscription>,
}

impl Copy {
    fn record(&mut self, source: &TestDb) {
        let latest = source.latest_commit_ts();
        if self.relation == "w" {
            source.wait_for_view_commit_ts("w", latest, None).unwrap();
        }
        let filter = self.predicate.as_ref();
        let filter = filter.map_or(String::new(), |sql| format!(" WHERE {sql}"));
        let sql = format!("SELECT * FROM {}{filter}", self.relation);
        self.history.insert(latest, read_as(source, "app", &sql));
    }

    fn start(&mut self, source: &TestDb, replica: &TestDb) {
        self.history.clear();
        self.record(source);
        let predicate = self.predicate.as_deref();
        let scope = match self.relation {
            "v" | "w" => view(self.relation, predicate, &[]).scope,
            table => tables(&[(table, predicate)]),
        };
        let sub = follow(source, replica, self.relation, scope);
        self.sub = Some(sub.unwrap());
        self.compare(replica, "after the copy");
    }

    /// Returns the commit of the source that the copy shows.
    fn compare(&self, replica: &TestDb, when: &str) -> u64 {
        let name = self.relation;
        let position = position(replica, name);
        let (_, want) = self.history.range(..=position).next_back().unwrap();
        let got = sorted(replica, &format!("SELECT * FROM {name}_{name}"));
        assert_eq!(&got, want, "{name} at {position} {when}");
        position
    }
}

fn grant(source: &TestDb, relation: &str, condition: Option<&str>) {
    let condition = condition.map_or(String::new(), |sql| format!(" WHERE {sql}"));
    let grant = format!("GRANT SELECT ON {relation} TO app{condition}");
    source.change_rights(&[&grant]).unwrap();
}

fn compare_random(seed: u64) -> [usize; 3] {
    let mut rng = Rng(seed);
    let mut source = TestDb::new(&format!("rights_random_source_{seed}"));
    let mut replica = TestDb::new(&format!("rights_random_replica_{seed}"));
    source.sql(RANDOM);
    for _ in 0..12 {
        random_commit(&mut rng, &source);
    }
    let mut conditions = BTreeMap::new();
    let mut copies = Vec::new();
    for relation in RELATIONS {
        let (condition, predicate) = random_filters(&mut rng, relation);
        grant(&source, relation, condition.as_deref());
        conditions.insert(relation, condition);
        copies.push(Copy {
            relation,
            predicate,
            history: BTreeMap::new(),
            sub: None,
        });
    }
    for copy in &mut copies {
        copy.start(&source, &replica);
    }
    let [mut steps, mut ended, mut rows] = [0; 3];
    for round in 0..16 {
        let when = format!("in round {round} of seed {seed}");
        for _ in 0..4 {
            random_commit(&mut rng, &source);
            copies.iter_mut().for_each(|copy| copy.record(&source));
        }
        let latest = source.latest_commit_ts();
        for copy in &mut copies {
            let sub = copy.sub.as_mut().unwrap();
            // Some fall behind, so that a change of the rights comes before their next event.
            let through = latest - rng.below(6) as u64;
            while position(&replica, copy.relation) < through {
                let outcome = sub.step(Duration::from_secs(20)).unwrap();
                steps += usize::from(matches!(outcome, StepOutcome::Applied { .. }));
                let at = position(&replica, copy.relation);
                let (_, want) = copy.history.range(..=at).next_back().unwrap();
                let sql = format!("SELECT * FROM {0}_{0}", copy.relation);
                assert_eq!(
                    &sorted(&replica, &sql),
                    want,
                    "{} at {at} {when}",
                    copy.relation
                );
                rows += want.len();
            }
        }
        if round == 8 {
            copies.iter_mut().for_each(|copy| copy.sub = None);
            source.reopen();
            replica.reopen();
        }
        let number = rng.below(RELATIONS.len());
        let copy = &mut copies[number];
        let (condition, predicate) = random_filters(&mut rng, copy.relation);
        let changed = conditions[copy.relation] != condition;
        if changed {
            grant(&source, copy.relation, condition.as_deref());
            // More for the user, which must not arrive with the old rights.
            random_commit(&mut rng, &source);
        }
        for (i, copy) in copies.iter_mut().enumerate() {
            let before = copy.compare(&replica, &when);
            let ends = changed && i == number;
            let error = if let Some(sub) = &mut copy.sub {
                ends.then(|| sub.step(Duration::ZERO).err())
            } else {
                let attached =
                    replica.attach_subscription(copy.relation, framed_as(&source, "app"));
                match attached {
                    Ok(sub) => {
                        copy.sub = Some(sub);
                        ends.then_some(None)
                    }
                    Err(error) => Some(Some(error)),
                }
            };
            if let Some(error) = error {
                assert!(ends, "{} {when}: {error:?}", copy.relation);
                assert!(matches!(error, Some(Error::RightsChanged(_))), "{error:?}");
                assert_eq!(copy.compare(&replica, &when), before);
                copy.sub = None;
                let left = replica.drop_subscription(copy.relation, OnDrop::Drop);
                let left = left.unwrap().unwrap();
                source
                    .drop_cdc_slot(&left.slot_name, left.generation)
                    .unwrap();
                copy.predicate.clone_from(&predicate);
                copy.start(&source, &replica);
                ended += 1;
            } else {
                copy.record(&source);
            }
        }
        conditions.insert(RELATIONS[number], condition);
    }
    [steps, ended, rows]
}

#[test]
fn a_copy_equals_a_select_of_the_user_at_every_commit() {
    let number = |name: &str, default: u64| {
        std::env::var(name).map_or(default, |value| value.parse().unwrap())
    };
    let first = number("FDB_PERMISSION_SEED", 1);
    let seeds = number("FDB_PERMISSION_COPIES", 8);
    let next = AtomicUsize::new(0);
    let totals: Vec<[usize; 3]> = std::thread::scope(|scope| {
        let work = || {
            let mut totals = [0; 3];
            loop {
                let seed = first + next.fetch_add(1, Ordering::Relaxed) as u64;
                if seed >= first + seeds {
                    return totals;
                }
                println!("seed {seed}");
                let counts = compare_random(seed);
                (totals.iter_mut().zip(counts)).for_each(|(total, n)| *total += n);
            }
        };
        let threads: Vec<_> = (0..4).map(|_| scope.spawn(work)).collect();
        let join = |thread: std::thread::ScopedJoinHandle<_>| thread.join().unwrap();
        threads.into_iter().map(join).collect()
    });
    let sum = |i: usize| totals.iter().map(|t| t[i]).sum::<usize>();
    let (steps, ended, rows) = (sum(0), sum(1), sum(2));
    println!("{steps} commits, {ended} subscriptions ended, {rows} rows compared");
    let seeds = seeds as usize;
    assert!(steps > 40 * seeds && ended > 5 * seeds && rows > 100 * seeds);
}
