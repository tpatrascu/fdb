//! Subscriptions: the initial copy of tables and views of another database with a crash at every
//! step, who may change the copies, and dropping them. Every source sends its events through
//! frames.

mod support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::Int64Array;
use fdb::dbsp::AbelianGroup;
use fdb::ingest::{FrameEntry, RelationId};
use fdb::types::RowId;
use fdb::{
    ArrowZSetBatch, CdcSubscription, ColumnDef, DataType, Database, DatabaseSource, DbConfig,
    Error, ExecBatch, OnDrop, ReplicationScope, ReplicationSource, Result, SnapshotEvent,
    SourceEvent, SqlSession, Subscription, SubscriptionOptions, SubscriptionState, TableId, Value,
    ZSet,
};
use support::source::{FramedSource, HookedSource};
use support::*;

const TABLES: &str = "CREATE TABLE a (id BIGINT PRIMARY KEY, name VARCHAR);
    CREATE TABLE b (x BIGINT NOT NULL, y DOUBLE);
    CREATE TABLE empty (k VARCHAR NOT NULL, l BIGINT NOT NULL, PRIMARY KEY (l, k));
    INSERT INTO a VALUES (1, 'one'), (2, NULL), (3, 'three');
    INSERT INTO b VALUES (1, 0.5), (1, 0.5), (2, NULL);";

fn framed(db: &Arc<Database>) -> Box<dyn ReplicationSource> {
    Box::new(FramedSource::new(db, 1 << 16))
}

fn all() -> SubscriptionOptions {
    SubscriptionOptions::new(ReplicationScope::AllTables)
}

fn only(tables: &[&str]) -> SubscriptionOptions {
    let tables = tables.iter().map(|&name| (name.into(), None)).collect();
    SubscriptionOptions::new(ReplicationScope::Tables(tables))
}

fn view(name: &str, predicate: Option<&str>, key: &[&str]) -> SubscriptionOptions {
    SubscriptionOptions::new(ReplicationScope::View {
        name: name.into(),
        predicate: predicate.map(Into::into),
        key: key.iter().map(|&name| name.into()).collect(),
    })
}

fn run(db: &Arc<Database>, sql: &str) -> Result<()> {
    SqlSession::new(Arc::clone(db)).execute_batch(sql).map(drop)
}

fn sorted_tables(db: &Database) -> Vec<String> {
    let mut tables = db.list_tables();
    tables.sort();
    tables
}

fn assert_same(source: &TestDb, replica: &TestDb, tables: &[&str], when: &str) {
    for table in tables {
        let (left, right) = (source.rows(table), replica.rows(table));
        assert_eq!(left, right, "{table} {when}");
    }
}

/// The only slot of `source` belongs to subscription `name` of `replica` and is in use.
fn assert_one_slot(source: &Database, replica: &Database, name: &str, when: &str) {
    let slots = source.list_cdc_slots();
    let entry = replica.subscription(name).unwrap();
    assert_eq!(slots.len(), 1, "{when}");
    assert_eq!(slots[0].name, entry.slot_name, "{when}");
    assert_eq!(slots[0].generation, entry.slot_generation, "{when}");
    assert!(!slots[0].bootstrap_pending, "{when}");
    assert_eq!(entry.state, SubscriptionState::Active, "{when}");
    assert_eq!(entry.ddl_applied_ts, slots[0].acked_commit_ts, "{when}");
}

fn is_read_only<T>(result: Result<T>) -> bool {
    matches!(result, Err(Error::ReplicatedTableReadOnly { .. }))
}

fn is_not_ready<T>(result: Result<T>) -> bool {
    matches!(result, Err(Error::SubscriptionNotReady(name)) if name == "sub")
}

fn invalid<T>(result: Result<T>) -> String {
    match result {
        Err(Error::SubscriptionInvalid(reason)) => reason,
        Err(other) => panic!("another error: {other}"),
        Ok(_) => panic!("it succeeded"),
    }
}

fn error<T>(result: Result<T>) -> Error {
    result.err().expect("it succeeded")
}

#[test]
fn the_initial_copy_has_all_rows_columns_and_keys() {
    let source = TestDb::new("copy_source");
    source.sql(TABLES);
    source.sql("ALTER TABLE b ADD COLUMN z BIGINT DEFAULT 7");
    source.sql(
        "CREATE TABLE typed (b BOOLEAN, i INT, r REAL, d DOUBLE, s VARCHAR, t TIMESTAMP, l BIGINT[]);
         INSERT INTO typed VALUES
             (TRUE, -1, 1.5, 'NaN'::DOUBLE, '', TIMESTAMP '2026-01-02 03:04:05', ARRAY[1, NULL]),
             (NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    );
    let mut replica = TestDb::new("copy_replica");
    let options = SubscriptionOptions {
        name_prefix: "r_".into(),
        ..all()
    };
    let subscription = replica
        .create_subscription("sub", framed(&source), options)
        .unwrap();
    assert_eq!(subscription.name(), "sub");
    assert_eq!(subscription.entry(), replica.subscription("sub"));
    drop(subscription);

    for reopened in [false, true] {
        if reopened {
            replica.reopen();
        }
        assert_one_slot(&source, &replica, "sub", "after the copy");
        assert_eq!(
            sorted_tables(&replica),
            ["r_a", "r_b", "r_empty", "r_typed"]
        );
        for (name, key) in [
            ("a", vec![0]),
            ("b", vec![]),
            ("empty", vec![1, 0]),
            ("typed", vec![]),
        ] {
            let copy = format!("r_{name}");
            assert_eq!(source.rows(name), replica.rows(&copy));
            let columns = |db: &Database, name: &str| {
                let schema = db.table_schema(db.table_id(name).unwrap()).unwrap();
                schema.columns
            };
            assert_eq!(columns(&source, name), columns(&replica, &copy));
            let indexes = replica.list_indexes(replica.table_id(&copy).unwrap());
            let keys: Vec<_> = indexes.unwrap().into_iter().collect();
            assert_eq!(keys.len(), usize::from(!key.is_empty()));
            assert!(keys.iter().all(|i| i.is_primary && i.column_indices == key));
        }
    }
    let entry = replica.subscription("sub").unwrap();
    assert_eq!(entry.source_id, source.database_id());
    let versions: Vec<_> = entry.relations.iter().map(|r| r.source_version).collect();
    assert_eq!(versions, [1, 2, 1, 1]);
}

#[test]
fn a_scope_of_tables_copies_the_selected_rows() {
    let source = TestDb::new("scope_source");
    source.sql(TABLES);
    let replica = TestDb::new("scope_replica");
    // Without the third table and in another order than the source created them.
    let scope = ReplicationScope::Tables(vec![
        ("b".into(), Some("y IS NOT NULL".into())),
        ("a".into(), Some("id >= 2".into())),
    ]);
    let _sub = replica
        .create_subscription("sub", framed(&source), SubscriptionOptions::new(scope))
        .unwrap();
    assert_eq!(sorted_tables(&replica), ["a", "b"]);
    let a = [
        (vec![int(2), Value::Null], 1),
        (vec![int(3), text("three")], 1),
    ];
    assert_eq!(replica.rows("a"), zset(&a));
    let b = [(vec![int(1), Value::Float64(0.5)], 2)];
    assert_eq!(replica.rows("b"), zset(&b));
    assert_one_slot(&source, &replica, "sub", "with predicates");
}

#[test]
fn a_view_is_copied_into_a_table_with_and_without_a_key() {
    for mode in ["SYNC", "ASYNC"] {
        let source = TestDb::new(&format!("view_source_{mode}"));
        source.sql(TABLES);
        source.sql(&format!(
            "CREATE MATERIALIZED VIEW v REFRESH {mode} AS SELECT x AS n, x * 10 AS m FROM b"
        ));
        source
            .wait_for_view_commit_ts("v", source.latest_commit_ts(), None)
            .unwrap();
        let replica = TestDb::new(&format!("view_replica_{mode}"));
        let create = |name: &str, options: SubscriptionOptions| {
            let options = SubscriptionOptions {
                name_prefix: format!("{name}_"),
                ..options
            };
            replica.create_subscription(name, framed(&source), options)
        };
        // Equal rows stay as often as they are in the view.
        let _bag = create("bag", view("v", None, &[])).unwrap();
        assert_eq!(
            replica.rows("bag_v"),
            zset(&[(ints(&[1, 10]), 2), (ints(&[2, 20]), 1)])
        );
        let _keyed = create("keyed", view("v", Some("n > 1"), &["m", "n"])).unwrap();
        assert_eq!(replica.rows("keyed_v"), zset(&[(ints(&[2, 20]), 1)]));
        let id = replica.table_id("keyed_v").unwrap();
        assert_eq!(replica.list_indexes(id).unwrap()[0].column_indices, [1, 0]);
        let columns = replica.table_schema(id).unwrap().columns;
        assert!(columns.iter().all(|column| !column.nullable));
        assert_eq!(source.list_cdc_slots().len(), 2);

        // Each of these fails and leaves nothing behind.
        let before = sorted_tables(&replica);
        let repeated = error(create("no", view("v", None, &["n"])));
        assert!(
            matches!(repeated, Error::UniqueViolation { .. }),
            "{repeated}"
        );
        let reason = invalid(create("no", view("v", None, &["other"])));
        assert!(reason.contains("no column 'other'"), "{reason}");
        assert!(create("no", view("missing", None, &[])).is_err());
        assert!(create("no", view("v", Some("n >"), &[])).is_err());
        assert_eq!(sorted_tables(&replica), before);
        assert!(replica.subscription("no").is_none());
        assert_eq!(source.list_cdc_slots().len(), 2);
    }
}

/// A replica whose loads commit every 20 rows.
fn small_loads(name: &str, sync_on_commit: bool) -> TestDb {
    let config = DbConfig {
        sync_on_commit,
        ..DbConfig::default()
    };
    let db = TestDb::with_config(name, config);
    db.update_cdc_config(|cdc| cdc.max_txn_delta_rows = 20)
        .unwrap();
    db
}

/// What fails at one point of the initial copy.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Crash {
    Replica,
    Source,
    Both,
}

/// Attach or create the subscription after a crash, and check the result.
fn recover(source: &TestDb, replica: &mut TestDb, options: &SubscriptionOptions, when: &str) {
    let tables = ["a", "b", "empty"];
    // Without durable copies a new snapshot is taken, with them the old one stays.
    let complete = replica
        .subscription("sub")
        .is_some_and(|entry| entry.state == SubscriptionState::Active);
    let before: Vec<_> = tables.iter().map(|table| source.rows(table)).collect();
    source.sql("DELETE FROM a WHERE id = 1; INSERT INTO b VALUES (900, 1.5)");
    if complete {
        for (table, rows) in tables.iter().zip(&before) {
            assert_eq!(replica.rows(table), *rows, "{table} {when}");
        }
    }
    let subscription = match replica.subscription("sub") {
        Some(_) => replica.attach_subscription("sub", framed(source)),
        None => replica.create_subscription("sub", framed(source), options.clone()),
    };
    drop(subscription.unwrap_or_else(|e| panic!("{when}: {e}")));
    for _ in 0..2 {
        assert_one_slot(source, replica, "sub", when);
        assert_eq!(sorted_tables(replica), tables, "{when}");
        for (table, rows) in tables.iter().zip(&before) {
            if complete {
                assert_eq!(replica.rows(table), *rows, "{table} {when}");
            }
        }
        if !complete {
            assert_same(source, replica, &tables, when);
        }
        replica.reopen();
    }
}

fn crash_at_every_point(crash: Crash, sync_on_commit: bool) {
    let test = format!("crash_{crash:?}_{sync_on_commit}");
    let mut seen = BTreeSet::new();
    for point in 0.. {
        let source = Arc::new(TestDb::with_config(
            &format!("{test}_source"),
            DbConfig::default(),
        ));
        source.sql(TABLES);
        source.sql("INSERT INTO a SELECT x + 100, 'more' FROM generate_series(1, 25) AS g(x)");
        source.sql("INSERT INTO b SELECT x, 2.5 FROM generate_series(1, 25) AS g(x)");
        let replica = Arc::new(small_loads(&format!("{test}_replica"), sync_on_commit));
        let stopped = Arc::new(Mutex::new(None));
        let hook = {
            let (source, replica) = (Arc::clone(&source), Arc::clone(&replica));
            let stopped = Arc::clone(&stopped);
            let mut calls = 0;
            move |name: &str| {
                let mut stopped = stopped.lock().unwrap();
                if stopped.is_none() && calls == point {
                    let files = (source.crash_files("crash"), replica.crash_files("crash"));
                    *stopped = Some((name.to_owned(), files));
                }
                calls += 1;
                match *stopped {
                    None => Ok(()),
                    // From here on nothing reaches the source.
                    Some(_) => Err(Error::Cancelled),
                }
            }
        };
        let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 1 << 16), hook));
        let options = all();
        let result = replica.create_subscription("sub", hooked, options.clone());
        let Some((name, files)) = stopped.lock().unwrap().take() else {
            result.unwrap();
            break;
        };
        drop(result);
        let when = format!("{crash:?} at point {point}, {name}");
        seen.insert(name);
        let config = replica.config().clone();
        let mut source = Arc::into_inner(source).unwrap();
        let mut replica = Arc::into_inner(replica).unwrap();
        if crash != Crash::Replica {
            source = TestDb::open_files(files.0, DbConfig::default());
        }
        if crash != Crash::Source {
            replica = TestDb::open_files(files.1, config);
        }
        recover(&source, &mut replica, &options, &when);
    }
    for name in [
        "identity",
        "slot_state",
        "snapshot",
        "begin",
        "rows",
        "end",
        "complete",
    ] {
        for side in ["before", "after"] {
            assert!(seen.contains(&format!("{side} {name}")), "{side} {name}");
        }
    }
}

#[test]
fn a_crash_of_the_replica_at_any_step_leaves_one_slot_and_a_complete_copy() {
    crash_at_every_point(Crash::Replica, true);
}

#[test]
fn a_crash_of_a_replica_that_does_not_sync_commits_loses_nothing() {
    crash_at_every_point(Crash::Replica, false);
}

#[test]
fn a_crash_of_the_source_at_any_step_leaves_one_slot_and_a_complete_copy() {
    crash_at_every_point(Crash::Source, true);
}

#[test]
fn a_crash_of_both_at_any_step_leaves_one_slot_and_a_complete_copy() {
    crash_at_every_point(Crash::Both, true);
}

#[test]
fn a_second_crash_while_starting_again_is_harmless() {
    let source = Arc::new(TestDb::new("again_source"));
    source.sql(TABLES);
    let replica = Arc::new(TestDb::new("again_replica"));
    let failing = |after: usize| {
        let mut calls = 0;
        Box::new(HookedSource::new(
            FramedSource::new(&source, 1 << 16),
            move |_: &str| {
                calls += 1;
                if calls > after {
                    Err(Error::Cancelled)
                } else {
                    Ok(())
                }
            },
        ))
    };
    let create = replica.create_subscription("sub", failing(8), all());
    assert!(matches!(create, Err(Error::Cancelled)));
    drop(create);
    let mut attempts = 0;
    while let Err(e) = replica.attach_subscription("sub", failing(attempts)) {
        assert!(matches!(e, Error::Cancelled), "{e}");
        assert!(source.list_cdc_slots().len() <= 1);
        attempts += 1;
    }
    assert!(attempts > 10, "{attempts}");
    assert_one_slot(&source, &replica, "sub", "after many attempts");
    assert_same(
        &source,
        &replica,
        &["a", "b", "empty"],
        "after many attempts",
    );
}

#[test]
fn a_failed_create_leaves_nothing_behind() {
    let source = TestDb::new("clean_source");
    source.sql(TABLES);
    let replica = TestDb::new("clean_replica");
    replica.sql(
        "CREATE TABLE empty (n BIGINT); CREATE TABLE other (n BIGINT);
         CREATE INDEX x_b_pkey ON other (n); CREATE INDEX x_a_pkey ON other (n);
         CREATE VIEW w_a AS SELECT n FROM other;",
    );
    let before = sorted_tables(&replica);
    let create = |name: &str, prefix: &str, options: SubscriptionOptions| {
        let options = SubscriptionOptions {
            name_prefix: prefix.into(),
            ..options
        };
        error(replica.create_subscription(name, framed(&source), options))
    };
    let taken = create("sub", "", all());
    assert!(
        matches!(&taken, Error::TableAlreadyExists(t) if t == "empty"),
        "{taken}"
    );
    let taken = create("sub", "", only(&["a", "empty"]));
    assert!(matches!(taken, Error::TableAlreadyExists(_)), "{taken}");
    create("sub", "w_", all());
    let taken = create("sub", "x_", all());
    assert!(matches!(taken, Error::IndexAlreadyExists(_)), "{taken}");
    create("sub", "", only(&["a", "missing"]));
    create("", "p_", all());
    create("sub", "p_", only(&[]));
    create("sub", "p_", only(&["a", "a"]));
    assert_eq!(sorted_tables(&replica), before);
    assert!(replica.subscription("sub").is_none());
    assert!(source.list_cdc_slots().is_empty());

    let options = SubscriptionOptions {
        name_prefix: "p_".into(),
        ..all()
    };
    let _sub = replica
        .create_subscription("sub", framed(&source), options)
        .unwrap();
    let again = create("sub", "q_", all());
    assert!(
        matches!(again, Error::SubscriptionAlreadyExists(_)),
        "{again}"
    );
    assert_one_slot(&source, &replica, "sub", "after failed attempts");
}

#[test]
fn a_full_catalog_page_fails_the_initial_copy_cleanly() {
    let source = TestDb::new("full_source");
    source.sql(TABLES);
    let small = DbConfig {
        page_size: 8192,
        ..config()
    };
    let replica = TestDb::with_config("full_replica", small);
    let column = || vec![ColumnDef::new("n", DataType::Int64, false)];
    // Tables of about 60 bytes until none fits any more.
    let mut fillers = 0;
    while replica
        .create_table(format!("filler_{fillers}"), column())
        .is_ok()
    {
        fillers += 1;
    }
    let mut failures = BTreeSet::new();
    let _sub = loop {
        let before = sorted_tables(&replica);
        match replica.create_subscription("sub", framed(&source), all()) {
            Ok(sub) => break sub,
            Err(e) => assert!(matches!(e, Error::PageFull { .. }), "{e}"),
        }
        failures.insert(replica.table_id(&before[0]).is_ok());
        assert_eq!(sorted_tables(&replica), before);
        assert!(replica.subscription("sub").is_none());
        assert!(source.list_cdc_slots().is_empty());
        fillers -= 1;
        replica.drop_table(&format!("filler_{fillers}")).unwrap();
    };
    assert!(!failures.is_empty());
    assert_one_slot(&source, &replica, "sub", "once there was room");
    assert_same(
        &source,
        &replica,
        &["a", "b", "empty"],
        "once there was room",
    );
}

/// Every way to change a copy through SQL. `v` is a view of it.
const WRITES: &[&str] = &[
    "INSERT INTO a VALUES (9, 'x')",
    "INSERT INTO a SELECT x, 'x' FROM b",
    "INSERT INTO a VALUES (1, 'x') ON CONFLICT DO NOTHING",
    "INSERT INTO a VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET name = 'x'",
    "UPDATE a SET name = 'x' WHERE id = 1",
    "UPDATE a SET name = 'x' WHERE id = 99",
    "DELETE FROM a WHERE id = 1",
    "DELETE FROM b",
    "MERGE INTO a USING own ON a.id = own.n WHEN MATCHED THEN DELETE",
    "TRUNCATE TABLE b",
    "TRUNCATE TABLE own, b",
    "DROP TABLE a",
    "ALTER TABLE a RENAME TO c",
    "ALTER TABLE a ADD COLUMN c BIGINT",
    "CREATE UNIQUE INDEX i ON b (x)",
    "INSERT INTO v VALUES (9, 'x')",
    "UPDATE v SET name = 'x' WHERE id = 1",
    "DELETE FROM v WHERE id = 1",
    "CREATE TRIGGER t2 INSTEAD OF DELETE ON fired FOR EACH ROW
         BEGIN DELETE FROM a WHERE id = OLD.n; END",
];

#[test]
fn nobody_but_the_subscription_changes_a_copy() {
    let source = TestDb::new("readonly_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("readonly_replica");
    let sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    replica.sql(
        "CREATE TABLE own (n BIGINT); INSERT INTO own VALUES (1), (2);
         CREATE VIEW v AS SELECT id, name FROM a;
         CREATE MATERIALIZED VIEW m REFRESH SYNC AS SELECT id, name FROM a;
         CREATE VIEW fired AS SELECT n FROM own;",
    );
    let trigger = "CREATE TRIGGER t INSTEAD OF INSERT ON fired FOR EACH ROW
        BEGIN INSERT INTO a VALUES (NEW.n, 'x'); END";
    assert!(is_read_only(run(&replica, trigger)));

    let check = |db: &Arc<Database>| {
        for sql in WRITES {
            let mut session = SqlSession::new(Arc::clone(db));
            let result = session.execute(sql);
            assert!(is_read_only(result), "{sql}");
            session.execute("BEGIN").unwrap();
            assert!(session.execute(sql).is_err(), "{sql} in a transaction");
            session.execute("ROLLBACK").unwrap();
        }
    };
    check(&replica);

    let (a, b) = (
        replica.table_id("a").unwrap(),
        replica.table_id("b").unwrap(),
    );
    let row = || vec![int(9), Value::Null];
    let first = RowId(1);
    let mut txn = replica.begin_owned_txn();
    assert!(is_read_only(txn.insert(a, row())));
    assert!(is_read_only(txn.update(a, first, &[(1, Value::Null)])));
    assert!(is_read_only(txn.delete(a, first)));
    for target in ["a", "v", "m"] {
        let delta = replica.delta(target, &[(vec![int(9), text("x")], 1)]);
        assert!(is_read_only(txn.apply_zset(&[delta])), "{target}");
    }
    // A refused call does not end the transaction, and its other tables stay writable.
    txn.insert(replica.table_id("own").unwrap(), vec![int(3)])
        .unwrap();
    txn.commit().unwrap();
    let mut txn = replica.begin_txn();
    assert!(is_read_only(txn.insert(b, row())));
    assert!(is_read_only(txn.update(b, RowId(1), &[(1, Value::Null)])));
    assert!(is_read_only(txn.delete(b, RowId(1))));
    drop(txn);

    let mut stream = replica.open_ingest_stream("s").unwrap();
    let delta = [replica.delta("a", &[(vec![int(9), text("x")], 1)])];
    assert!(is_read_only(stream.push(1, &delta)));
    assert_eq!(stream.position().unwrap().last_seq, 0);
    drop(stream);

    let column = ColumnDef::new("c", DataType::Int64, true);
    assert!(is_read_only(replica.alter_table_add_column(a, column)));
    assert!(is_read_only(replica.rename_table(a, "c".into())));
    assert!(is_read_only(replica.drop_table("a")));
    assert!(is_read_only(replica.truncate_table("b")));
    assert!(is_read_only(replica.create_index("i", b, vec![0], true)));
    assert!(replica.drop_index("a_pkey").is_err());

    assert_same(
        &source,
        &replica,
        &["a", "b", "empty"],
        "after refused writes",
    );
    drop(sub);
    replica.reopen();
    check(&replica);
    assert_same(&source, &replica, &["a", "b", "empty"], "after a reopen");
}

#[test]
fn a_prepared_statement_from_before_the_copy_cannot_write_it() {
    let source = TestDb::new("older_source");
    source.sql(TABLES);
    let replica = TestDb::new("older_replica");
    replica.sql("CREATE TABLE a (id BIGINT PRIMARY KEY, name VARCHAR)");
    let mut session = SqlSession::new(Arc::clone(&replica));
    let prepared = session.prepare("INSERT INTO a VALUES (50, 'x')").unwrap();
    replica.sql("DROP TABLE a");
    let _sub = replica
        .create_subscription("sub", framed(&source), only(&["a"]))
        .unwrap();
    assert!(session.execute_prepared(&prepared, &[]).is_err());
    assert_same(&source, &replica, &["a"], "after a prepared statement");
}

#[test]
fn a_copy_can_be_read_indexed_watched_and_maintained() {
    let source = TestDb::new("allowed_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("allowed_replica");
    let sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    replica.sql(
        "ALTER TABLE b ENABLE CDC; ALTER TABLE b DISABLE CDC;
         CREATE INDEX by_x ON b (x); DROP INDEX by_x; CREATE INDEX by_name ON a (name);
         CREATE VIEW v AS SELECT id FROM a;
         CREATE MATERIALIZED VIEW m REFRESH SYNC AS SELECT x, COUNT(*) AS n FROM b GROUP BY x;",
    );
    let rows = query(&replica, "SELECT id FROM a WHERE name = 'three'");
    assert_eq!(rows, [[int(3)]]);
    let a = replica.table_id("a").unwrap();
    replica
        .create_cdc_slot_with_snapshot("own", CdcSubscription::tables([a]))
        .unwrap();
    replica.vacuum(a).unwrap();
    replica.checkpoint().unwrap();
    drop(sub);
    replica.reopen();
    let rows = query(&replica, "SELECT x, n FROM m ORDER BY x");
    assert_eq!(rows, [ints(&[1, 2]), ints(&[2, 1])]);
    assert_same(&source, &replica, &["a", "b", "empty"], "after maintenance");
}

#[test]
fn a_copy_that_is_still_loading_cannot_be_used() {
    let source = TestDb::new("loading_source");
    source.sql(TABLES);
    let replica = Arc::new(TestDb::new("loading_replica"));
    replica.sql("CREATE TABLE own (n BIGINT)");
    let early = Arc::new(Mutex::new(Vec::new()));
    let checked = Arc::new(Mutex::new(0));
    let hook = {
        let (db, early, checked) = (
            Arc::clone(&replica),
            Arc::clone(&early),
            Arc::clone(&checked),
        );
        move |point: &str| {
            if !["after begin", "after rows", "after end"].contains(&point) {
                return Ok(());
            }
            *checked.lock().unwrap() += 1;
            for sql in [
                "SELECT * FROM a",
                "SELECT COUNT(*) FROM own, b",
                "SELECT n FROM own WHERE n IN (SELECT id FROM a)",
                "CREATE VIEW early AS SELECT id FROM a",
                "CREATE MATERIALIZED VIEW early AS SELECT id FROM a",
                "INSERT INTO own SELECT id FROM a",
            ] {
                assert!(is_not_ready(run(&db, sql)), "{sql} {point}");
            }
            assert!(run(&db, "INSERT INTO a VALUES (9, 'x')").is_err());
            assert!(is_read_only(run(&db, "DROP TABLE a")));
            let a = db.table_id("a").unwrap();
            let key = db.list_indexes(a).unwrap()[0].index_id;
            assert!(is_not_ready(db.create_index("early", a, vec![1], false)));
            let txn = db.begin_owned_txn();
            assert!(is_not_ready(txn.get(a, RowId(1))));
            assert!(is_not_ready(txn.scan_all_arrow(a, None).map(drop)));
            assert!(is_not_ready(txn.index_get(key, &[int(1)])));
            assert!(is_not_ready(txn.find_unique_conflict(key, &[int(1)])));
            early.lock().unwrap().push(txn);
            for scope in [CdcSubscription::tables([a]), CdcSubscription::AllTables] {
                let slot = db.create_cdc_slot_with_snapshot("early", scope);
                assert!(is_not_ready(slot.map(drop)));
            }
            assert!(is_not_ready(db.drop_subscription("sub", OnDrop::Drop)));
            assert!(db.list_cdc_slots().is_empty());
            Ok(())
        }
    };
    let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 1 << 16), hook));
    let _sub = replica.create_subscription("sub", hooked, all()).unwrap();
    assert_eq!(*checked.lock().unwrap(), 4);

    // These snapshots do not contain all rows, although the copy is complete now.
    let a = replica.table_id("a").unwrap();
    let mut early = early.lock().unwrap();
    let late = early.pop().unwrap();
    assert_eq!(rows(&late, "a"), source.rows("a"));
    for txn in early.drain(..) {
        assert!(is_not_ready(txn.scan_all_arrow(a, None).map(drop)));
    }
    assert_same(&source, &replica, &["a", "b", "empty"], "after loading");
}

#[test]
fn readers_and_writers_see_whole_copies_of_one_snapshot() {
    let source = TestDb::new("busy_source");
    source.sql(
        "CREATE TABLE x (id BIGINT PRIMARY KEY, n BIGINT NOT NULL);
         CREATE TABLE y (id BIGINT PRIMARY KEY, n BIGINT NOT NULL);
         INSERT INTO x SELECT i, 100 FROM generate_series(1, 200) AS g(i);
         INSERT INTO y SELECT i, 100 FROM generate_series(1, 200) AS g(i);",
    );
    const SUM: &str = "SELECT (SELECT SUM(n) FROM x) + (SELECT SUM(n) FROM y)";
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let done = &done;
        let source = &source;
        scope.spawn(move || {
            // Every commit keeps the sum over both tables.
            let mut rng = Rng(0x5eed);
            let mut session = SqlSession::new(Arc::clone(source));
            while !done.load(Ordering::Relaxed) {
                let (from, to) = (rng.below(200) + 1, rng.below(200) + 1);
                for sql in [
                    "BEGIN".into(),
                    format!("UPDATE x SET n = n - 1 WHERE id = {from}"),
                    format!("UPDATE y SET n = n + 1 WHERE id = {to}"),
                    "COMMIT".into(),
                ] {
                    if session.execute(&sql).is_err() {
                        // A commit fails if the slot was created since its transaction began.
                        let _ = session.execute("ROLLBACK");
                        break;
                    }
                }
            }
        });
        for round in 0..5 {
            let replica = small_loads(&format!("busy_replica_{round}"), false);
            let loaded = AtomicBool::new(false);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let mut session = SqlSession::new(Arc::clone(&replica));
                    let mut complete = false;
                    loop {
                        let last = loaded.load(Ordering::Acquire);
                        match session.execute(SUM) {
                            Ok(result) => {
                                let rows = match result {
                                    fdb::SqlResult::Query { rows, .. } => rows,
                                    other => panic!("{other:?}"),
                                };
                                assert_eq!(rows, [[int(40_000)]]);
                                complete = true;
                            }
                            // Before the copy starts there are no tables, and `y` comes last.
                            Err(_) => assert!(!complete, "it became unreadable"),
                        }
                        if last {
                            break;
                        }
                    }
                    assert!(complete);
                });
                let result = replica.create_subscription("sub", framed(source), all());
                loaded.store(true, Ordering::Release);
                drop(result.unwrap());
            });
            // The slot of this round would hold back the log.
            let sub = replica.attach_subscription("sub", framed(source)).unwrap();
            assert!(
                replica
                    .drop_subscription("sub", OnDrop::Keep)
                    .unwrap()
                    .is_none()
            );
            assert!(sub.entry().is_none());
            assert!(source.list_cdc_slots().is_empty());
        }
        done.store(true, Ordering::Relaxed);
    });
}

fn subscribe(
    replica: &TestDb,
    source: &TestDb,
    name: &str,
    options: SubscriptionOptions,
) -> Result<Subscription> {
    let options = SubscriptionOptions {
        name_prefix: format!("{name}_"),
        ..options
    };
    replica.create_subscription(name, framed(source), options)
}

#[test]
fn databases_cannot_copy_all_tables_of_each_other() {
    let [a, b, c] = ["cycle_a", "cycle_b", "cycle_c"].map(TestDb::new);
    a.sql("CREATE TABLE t (n BIGINT)");
    let own = invalid(subscribe(&a, &a, "own", only(&["t"])));
    assert!(own.contains("itself"), "{own}");
    let copy = a.crash("copy");
    invalid(subscribe(&copy, &a, "copy", all()));

    let from_a = subscribe(&b, &a, "from_a", all()).unwrap();
    let _from_b = subscribe(&c, &b, "from_b", all()).unwrap();
    assert_eq!(
        c.subscription("from_b").unwrap().upstream_ids,
        [a.database_id()]
    );
    for source in [&b, &c] {
        let reason = invalid(subscribe(&a, source, "back", all()));
        assert!(reason.contains("follows this database"), "{reason}");
    }
    assert!(b.list_cdc_slots().len() == 1 && c.list_cdc_slots().is_empty());

    // Single tables cannot multiply. But then `b` may no longer follow all tables of `a`.
    let _back = subscribe(&a, &c, "back", only(&["from_b_from_a_t"])).unwrap();
    drop(from_a);
    invalid(b.attach_subscription("from_a", framed(&a)));
    assert_eq!(
        b.subscription("from_a").unwrap().state,
        SubscriptionState::Active
    );
}

#[test]
fn attaching_checks_the_source_and_its_slot() {
    let source = TestDb::new("attach_source");
    source.sql(TABLES);
    let other = TestDb::new("attach_other");
    let replica = TestDb::new("attach_replica");
    let attach = |db: &TestDb| replica.attach_subscription("sub", framed(db));
    assert!(matches!(
        error(attach(&source)),
        Error::SubscriptionNotFound(_)
    ));
    let sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    assert!(invalid(attach(&source)).contains("already attached"));
    drop(sub);
    assert!(invalid(attach(&other)).contains("follows database"));
    drop(attach(&source).unwrap());

    // Somebody replaced the slot, then dropped it.
    let slot = source.list_cdc_slots().remove(0);
    source.drop_cdc_slot(&slot.name, slot.generation).unwrap();
    let latest = source.latest_commit_ts();
    let new = source
        .create_cdc_slot(&slot.name, latest + 1, CdcSubscription::AllTables)
        .unwrap();
    assert!(matches!(
        error(attach(&source)),
        Error::CdcStaleGeneration(_)
    ));
    source.drop_cdc_slot(&new.name, new.generation).unwrap();
    assert!(matches!(error(attach(&source)), Error::CdcSlotNotFound(_)));
    assert_same(&source, &replica, &["a", "b", "empty"], "without a slot");
}

#[test]
fn kept_copies_become_ordinary_tables() {
    let source = TestDb::new("keep_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("keep_replica");
    let missing = replica.drop_subscription("sub", OnDrop::Keep);
    assert!(matches!(missing, Err(Error::SubscriptionNotFound(_))));
    for attached in [true, false] {
        let options = SubscriptionOptions {
            name_prefix: format!("{attached}_"),
            ..all()
        };
        let sub = replica
            .create_subscription("sub", framed(&source), options)
            .unwrap();
        // Views, readers and local indexes do not keep the tables from becoming ordinary ones.
        replica.sql(&format!(
            "CREATE MATERIALIZED VIEW v_{attached} REFRESH SYNC AS SELECT id FROM {attached}_a"
        ));
        let reader = replica.begin_owned_txn();
        let sub = attached.then_some(sub);
        let left = replica.drop_subscription("sub", OnDrop::Keep).unwrap();
        drop(reader);
        if let Some(sub) = sub {
            assert!(left.is_none());
            assert!(sub.entry().is_none());
        } else {
            // Without a source, the slot remains and is named.
            let left = left.unwrap();
            assert_eq!(left.source_id, source.database_id());
            assert!(left.error.is_none());
            source
                .drop_cdc_slot(&left.slot_name, left.generation)
                .unwrap();
        }
        assert!(source.list_cdc_slots().is_empty());
        assert!(replica.subscription("sub").is_none());
        for reopened in [false, true] {
            if reopened {
                replica.reopen();
            }
            let table = format!("{attached}_a");
            assert_eq!(replica.rows(&table), source.rows("a"));
            replica.sql(&format!(
                "INSERT INTO {table} VALUES (9, 'x'); DELETE FROM {table} WHERE id = 9;
                 TRUNCATE TABLE {attached}_empty; CREATE UNIQUE INDEX u ON {table} (name);
                 DROP INDEX u;"
            ));
        }
    }
}

#[test]
fn dropped_copies_are_gone_unless_something_still_reads_them() {
    let source = TestDb::new("drop_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("drop_replica");
    let sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    replica.sql("CREATE TABLE own (n BIGINT); CREATE VIEW v AS SELECT x FROM b;");
    let refused = replica.drop_subscription("sub", OnDrop::Drop);
    assert!(refused.is_err());
    let reader = replica.begin_owned_txn();
    replica.sql("DROP VIEW v");
    assert!(replica.drop_subscription("sub", OnDrop::Drop).is_err());
    drop(reader);
    // Neither attempt changed anything.
    assert_one_slot(&source, &replica, "sub", "after refused drops");
    assert_same(
        &source,
        &replica,
        &["a", "b", "empty"],
        "after refused drops",
    );

    assert!(
        replica
            .drop_subscription("sub", OnDrop::Drop)
            .unwrap()
            .is_none()
    );
    assert!(source.list_cdc_slots().is_empty());
    drop(sub);
    replica.reopen();
    assert_eq!(sorted_tables(&replica), ["own"]);
    assert!(replica.subscription("sub").is_none());

    // The name can be used again, for a slot with another name.
    let sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    assert_eq!(sub.entry().unwrap().id.0, 2);
}

#[test]
fn a_slot_that_cannot_be_dropped_is_reported() {
    let source = TestDb::new("abandon_source");
    source.sql(TABLES);
    let replica = TestDb::new("abandon_replica");
    let mut done = false;
    let hook = move |point: &str| {
        done |= point == "after resume";
        match point {
            "before slot_state" if done => Err(Error::Cancelled),
            _ => Ok(()),
        }
    };
    let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 1 << 16), hook));
    let _sub = replica.create_subscription("sub", hooked, all()).unwrap();
    let left = replica
        .drop_subscription("sub", OnDrop::Drop)
        .unwrap()
        .unwrap();
    assert!(matches!(left.error, Some(Error::Cancelled)));
    assert!(replica.list_tables().is_empty());
    let slot = source.list_cdc_slots().remove(0);
    assert_eq!(
        (slot.name, slot.generation),
        (left.slot_name, left.generation)
    );
}

#[test]
fn an_incomplete_copy_can_be_dropped_but_not_kept() {
    let source = Arc::new(TestDb::new("partial_source"));
    source.sql(TABLES);
    let replica = TestDb::new("partial_replica");
    let mut broken = false;
    let hook = move |point: &str| {
        broken |= point == "after rows";
        if broken {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    };
    let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 1 << 16), hook));
    assert!(replica.create_subscription("sub", hooked, all()).is_err());
    assert_eq!(replica.list_tables().len(), 3);
    assert!(is_not_ready(replica.drop_subscription("sub", OnDrop::Keep)));
    assert!(is_not_ready(run(&replica, "SELECT * FROM a")));
    let left = replica
        .drop_subscription("sub", OnDrop::Drop)
        .unwrap()
        .unwrap();
    assert_eq!(source.list_cdc_slots()[0].name, left.slot_name);
    assert!(replica.list_tables().is_empty() && replica.subscription("sub").is_none());
}

/// A source that sends a wrong snapshot.
struct Lying<F> {
    inner: DatabaseSource,
    change: F,
}

impl<F: FnMut(SnapshotEvent) -> Vec<SnapshotEvent> + Send> ReplicationSource for Lying<F> {
    fn identity(&mut self) -> Result<fdb::SourceIdentity> {
        self.inner.identity()
    }
    fn slot_state(&mut self, slot: &str) -> Result<Option<fdb::SourceSlotState>> {
        self.inner.slot_state(slot)
    }
    fn snapshot(
        &mut self,
        slot: &str,
        scope: &ReplicationScope,
        sink: &mut dyn FnMut(SnapshotEvent) -> Result<()>,
    ) -> Result<()> {
        let change = &mut self.change;
        self.inner.snapshot(slot, scope, &mut |event| {
            change(event).into_iter().try_for_each(&mut *sink)
        })
    }
    fn complete_snapshot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.inner.complete_snapshot(slot, generation)
    }
    fn resume(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.inner.resume(slot, generation)
    }
    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>> {
        self.inner.next(timeout)
    }
    fn ack(&mut self, through_commit_ts: u64) -> Result<()> {
        self.inner.ack(through_commit_ts)
    }
    fn drop_slot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.inner.drop_slot(slot, generation)
    }
}

#[test]
fn a_wrong_snapshot_is_refused() {
    use SnapshotEvent::{Begin, End, Rows};
    type Lie = fn(SnapshotEvent) -> Vec<SnapshotEvent>;
    fn weigh(event: SnapshotEvent, weight: i64) -> Vec<SnapshotEvent> {
        match event {
            Rows { relation, rows } => {
                let weights = Int64Array::from_value(weight, rows.num_rows());
                let rows = ExecBatch::with_weights(rows.batch.clone(), weights).unwrap();
                vec![Rows { relation, rows }]
            }
            event => vec![event],
        }
    }
    fn begin(event: SnapshotEvent, change: impl FnOnce(&mut SnapshotEvent)) -> Vec<SnapshotEvent> {
        let mut event = event;
        if matches!(event, Begin { .. }) {
            change(&mut event);
        }
        vec![event]
    }
    let lies: &[(&str, Lie)] = &[
        ("no begin", |e| {
            if matches!(e, Begin { .. }) {
                vec![]
            } else {
                vec![e]
            }
        }),
        ("two begins", |e| {
            if matches!(e, Begin { .. }) {
                vec![e.clone(), e]
            } else {
                vec![e]
            }
        }),
        ("no end", |e| {
            if matches!(e, End { .. }) {
                vec![]
            } else {
                vec![e]
            }
        }),
        ("two ends", |e| {
            if matches!(e, End { .. }) {
                vec![e.clone(), e]
            } else {
                vec![e]
            }
        }),
        ("missing rows", |e| {
            if matches!(e, Rows { .. }) {
                vec![]
            } else {
                vec![e]
            }
        }),
        ("repeated rows", |e| {
            // `b` has no key that would notice it.
            match &e {
                Rows {
                    relation: RelationId::Table(TableId(2)),
                    ..
                } => vec![e.clone(), e],
                _ => vec![e],
            }
        }),
        ("negative weights", |e| weigh(e, -1)),
        ("weight 0", |e| weigh(e, 0)),
        ("huge weights", |e| weigh(e, i64::MAX)),
        ("another source", |e| {
            begin(e, |e| {
                if let Begin { source_id, .. } = e {
                    source_id.0[0] ^= 1
                }
            })
        }),
        ("generation 0", |e| {
            begin(e, |e| {
                if let Begin {
                    slot_generation, ..
                } = e
                {
                    *slot_generation = 0
                }
            })
        }),
        ("missing relation", |e| {
            begin(e, |e| {
                if let Begin { relations, .. } = e {
                    relations.pop();
                }
            })
        }),
        ("repeated relation", |e| {
            begin(e, |e| {
                if let Begin { relations, .. } = e {
                    relations.push(relations[0].clone())
                }
            })
        }),
        ("repeated ID", |e| {
            begin(e, |e| {
                if let Begin { relations, .. } = e {
                    relations[1].relation = relations[0].relation
                }
            })
        }),
        ("view in a scope of tables", |e| {
            begin(e, |e| {
                if let Begin { relations, .. } = e {
                    relations[0].relation = RelationId::View(fdb::ViewId(1))
                }
            })
        }),
        ("other name", |e| {
            begin(e, |e| {
                if let Begin { relations, .. } = e {
                    relations[0].name = "other".into()
                }
            })
        }),
        ("other column type", |e| {
            begin(e, |e| {
                if let Begin { relations, .. } = e {
                    relations[1].columns[0].data_type = DataType::VarChar
                }
            })
        }),
        ("missing column", |e| {
            begin(e, |e| {
                if let Begin { relations, .. } = e {
                    relations[1].columns.pop();
                }
            })
        }),
        ("key without its column", |e| {
            begin(e, |e| {
                if let Begin { relations, .. } = e {
                    relations[1].primary_key = vec![9]
                }
            })
        }),
    ];
    let source = TestDb::new("lie_source");
    source.sql(TABLES);
    let replica = TestDb::new("lie_replica");
    for (what, lie) in lies {
        let lying = Box::new(Lying {
            inner: DatabaseSource::new(Arc::clone(&source)),
            change: *lie,
        });
        let created = replica.create_subscription("sub", lying, only(&["a", "b"]));
        assert!(created.is_err(), "{what}");
        assert!(replica.list_tables().is_empty(), "{what}");
        assert!(replica.subscription("sub").is_none(), "{what}");
        assert!(source.list_cdc_slots().is_empty(), "{what}");
    }
}

/// Read one commit from `source`, with the changes of all its parts.
fn next_commit(source: &mut dyn ReplicationSource) -> (u64, usize, Vec<FrameEntry>) {
    let (mut parts, mut entries) = (0, Vec::new());
    loop {
        match source
            .next(Duration::from_secs(20))
            .unwrap()
            .expect("a change")
        {
            SourceEvent::CommitPart(part) => {
                assert_eq!(part.part, parts);
                parts += 1;
                entries.extend(part.entries);
                if part.last {
                    return (part.commit_ts, parts as usize, entries);
                }
            }
            SourceEvent::Progress { .. } => assert_eq!(parts, 0),
        }
    }
}

fn sum(entries: &[FrameEntry]) -> ZSet<fdb::RowTuple> {
    let mut sum = ZSet::new();
    for entry in entries {
        let (FrameEntry::Table { delta, .. } | FrameEntry::View { delta, .. }) = entry else {
            panic!("no rows: {entry:?}");
        };
        let batch =
            ArrowZSetBatch::new(delta.batch.clone(), delta.weights.clone().unwrap()).unwrap();
        sum.add_assign(&batch.to_zset().unwrap());
    }
    sum
}

#[test]
fn a_database_delivers_every_later_change_until_it_is_acknowledged() {
    let mut db = TestDb::new("follow_source");
    db.sql("CREATE TABLE t (n BIGINT NOT NULL)");
    db.sql("CREATE MATERIALIZED VIEW v REFRESH SYNC AS SELECT n * 2 AS m FROM t");
    db.sql("INSERT INTO t VALUES (1)");
    let view_scope = view("v", None, &[]).scope;
    for (slot, scope) in [
        ("tables", ReplicationScope::AllTables),
        ("view", view_scope),
    ] {
        let is_view = slot == "view";
        let mut source = FramedSource::new(&db, 1 << 16);
        source.snapshot(slot, &scope, &mut |_| Ok(())).unwrap();
        let state = source.slot_state(slot).unwrap().unwrap();
        assert!(state.bootstrap_pending && !state.expired);
        assert!(source.resume(slot, state.generation).is_err());
        assert!(
            source
                .complete_snapshot(slot, state.generation + 1)
                .is_err()
        );
        for _ in 0..2 {
            source.complete_snapshot(slot, state.generation).unwrap();
        }
        assert!(source.next(Duration::ZERO).is_err(), "nothing was resumed");
        assert!(source.resume(slot, state.generation + 1).is_err());
        source.resume(slot, state.generation).unwrap();

        // More rows than one batch of a view has.
        db.sql("INSERT INTO t SELECT x + 1000 FROM generate_series(1, 20000) AS g(x)");
        let commit_ts = db.latest_commit_ts();
        let factor = if is_view { 2 } else { 1 };
        let expected: Vec<_> = (1001..=21000).map(|n| (ints(&[n * factor]), 1)).collect();
        for _ in 0..2 {
            // Without an acknowledgement it comes again.
            source.resume(slot, state.generation).unwrap();
            let (ts, parts, entries) = next_commit(&mut source);
            assert_eq!((ts, sum(&entries)), (commit_ts, zset(&expected)));
            assert_eq!(parts > 2, is_view, "{parts}");
        }
        source.ack(commit_ts).unwrap();
        db.sql("DELETE FROM t WHERE n > 1");
        let (ts, _, entries) = next_commit(&mut source);
        assert_eq!(ts, db.latest_commit_ts());
        assert_eq!(sum(&entries), sum_negated(&expected));
        let state = source.slot_state(slot).unwrap().unwrap();
        assert_eq!(state.acked_commit_ts, commit_ts);

        if !is_view {
            db.sql("CREATE TABLE later (k BIGINT PRIMARY KEY)");
            let (_, _, entries) = next_commit(&mut source);
            assert!(matches!(entries[..], [FrameEntry::Ddl(_)]));
            db.sql("DROP TABLE later");
        }
        assert!(source.drop_slot(slot, state.generation + 1).is_err());
        for _ in 0..2 {
            source.drop_slot(slot, state.generation).unwrap();
        }
        assert!(source.slot_state(slot).unwrap().is_none());
    }
    db.reopen();
}

fn sum_negated(rows: &[(Vec<Value>, i64)]) -> ZSet<fdb::RowTuple> {
    let negated: Vec<_> = rows.iter().map(|(row, w)| (row.clone(), -w)).collect();
    zset(&negated)
}

#[test]
fn a_slot_whose_history_is_gone_is_reported_as_expired() {
    let db = TestDb::new("expired_source");
    db.sql("CREATE TABLE t (n BIGINT NOT NULL)");
    let replica = TestDb::new("expired_replica");
    drop(
        replica
            .create_subscription("sub", framed(&db), only(&["t"]))
            .unwrap(),
    );
    db.update_cdc_config(|cdc| {
        cdc.segment_size_bytes = 4096;
        cdc.max_retention_bytes = 8192;
    })
    .unwrap();
    for n in 0..200 {
        db.sql(&format!("INSERT INTO t VALUES ({n})"));
    }
    db.checkpoint().unwrap();
    let slot = replica.subscription("sub").unwrap().slot_name;
    let mut source = DatabaseSource::new(Arc::clone(&db));
    assert!(source.slot_state(&slot).unwrap().unwrap().expired);
    let attach = error(replica.attach_subscription("sub", framed(&db)));
    assert!(matches!(attach, Error::CdcSlotExpired { .. }), "{attach}");
}
