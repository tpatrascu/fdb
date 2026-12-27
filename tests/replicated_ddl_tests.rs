//! Subscriptions whose source changes its schema, and what happens after failures: which ones are
//! tried again, which ones halt, and that both continue once the cause is gone.

mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fdb::ingest::{CommitPart, FrameEntry, RelationId};
use fdb::{
    CdcDdlEvent, ColumnDef, DataType, Database, DatabaseSource, DbConfig, Error, OnDrop,
    ReplicationScope, Result, SourceEvent, SqlSession, StepOutcome, Subscription,
    SubscriptionActivity, SubscriptionOptions, TableId,
};
use support::source::*;
use support::*;

const TABLES: &str = "CREATE TABLE a (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL);
    CREATE TABLE b (x BIGINT NOT NULL, y DOUBLE);
    INSERT INTO a VALUES (1, 1), (2, 2), (3, 1);
    INSERT INTO b VALUES (1, 0.5), (1, 0.5), (2, NULL);";
const LONG: Option<Duration> = Some(Duration::from_secs(60));

/// Columns, primary key and sorted rows of every table by name.
type Contents = BTreeMap<String, (Vec<ColumnDef>, Vec<usize>, Vec<String>)>;

/// The tables whose names start with `prefix`, without it.
fn contents(db: &Arc<Database>, prefix: &str) -> Contents {
    let tables = db.list_tables();
    let names = tables.iter().filter_map(|name| name.strip_prefix(prefix));
    names
        .map(|name| {
            let full = format!("{prefix}{name}");
            let id = db.table_id(&full).unwrap();
            let indexes = db.list_indexes(id).unwrap();
            let key = indexes.into_iter().find(|index| index.is_primary);
            let key = key.map_or(vec![], |index| index.column_indices);
            let rows = sorted(db, &format!("SELECT * FROM {full}"));
            (
                name.into(),
                (db.table_schema(id).unwrap().columns, key, rows),
            )
        })
        .collect()
}

fn prefixed(options: SubscriptionOptions, prefix: &str) -> SubscriptionOptions {
    SubscriptionOptions {
        name_prefix: prefix.into(),
        ..options
    }
}

/// `drain` until nothing is retried any more.
fn catch_up(sub: &mut Subscription) -> Vec<StepOutcome> {
    let began = Instant::now();
    let mut all = Vec::new();
    loop {
        all.extend(drain(sub).unwrap());
        if all.last() != Some(&StepOutcome::Retrying) {
            return all;
        }
        all.pop();
        assert!(began.elapsed() < Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn schema_changes(outcomes: &[StepOutcome]) -> usize {
    let changed = |o: &&StepOutcome| matches!(o, StepOutcome::SchemaChanged { .. });
    outcomes.iter().filter(changed).count()
}

fn retrying(db: &Database) -> String {
    let status = status(db);
    assert_eq!(status.activity, SubscriptionActivity::Retrying);
    status.last_error.unwrap()
}

fn halted(db: &Database) -> String {
    let status = status(db);
    assert_eq!(status.activity, SubscriptionActivity::Halted);
    status.last_error.unwrap()
}

fn assert_recovered(db: &Database) {
    let status = status(db);
    assert_eq!(status.activity, SubscriptionActivity::Running);
    assert_eq!((status.last_error, status.failed_commit_ts), (None, None));
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let began = Instant::now();
    while !done() {
        assert!(began.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn every_change_of_the_schema_is_repeated() {
    let mut source = TestDb::new("each_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("each_replica");
    let mut sub = replica
        .create_subscription("sub", framed(&source), prefixed(all(), "c_"))
        .unwrap();
    // How many changes of the schema each script has.
    let scripts = [
        (
            "CREATE TABLE n (k VARCHAR, j BIGINT, PRIMARY KEY (j, k))",
            1,
        ),
        ("INSERT INTO n VALUES ('x', 1), ('y', 1)", 0),
        (
            "CREATE TABLE plain (v DOUBLE[]); INSERT INTO plain VALUES (NULL)",
            1,
        ),
        ("ALTER TABLE a ADD COLUMN extra VARCHAR", 1),
        (
            "ALTER TABLE a ADD COLUMN price BIGINT NOT NULL DEFAULT 7",
            1,
        ),
        (
            "INSERT INTO a VALUES (4, 4, 'four', 4); UPDATE a SET grp = 9 WHERE id = 1",
            0,
        ),
        ("DELETE FROM a WHERE id = 2", 0),
        // Two tables swap their names.
        (
            "ALTER TABLE a RENAME TO t; ALTER TABLE b RENAME TO a; ALTER TABLE t RENAME TO b",
            3,
        ),
        (
            "INSERT INTO a VALUES (5, 5.5); DELETE FROM b WHERE id = 4",
            0,
        ),
        // The copy of the first `a` still has an index with the usual name for this one.
        ("ALTER TABLE a RENAME TO z", 1),
        (
            "CREATE TABLE a (id BIGINT, CONSTRAINT other PRIMARY KEY (id)); INSERT INTO a VALUES (8)",
            1,
        ),
        (
            "TRUNCATE TABLE b; ALTER TABLE b ADD COLUMN more BIGINT DEFAULT 3",
            1,
        ),
        ("INSERT INTO b VALUES (1, 1, 'x', 1, 1)", 0),
        // The same name, but another table.
        (
            "DROP TABLE a; CREATE TABLE a (other VARCHAR); INSERT INTO a VALUES ('new')",
            2,
        ),
        (
            "DROP TABLE a; DROP TABLE b; DROP TABLE n; DROP TABLE z; DROP TABLE plain",
            5,
        ),
        (
            "CREATE TABLE last (n BIGINT PRIMARY KEY); INSERT INTO last VALUES (1)",
            1,
        ),
    ];
    let mut rounds = 0;
    for (script, changes) in scripts {
        source.sql(script);
        let outcomes = catch_up(&mut sub);
        assert_eq!(schema_changes(&outcomes), changes, "{script}");
        assert_eq!(contents(&source, ""), contents(&replica, "c_"), "{script}");
        let entry = sub.entry().unwrap();
        assert_eq!(entry.relations.len(), source.list_tables().len());
        for relation in &entry.relations {
            let RelationId::Table(id) = relation.source else {
                panic!("{relation:?}");
            };
            let version = source.table_schema_version(id).unwrap();
            assert_eq!(relation.source_version, version, "{script}");
        }
        assert_eq!(status(&replica).position, source.latest_commit_ts());
        rounds += 1;
        if rounds % 3 == 0 {
            drop(sub);
            replica.reopen();
            source.reopen();
            assert_eq!(contents(&source, ""), contents(&replica, "c_"), "{script}");
            sub = replica.attach_subscription("sub", framed(&source)).unwrap();
        }
    }
    // Only the subscription may change the new tables.
    let write = SqlSession::new(Arc::clone(&replica)).execute("DELETE FROM c_last");
    assert!(matches!(write, Err(Error::ReplicatedTableReadOnly { .. })));
    assert!(
        replica
            .drop_subscription("sub", OnDrop::Drop)
            .unwrap()
            .is_none()
    );
    assert!(replica.list_tables().is_empty());
}

/// One random statement on tables named `t0` to `t4`. Many of them fail, which is fine.
fn random_statement(rng: &mut Rng, step: usize) -> String {
    let (table, other) = (rng.below(5), rng.below(5));
    match rng.below(14) {
        0 => format!(
            "CREATE TABLE t{table} (id BIGINT, n BIGINT DEFAULT 1, CONSTRAINT k{step} PRIMARY KEY (id))"
        ),
        1 => format!("CREATE TABLE t{table} (id BIGINT NOT NULL, n BIGINT)"),
        2 => format!("ALTER TABLE t{table} ADD COLUMN c{step} BIGINT NOT NULL DEFAULT {step}"),
        3 => format!("ALTER TABLE t{table} RENAME TO t{other}"),
        4 => format!("DROP TABLE t{table}"),
        5 => format!("TRUNCATE TABLE t{table}"),
        6 => format!("DELETE FROM t{table} WHERE id % 3 = 0"),
        7 | 8 => format!("UPDATE t{table} SET n = {step} WHERE id % 4 = {other}"),
        _ => format!(
            "INSERT INTO t{table} (id, n) SELECT {step} * 10 + i, i FROM generate_series(1, 4) AS g(i)"
        ),
    }
}

#[test]
fn copies_equal_the_source_at_every_commit_while_the_schema_changes() {
    for seed in 101..=104 {
        println!("seed {seed}");
        let mut rng = Rng(seed);
        // How many steps follow one of these depends on timing. The statements must not.
        let mut detach = Rng(seed + 1_000);
        let source = TestDb::new(&format!("mixed_source_{seed}"));
        source.sql("CREATE TABLE t0 (id BIGINT PRIMARY KEY, n BIGINT)");
        let mut middle = TestDb::new(&format!("mixed_middle_{seed}"));
        let last = TestDb::new(&format!("mixed_last_{seed}"));
        let mut near = middle
            .create_subscription("sub", framed(&source), prefixed(all(), "m_"))
            .unwrap();
        let mut far = last
            .create_subscription("sub", framed(&middle), all())
            .unwrap();
        let mut history = BTreeMap::from([(source.latest_commit_ts(), contents(&source, ""))]);
        let mut session = SqlSession::new(Arc::clone(&source));
        let mut changes = 0;
        for round in 0..15 {
            for step in 0..12 {
                let _ = session.execute(&random_statement(&mut rng, round * 100 + step));
                history.insert(source.latest_commit_ts(), contents(&source, ""));
            }
            while status(&middle).position < source.latest_commit_ts() {
                let outcome = near.step(Duration::from_secs(20)).unwrap();
                changes += schema_changes(&[outcome]);
                let position = status(&middle).position;
                let (_, expected) = history.range(..=position).next_back().unwrap();
                assert_eq!(
                    &contents(&middle, "m_"),
                    expected,
                    "round {round} at {position}"
                );
                if detach.below(20) == 0 {
                    // The source has to send commits again.
                    drop(near);
                    near = middle.attach_subscription("sub", framed(&source)).unwrap();
                }
            }
            catch_up(&mut far);
            assert_eq!(
                contents(&last, "m_"),
                contents(&source, ""),
                "round {round}"
            );
            if round == 7 {
                drop((near, far));
                middle.reopen();
                near = middle.attach_subscription("sub", framed(&source)).unwrap();
                far = last.attach_subscription("sub", framed(&middle)).unwrap();
            }
        }
        assert!(changes >= 15, "{changes}");
    }
}

#[test]
fn listed_tables_are_followed_by_identity() {
    let source = TestDb::new("listed_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("listed_replica");
    let scope = ReplicationScope::Tables(vec![
        ("a".into(), Some("grp > 1".into())),
        ("b".into(), None),
    ]);
    let mut sub = replica
        .create_subscription("sub", framed(&source), SubscriptionOptions::new(scope))
        .unwrap();
    let rows = |sql: &str| sorted(&source, sql);
    // A transaction that wrote before the column existed.
    let mut open = SqlSession::new(Arc::clone(&source));
    open.execute("BEGIN").unwrap();
    open.execute("INSERT INTO a VALUES (7, 7)").unwrap();
    source.sql("ALTER TABLE a ADD COLUMN extra BIGINT NOT NULL DEFAULT 5");
    open.execute("COMMIT").unwrap();
    source.sql("CREATE TABLE unrelated (n BIGINT); INSERT INTO a VALUES (8, 0, 0), (9, 9, 9)");
    assert_eq!(schema_changes(&catch_up(&mut sub)), 1);
    let expected = rows("SELECT * FROM a WHERE grp > 1");
    assert_eq!(expected.len(), 3);
    assert_eq!(sorted(&replica, "SELECT * FROM a"), expected);

    // The new `a` is another table.
    source.sql(
        "ALTER TABLE a RENAME TO old; CREATE TABLE a (n BIGINT); INSERT INTO a VALUES (1);
         UPDATE old SET grp = grp + 1; DROP TABLE unrelated",
    );
    assert_eq!(schema_changes(&catch_up(&mut sub)), 1);
    assert_eq!(replica.list_tables(), ["b", "old"]);
    let expected = rows("SELECT * FROM old WHERE grp > 1");
    assert_eq!(sorted(&replica, "SELECT * FROM old"), expected);

    // Without any table left, it still follows.
    source.sql("INSERT INTO old VALUES (20, 20, 20); DROP TABLE old; DROP TABLE b");
    assert_eq!(schema_changes(&catch_up(&mut sub)), 2);
    assert!(replica.list_tables().is_empty());
    assert!(sub.entry().unwrap().relations.is_empty());
    drop(sub);
    replica.reopen();
    let mut sub = replica.attach_subscription("sub", framed(&source)).unwrap();
    source.sql("INSERT INTO a VALUES (2)");
    catch_up(&mut sub);
    assert_eq!(status(&replica).position, source.latest_commit_ts());
    replica.drop_subscription("sub", OnDrop::Keep).unwrap();
    assert!(source.list_cdc_slots().is_empty());
}

/// Stop at every call to the source while it changes its schema, continue with the files both
/// databases had at that point, and compare. The calls before and after an event are the ones
/// around the moment where it is applied.
fn crash_at_every_point(crash_source: bool, sync_on_commit: bool) {
    const STEPS: [&str; 6] = [
        "CREATE TABLE n (k BIGINT PRIMARY KEY, v BIGINT)",
        "INSERT INTO n VALUES (1, 1)",
        "ALTER TABLE a ADD COLUMN extra BIGINT NOT NULL DEFAULT 4",
        "ALTER TABLE a RENAME TO c",
        "DROP TABLE b",
        "UPDATE c SET extra = 5 WHERE id = 1",
    ];
    let test = format!("ddl_crash_{crash_source}_{sync_on_commit}");
    let config = DbConfig {
        sync_on_commit,
        ..DbConfig::default()
    };
    let mut positions = std::collections::BTreeSet::new();
    for point in 0.. {
        let open = |name: &str| {
            let name = format!("{test}_{name}");
            Arc::new(TestDb::with_config(&name, config.clone()))
        };
        let (source, replica) = (open("source"), open("replica"));
        source.sql(TABLES);
        drop(
            replica
                .create_subscription("sub", framed(&source), prefixed(all(), "c_"))
                .unwrap(),
        );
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
                stopped.as_ref().map_or(Ok(()), |_| Err(Error::Cancelled))
            }
        };
        let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 256), hook));
        let run = || -> Result<()> {
            let mut sub = replica.attach_subscription("sub", hooked)?;
            for step in STEPS {
                source.sql(step);
                drain(&mut sub)?;
            }
            Ok(())
        };
        let result = run();
        let Some((name, files)) = stopped.lock().unwrap().take() else {
            result.unwrap();
            assert_eq!(contents(&source, ""), contents(&replica, "c_"));
            break;
        };
        assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
        let when = format!("{test} at point {point}, {name}");
        let mut source = Arc::into_inner(source).unwrap();
        drop(Arc::into_inner(replica).unwrap());
        if crash_source {
            source = TestDb::open_files(files.0, config.clone());
        }
        let mut replica = TestDb::open_files(files.1, config.clone());
        let entry = replica.subscription("sub").unwrap();
        positions.insert(entry.relations.len() * 10 + contents(&replica, "c_").len());
        // Every copy has its mapping and the other way round.
        assert_eq!(entry.relations.len(), replica.list_tables().len(), "{when}");
        for reopened in [false, true] {
            if reopened {
                replica.reopen();
                source.sql("ALTER TABLE late ADD COLUMN m BIGINT DEFAULT 2");
            } else {
                source.sql("CREATE TABLE late (n BIGINT); INSERT INTO late VALUES (1)");
            }
            let mut sub = replica
                .attach_subscription("sub", framed(&source))
                .unwrap_or_else(|e| panic!("{when}: {e}"));
            drain(&mut sub).unwrap_or_else(|e| panic!("{when}: {e}"));
            assert_eq!(contents(&source, ""), contents(&replica, "c_"), "{when}");
            assert_eq!(source.list_cdc_slots().len(), 1, "{when}");
            assert_eq!(acked(&source), source.latest_commit_ts(), "{when}");
            assert_eq!(status(&replica).position, acked(&source), "{when}");
        }
    }
    // The copies had two and three tables when it crashed.
    assert!(positions.len() >= 2, "{positions:?}");
}

#[test]
fn a_crash_of_the_replica_around_a_schema_change_applies_it_once() {
    crash_at_every_point(false, true);
}

#[test]
fn a_crash_of_a_replica_that_does_not_sync_commits_applies_schema_changes_once() {
    crash_at_every_point(false, false);
}

#[test]
fn a_crash_of_both_around_a_schema_change_applies_it_once() {
    crash_at_every_point(true, true);
}

#[test]
fn a_crash_of_two_databases_that_do_not_sync_commits_applies_schema_changes_once() {
    crash_at_every_point(true, false);
}

#[test]
fn a_dropped_table_waits_for_the_transactions_on_the_copy() {
    let source = TestDb::new("blocked_source");
    source.sql(TABLES);
    let replica = TestDb::new("blocked_replica");
    let block = Arc::new(AtomicBool::new(false));
    let hook = {
        let block = Arc::clone(&block);
        move |point: &str| {
            if point == "before next" && block.load(Ordering::SeqCst) {
                return Err(Error::Io(std::io::Error::other("transient obstacle")));
            }
            Ok(())
        }
    };
    let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 1 << 16), hook));
    let mut sub = replica.create_subscription("sub", hooked, all()).unwrap();
    // FI-27: an open read-only snapshot on the replica no longer blocks replicated `DROP TABLE`.
    let reader = replica.begin_owned_txn();
    let b_id = replica.table_id("b").unwrap();
    let held_batches = reader.scan_all_arrow(b_id, None).unwrap();
    let before_rows: usize = held_batches
        .iter()
        .map(|b| b.filter_visible().unwrap().num_rows())
        .sum();
    assert!(before_rows > 0);
    source.sql(
        "ALTER TABLE a ADD COLUMN c BIGINT; ALTER TABLE a RENAME TO d; CREATE TABLE e (n BIGINT)",
    );
    assert_eq!(schema_changes(&drain(&mut sub).unwrap()), 3);
    source.sql("DROP TABLE b");
    assert_eq!(schema_changes(&drain(&mut sub).unwrap()), 1);
    assert!(!replica.table_exists("b"));
    assert!(matches!(
        reader.scan_all_arrow(b_id, None),
        Err(Error::TableIdNotFound(_))
    ));
    // Already-opened Arrow batches remain readable while `reader` pins the deferred drop's pages.
    assert_eq!(
        held_batches
            .iter()
            .map(|b| b.filter_visible().unwrap().num_rows())
            .sum::<usize>(),
        before_rows
    );
    drop(held_batches);
    drop(reader);
    replica.checkpoint().unwrap();

    // A transient retryable error transitions the subscription to `Retrying`, preserves status
    // across retries, and catches up cleanly once cleared.
    block.store(true, Ordering::SeqCst);
    source.sql("INSERT INTO d VALUES (9, 9, 9)");
    let latest = source.latest_commit_ts();
    for _ in 0..2 {
        let began = Instant::now();
        let outcome = loop {
            match sub.step(Duration::from_millis(80)).unwrap() {
                StepOutcome::Skipped { .. } => {}
                outcome => break outcome,
            }
        };
        assert_eq!(outcome, StepOutcome::Retrying);
        assert!(began.elapsed() < Duration::from_secs(5));
        let error = retrying(&replica);
        assert!(error.contains("transient obstacle"), "{error}");
    }
    let row = query(&replica, "SHOW SUBSCRIPTIONS").remove(0);
    assert_eq!(row[1], text("Retrying"));

    let worker = sub.spawn().unwrap();
    let short = Some(Duration::from_millis(300));
    assert!(
        !replica
            .wait_for_source_commit("sub", latest, short)
            .unwrap()
    );
    assert!(!worker.is_finished());
    for _ in 0..50 {
        retrying(&replica);
        std::thread::sleep(Duration::from_millis(1));
    }
    block.store(false, Ordering::SeqCst);
    assert!(replica.wait_for_source_commit("sub", latest, LONG).unwrap());
    assert_eq!(contents(&source, ""), contents(&replica, ""));
    assert_recovered(&replica);
    worker.stop().unwrap();
}

#[test]
fn the_status_stays_while_an_attempt_is_repeated() {
    let source = TestDb::new("steady_source");
    source.sql(TABLES);
    let replica = Arc::new(TestDb::new("steady_replica"));
    // What everybody sees once the source is connected again, but the commit is not applied yet.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let block = Arc::new(AtomicBool::new(false));
    let hook = {
        let (replica, seen, block) = (
            Arc::downgrade(&replica),
            Arc::clone(&seen),
            Arc::clone(&block),
        );
        move |point: &str| {
            if point == "before next" {
                if let Some(replica) = replica.upgrade() {
                    let status = status(&replica);
                    let known = (status.activity, status.last_error.is_some());
                    seen.lock().unwrap().push(known);
                }
                if block.load(Ordering::SeqCst) {
                    return Err(Error::Io(std::io::Error::other("steady obstacle")));
                }
            }
            Ok(())
        }
    };
    let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 1 << 16), hook));
    let mut sub = replica.create_subscription("sub", hooked, all()).unwrap();
    block.store(true, Ordering::SeqCst);
    source.sql("DROP TABLE b");
    assert_eq!(drain(&mut sub).unwrap(), [StepOutcome::Retrying]);
    seen.lock().unwrap().clear();
    let outcome = sub.step(Duration::from_millis(200)).unwrap();
    assert_eq!(outcome, StepOutcome::Retrying);
    let repeated = std::mem::take(&mut *seen.lock().unwrap());
    assert!(!repeated.is_empty());
    let expected = (SubscriptionActivity::Retrying, true);
    assert!(repeated.iter().all(|s| *s == expected), "{repeated:?}");
    block.store(false, Ordering::SeqCst);
    assert_eq!(schema_changes(&catch_up(&mut sub)), 1);
    assert_recovered(&replica);
}

#[test]
fn a_worker_ends_soon_while_it_waits_to_try_again() {
    let source = TestDb::new("ends_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("ends_replica");
    let block = Arc::new(AtomicBool::new(true));
    let make_source = |source: &TestDb, block: &Arc<AtomicBool>| {
        let block = Arc::clone(block);
        Box::new(HookedSource::new(
            FramedSource::new(source, 1 << 16),
            move |point: &str| {
                if point == "before next" && block.load(Ordering::SeqCst) {
                    return Err(Error::Io(std::io::Error::other("waiting")));
                }
                Ok(())
            },
        ))
    };
    let start = |replica: &TestDb, block: &Arc<AtomicBool>| {
        let sub = replica
            .attach_subscription("sub", make_source(&source, block))
            .unwrap();
        let worker = sub.spawn().unwrap();
        // Long enough for a delay of more than a second.
        until("retrying", || {
            status(replica).activity == SubscriptionActivity::Retrying
        });
        std::thread::sleep(Duration::from_millis(1500));
        retrying(replica);
        worker
    };
    drop(
        replica
            .create_subscription("sub", framed(&source), all())
            .unwrap(),
    );
    source.sql("DROP TABLE b");

    let worker = start(&replica, &block);
    let began = Instant::now();
    worker.stop().unwrap();
    assert!(began.elapsed() < Duration::from_secs(1), "stop");
    assert_eq!(status(&replica).activity, SubscriptionActivity::Detached);

    // Dropping the last strong reference to the database stops the waiting worker promptly.
    let worker = start(&replica, &block);
    let weak = Arc::downgrade(&replica);
    let (files, config) = (replica.crash_files("closed"), replica.config().clone());
    drop(std::mem::replace(
        &mut replica,
        TestDb::open_files(files, config),
    ));
    let began = Instant::now();
    until("closed", || {
        weak.strong_count() == 0 && worker.is_finished()
    });
    assert!(began.elapsed() < Duration::from_secs(1), "close");
    worker.stop().unwrap();

    let worker = start(&replica, &block);
    let began = Instant::now();
    replica.drop_subscription("sub", OnDrop::Keep).unwrap();
    assert!(began.elapsed() < Duration::from_secs(1), "drop");
    until("dropped", || worker.is_finished());
    worker.stop().unwrap();
    assert_eq!(replica.list_tables(), ["a", "b"]);
}

#[test]
fn a_local_obstacle_halts_until_it_is_gone() {
    let source = TestDb::new("obstacle_source");
    source.sql(TABLES);
    let replica = TestDb::new("obstacle_replica");
    let mut sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    // What is in the way here, the change of the source, part of the error, and the remedy.
    let cases = [
        (
            "CREATE VIEW v AS SELECT id FROM a",
            "ALTER TABLE a RENAME TO a2",
            "view 'v' depends on it",
            "DROP VIEW v",
        ),
        (
            "CREATE MATERIALIZED VIEW v REFRESH SYNC AS SELECT x FROM b",
            "ALTER TABLE b RENAME TO b2",
            "materialized views depend on it: v",
            "DROP MATERIALIZED VIEW v",
        ),
        (
            "CREATE MATERIALIZED VIEW v REFRESH ASYNC AS SELECT x FROM b2",
            "DROP TABLE b2",
            "materialized views depend on it: v",
            "DROP MATERIALIZED VIEW v",
        ),
        (
            "CREATE TABLE taken (n BIGINT)",
            "CREATE TABLE taken (k BIGINT PRIMARY KEY)",
            "'taken' already exists",
            "DROP TABLE taken",
        ),
        (
            "CREATE TABLE taken2 (n BIGINT)",
            "ALTER TABLE taken RENAME TO taken2",
            "'taken2' already exists",
            "DROP TABLE taken2",
        ),
    ];
    for (obstacle, change, reason, remedy) in cases {
        replica.sql(obstacle);
        source.sql(change);
        let failing = source.latest_commit_ts();
        source.sql("INSERT INTO a2 SELECT MAX(id) + 1, 0 FROM a2");
        let (tables, entry) = (replica.list_tables(), sub.entry());
        for _ in 0..2 {
            // An attempt can fail because the async view is reading.
            let error = loop {
                match sub.step(Duration::from_secs(20)) {
                    Ok(StepOutcome::Skipped { .. }) => {}
                    Ok(outcome) => panic!("{change}: {outcome:?}"),
                    Err(error) => break error,
                }
            };
            assert!(error.to_string().contains(reason), "{change}: {error}");
            assert_eq!(halted(&replica), error.to_string());
            assert_eq!(status(&replica).failed_commit_ts, Some(failing), "{change}");
            assert!(status(&replica).position < failing);
            assert_eq!(
                (replica.list_tables(), sub.entry()),
                (tables.clone(), entry.clone())
            );
        }
        replica.sql(remedy);
        assert_eq!(schema_changes(&catch_up(&mut sub)), 1, "{change}");
        assert_eq!(contents(&source, ""), contents(&replica, ""), "{change}");
        assert_recovered(&replica);
    }
}

#[test]
fn a_new_table_that_does_not_fit_in_the_catalog_halts() {
    let source = TestDb::new("full_source");
    source.sql(TABLES);
    let config = DbConfig {
        page_size: 8192,
        ..config()
    };
    let replica = TestDb::with_config("full_replica", config);
    let mut sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    let columns: Vec<_> = (0..50).map(|n| format!("column_{n} BIGINT")).collect();
    let columns = columns.join(", ");
    let mut session = SqlSession::new(Arc::clone(&replica));
    let mut local = 0;
    while session
        .execute(&format!("CREATE TABLE local_{local} ({columns})"))
        .is_ok()
    {
        local += 1;
    }
    source.sql(&format!(
        "CREATE TABLE wide ({columns}); INSERT INTO wide (column_3) VALUES (3)"
    ));
    for _ in 0..2 {
        let full = drain(&mut sub);
        assert!(matches!(full, Err(Error::PageFull { .. })), "{full:?}");
        halted(&replica);
        assert!(replica.table_id("wide").is_err());
    }
    replica.sql("DROP TABLE local_0");
    assert_eq!(schema_changes(&catch_up(&mut sub)), 1);
    assert_same(&source, &replica, &["a", "b", "wide"], "with space for it");
}

#[test]
fn an_unreachable_source_is_tried_again_with_growing_delays() {
    for call in ["identity", "slot_state", "resume", "next", "ack"] {
        let source = TestDb::new(&format!("away_{call}_source"));
        source.sql(TABLES);
        let replica = TestDb::new(&format!("away_{call}_replica"));
        // How often the call fails from now on, and when it did.
        let (left, failed) = (Arc::new(AtomicUsize::new(0)), Arc::new(Mutex::new(vec![])));
        let prime_fail = Arc::new(AtomicBool::new(false));
        let hook = {
            let (left, failed, prime_fail) = (
                Arc::clone(&left),
                Arc::clone(&failed),
                Arc::clone(&prime_fail),
            );
            move |point: &str| {
                if point == "before next" && prime_fail.swap(false, Ordering::SeqCst) {
                    return Err(Error::Io(std::io::Error::other("prime retry")));
                }
                let less = |n: usize| n.checked_sub(1);
                if point == format!("before {call}")
                    && left
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, less)
                        .is_ok()
                {
                    failed.lock().unwrap().push(Instant::now());
                    return Err(Error::Io(std::io::Error::other("cable cut")));
                }
                Ok(())
            }
        };
        let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 1 << 16), hook));
        let mut sub = replica.create_subscription("sub", hooked, all()).unwrap();
        if ["identity", "slot_state", "resume"].contains(&call) {
            // These are only called again after something else went wrong.
            prime_fail.store(true, Ordering::SeqCst);
            source.sql("DROP TABLE b");
            assert_eq!(drain(&mut sub).unwrap(), [StepOutcome::Retrying], "{call}");
        }
        left.store(6, Ordering::SeqCst);
        source.sql("INSERT INTO a VALUES (4, 4)");
        let began = Instant::now();
        while failed.lock().unwrap().len() < 6 {
            let outcome = sub.step(Duration::from_millis(5)).unwrap();
            assert_ne!(outcome, StepOutcome::Idle, "{call}");
            if outcome == StepOutcome::Retrying {
                retrying(&replica);
            }
            assert!(began.elapsed() < Duration::from_secs(60), "{call}");
        }
        assert!(retrying(&replica).contains("cable cut"), "{call}");
        catch_up(&mut sub);
        assert_recovered(&replica);
        assert_eq!(contents(&source, ""), contents(&replica, ""), "{call}");
        let failed = failed.lock().unwrap();
        for (n, pair) in failed.windows(2).enumerate() {
            let delay = Duration::from_millis(10 << n);
            assert!(pair[1] - pair[0] >= delay, "{call}: attempt {n}");
        }
    }
}

#[test]
fn a_slot_that_disappears_while_it_is_followed_halts() {
    let source = TestDb::new("vanished_source");
    source.sql(TABLES);
    let replica = TestDb::new("vanished_replica");
    let mut sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    source.sql("INSERT INTO a VALUES (4, 4)");
    drain(&mut sub).unwrap();
    let before = contents(&replica, "");
    let slot = source.list_cdc_slots().remove(0);
    source.drop_cdc_slot(&slot.name, slot.generation).unwrap();
    source.sql("INSERT INTO a VALUES (5, 5)");
    for _ in 0..2 {
        let gone = drain(&mut sub);
        assert!(gone.is_err(), "{gone:?}");
        assert_eq!(halted(&replica), gone.unwrap_err().to_string());
    }
    assert_eq!(contents(&replica, ""), before);
    // The history is gone, so only a new copy helps.
    replica.drop_subscription("sub", OnDrop::Drop).unwrap();
    let _sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    assert_eq!(contents(&source, ""), contents(&replica, ""));
}

/// What a source must never send in place of adding a column to `b`, table 2.
#[test]
fn a_wrong_change_of_the_schema_is_refused_and_changes_nothing() {
    type Change = fn(CdcDdlEvent) -> Vec<CdcDdlEvent>;
    fn add(table_id: u32, schema_version: u32) -> Vec<CdcDdlEvent> {
        vec![CdcDdlEvent::AddColumn {
            table_id: TableId(table_id),
            schema_version,
            column: ColumnDef::new("z", DataType::Int64, true),
        }]
    }
    fn create(source: u32, named: u32) -> Vec<CdcDdlEvent> {
        let schema = fdb::TableSchema {
            table_id: TableId(named),
            name: "new".into(),
            version: 1,
            columns: vec![ColumnDef::new("z", DataType::Int64, true)],
        };
        vec![CdcDdlEvent::CreateTable {
            table_id: TableId(source),
            schema,
            primary_key: vec![],
        }]
    }
    let everything: &[(&str, Change)] = &[
        ("an unknown table", |_| add(77, 2)),
        ("a version that is already applied", |_| add(2, 1)),
        ("a missing version", |_| add(2, 3)),
        ("two changes at once", |event| vec![event.clone(), event]),
        ("a new table with a used ID", |_| create(2, 2)),
        ("a new table with two IDs", |_| create(9, 8)),
        ("an unknown table to drop", |_| {
            vec![CdcDdlEvent::DropTable {
                table_id: TableId(77),
            }]
        }),
        ("a missing version of a name", |_| {
            vec![CdcDdlEvent::RenameTable {
                table_id: TableId(2),
                schema_version: 4,
                old_name: "b".into(),
                new_name: "c".into(),
            }]
        }),
        ("a column that exists", |_| {
            vec![CdcDdlEvent::AddColumn {
                table_id: TableId(2),
                schema_version: 2,
                column: ColumnDef::new("x", DataType::Int64, true),
            }]
        }),
    ];
    let listed: &[(&str, Change)] = &[("a table outside the scope", |_| create(9, 9))];
    let scoped = everything
        .iter()
        .map(|case| (case, all()))
        .chain(listed.iter().map(|case| (case, only(&["a", "b"]))));
    for ((what, change), options) in scoped {
        let source = TestDb::new("wrong_ddl_source");
        source.sql(TABLES);
        let replica = TestDb::new("wrong_ddl_replica");
        let changed = ChangedSource::new(&source, move |event| {
            let SourceEvent::CommitPart(part) = event else {
                return vec![event];
            };
            let entries = part.entries.into_iter().flat_map(|entry| match entry {
                FrameEntry::Ddl(event) => change(event).into_iter().map(FrameEntry::Ddl).collect(),
                other => vec![other],
            });
            vec![SourceEvent::CommitPart(CommitPart {
                entries: entries.collect(),
                ..part
            })]
        });
        let mut sub = replica
            .create_subscription("sub", Box::new(changed), options)
            .unwrap();
        let before = (contents(&replica, ""), sub.entry());
        source.sql("ALTER TABLE b ADD COLUMN z BIGINT");
        for _ in 0..2 {
            assert!(drain(&mut sub).is_err(), "{what}");
            assert_eq!((contents(&replica, ""), sub.entry()), before, "{what}");
        }
        halted(&replica);
        drop(sub);
        let mut sub = replica.attach_subscription("sub", framed(&source)).unwrap();
        assert_eq!(schema_changes(&drain(&mut sub).unwrap()), 1, "{what}");
        assert_eq!(contents(&source, ""), contents(&replica, ""), "{what}");
    }
}

#[test]
fn rows_and_a_schema_change_in_one_commit_are_refused() {
    let source = TestDb::new("both_source");
    source.sql(TABLES);
    let replica = TestDb::new("both_replica");
    let late = Arc::new(AtomicU64::new(0));
    let changed = ChangedSource::new(&source, {
        let late = Arc::clone(&late);
        move |event| match event {
            SourceEvent::CommitPart(mut part) => {
                late.store(part.commit_ts, Ordering::SeqCst);
                part.entries.push(FrameEntry::Ddl(CdcDdlEvent::DropTable {
                    table_id: TableId(1),
                }));
                vec![SourceEvent::CommitPart(part)]
            }
            other => vec![other],
        }
    });
    let mut sub = replica
        .create_subscription("sub", Box::new(changed), all())
        .unwrap();
    let before = contents(&replica, "");
    source.sql("INSERT INTO b VALUES (3, 3.0)");
    let refused = sub.step(Duration::from_secs(20));
    assert!(
        matches!(refused, Err(Error::SubscriptionInvalid(_))),
        "{refused:?}"
    );
    assert_eq!(
        status(&replica).failed_commit_ts,
        Some(late.load(Ordering::SeqCst))
    );
    assert_eq!(contents(&replica, ""), before);
}

#[test]
fn a_ring_of_databases_does_not_copy_new_tables_forever() {
    let ring = ["a", "b", "c"].map(|name| {
        let db = TestDb::new(&format!("ring_{name}"));
        db.sql(&format!("CREATE TABLE {name} (n BIGINT)"));
        db
    });
    let [a, b, c] = &ring;
    let follow = |db: &TestDb, source: &TestDb, prefix: &str| {
        let source = Box::new(DatabaseSource::new(Arc::clone(source)));
        db.create_subscription("sub", source, prefixed(all(), prefix))
    };
    let mut subs = vec![
        follow(a, b, "from_b_").unwrap(),
        follow(b, c, "from_c_").unwrap(),
        // `a` does not know yet that `b` follows `c`, so nobody can see the ring here.
        follow(c, a, "from_a_").unwrap(),
    ];
    a.sql("CREATE TABLE later (n BIGINT)");
    for _ in 0..10 {
        for sub in &mut subs {
            let _ = drain(sub);
        }
    }
    let tables: Vec<_> = ring.iter().map(|db| db.list_tables().len()).collect();
    assert!(tables.iter().all(|&n| n < 10), "{tables:?}");
    assert!(halted(b).contains("the source follows this database"));
    for _ in 0..3 {
        for sub in &mut subs {
            let _ = drain(sub);
        }
    }
    let later: Vec<_> = ring.iter().map(|db| db.list_tables().len()).collect();
    assert_eq!(tables, later);
}
