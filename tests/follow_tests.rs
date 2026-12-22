//! Subscriptions after the initial copy: every commit of the source arrives once and in one piece,
//! also after a crash between any two steps. What stops a subscription, and what it reports.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fdb::ingest::{CommitPart, FrameEntry};
use fdb::{
    Database, DatabaseSource, DbConfig, Error, OnDrop, ReplicationScope, Result, SourceEvent,
    SqlSession, StepOutcome, Subscription, SubscriptionActivity, SubscriptionOptions,
    SubscriptionStatus, TableId, Value, ViewId,
};
use support::source::*;
use support::*;

const TABLES: &str = "CREATE TABLE a (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, name VARCHAR);
    CREATE TABLE b (x BIGINT NOT NULL, y DOUBLE);
    INSERT INTO a VALUES (1, 1, 'one'), (2, 2, NULL), (3, 1, 'three');
    INSERT INTO b VALUES (1, 0.5), (1, 0.5), (2, NULL);";
const LONG: Option<Duration> = Some(Duration::from_secs(60));

/// Apply everything the source has. Returns the outcomes except the last one, `Idle`.
fn drain(subscription: &mut Subscription) -> Result<Vec<StepOutcome>> {
    let mut outcomes = Vec::new();
    loop {
        match subscription.step(Duration::ZERO)? {
            StepOutcome::Idle => return Ok(outcomes),
            outcome => outcomes.push(outcome),
        }
    }
}

fn applied(outcomes: &[StepOutcome]) -> usize {
    let applied = |o: &&StepOutcome| matches!(o, StepOutcome::Applied { .. });
    outcomes.iter().filter(applied).count()
}

fn status(db: &Database) -> SubscriptionStatus {
    let mut all = db.list_subscriptions().unwrap();
    assert_eq!(all.len(), 1);
    all.remove(0)
}

fn acked(source: &Database) -> u64 {
    source.list_cdc_slots()[0].acked_commit_ts
}

/// The rows of a query, sorted.
fn sorted(db: &Arc<Database>, sql: &str) -> Vec<String> {
    let mut rows: Vec<_> = query(db, sql).iter().map(|r| format!("{r:?}")).collect();
    rows.sort();
    rows
}

/// One transaction with one to four random statements on `a` and `b`.
fn random_commit(session: &mut SqlSession, rng: &mut Rng, step: usize) {
    session.execute("BEGIN").unwrap();
    for _ in 0..=rng.below(4) {
        let (id, grp) = (rng.below(30), rng.below(4));
        let sql = match rng.below(9) {
            0 | 1 => format!(
                "INSERT INTO a VALUES ({id}, {grp}, 'n{step}')
                 ON CONFLICT (id) DO UPDATE SET grp = {grp}, name = NULL"
            ),
            2 => format!("UPDATE a SET name = 'u{step}', grp = {grp} WHERE id = {id}"),
            3 => format!("UPDATE a SET grp = grp + 1 WHERE grp = {grp}"),
            4 => format!("DELETE FROM a WHERE id = {id}"),
            5 => {
                format!("INSERT INTO b SELECT {grp}, {id} * 0.5 FROM generate_series(1, 3) AS g(i)")
            }
            6 => format!("UPDATE b SET y = NULL WHERE x = {grp}"),
            7 => format!("DELETE FROM b WHERE x = {grp} AND y > {id}"),
            // A changed key.
            _ => format!(
                "UPDATE a SET id = {} WHERE id = {id}",
                1000 + step * 10 + rng.below(9)
            ),
        };
        // Changing a key that was changed in this transaction already can fail.
        if session.execute(&sql).is_err() {
            session.execute("ROLLBACK").unwrap();
            return;
        }
    }
    session.execute("COMMIT").unwrap();
}

/// A copy, and a query on the source that has the same rows.
struct Copy {
    name: &'static str,
    scope: ReplicationScope,
    tables: Vec<(&'static str, &'static str)>,
}

fn copies() -> Vec<Copy> {
    let tables = |predicate: Option<&str>| {
        ReplicationScope::Tables(vec![
            ("b".into(), predicate.map(|_| "y IS NOT NULL".into())),
            ("a".into(), predicate.map(Into::into)),
        ])
    };
    vec![
        Copy {
            name: "all",
            scope: ReplicationScope::AllTables,
            tables: vec![("a", "SELECT * FROM a"), ("b", "SELECT * FROM b")],
        },
        Copy {
            name: "rows",
            scope: tables(Some("grp >= 2")),
            tables: vec![
                ("a", "SELECT * FROM a WHERE grp >= 2"),
                ("b", "SELECT * FROM b WHERE y IS NOT NULL"),
            ],
        },
        Copy {
            name: "keyed",
            scope: view("v", None, &["id"]).scope,
            tables: vec![("v", "SELECT id, grp * 10 AS g FROM a")],
        },
        Copy {
            name: "bag",
            scope: view("w", Some("g > 0"), &[]).scope,
            tables: vec![("w", "SELECT grp AS g FROM a WHERE grp > 0")],
        },
        Copy {
            name: "late",
            scope: view("sums", None, &["x"]).scope,
            tables: vec![("sums", "SELECT x, COUNT(*) AS n FROM b GROUP BY x")],
        },
    ]
}

#[test]
fn a_copy_equals_the_source_at_every_commit() {
    for seed in 81..=83 {
        println!("seed {seed}");
        let mut rng = Rng(seed);
        let source = TestDb::new(&format!("random_source_{seed}"));
        source.sql(TABLES);
        source.sql(
            "CREATE MATERIALIZED VIEW v REFRESH SYNC AS SELECT id, grp * 10 AS g FROM a;
             CREATE MATERIALIZED VIEW w REFRESH ASYNC AS SELECT grp AS g FROM a;
             CREATE MATERIALIZED VIEW sums REFRESH ASYNC AS
                 SELECT x, COUNT(*) AS n FROM b GROUP BY x;",
        );
        let copies = copies();
        let mut replica = TestDb::new(&format!("random_replica_{seed}"));
        let options = |copy: &Copy| SubscriptionOptions {
            scope: copy.scope.clone(),
            name_prefix: format!("{}_", copy.name),
        };
        let mut subs: Vec<_> = copies
            .iter()
            .map(|copy| {
                let created =
                    replica.create_subscription(copy.name, framed(&source), options(copy));
                Some(created.unwrap())
            })
            .collect();
        // What each copy has to show at each commit of the source.
        let mut history = BTreeMap::new();
        let expected = |source: &TestDb| -> Vec<Vec<Vec<String>>> {
            let of = |copy: &Copy| copy.tables.iter().map(|(_, q)| sorted(source, q)).collect();
            copies.iter().map(of).collect()
        };
        history.insert(source.latest_commit_ts(), expected(&source));
        let mut session = SqlSession::new(Arc::clone(&source));
        let mut steps = 0;
        for round in 0..12 {
            for commit in 0..12 {
                random_commit(&mut session, &mut rng, round * 100 + commit);
                history.insert(source.latest_commit_ts(), expected(&source));
            }
            let latest = source.latest_commit_ts();
            for (number, copy) in copies.iter().enumerate() {
                if rng.below(4) == 0 && round < 11 {
                    // This one falls behind.
                    continue;
                }
                let mut sub = match subs[number].take() {
                    Some(sub) => sub,
                    None => replica
                        .attach_subscription(copy.name, framed(&source))
                        .unwrap(),
                };
                let stop_early = rng.below(3) == 0 && round < 11;
                while sub.entry().is_some() {
                    let of_copy = |s: &SubscriptionStatus| s.name == copy.name;
                    let all = replica.list_subscriptions().unwrap();
                    let position = all.into_iter().find(of_copy).unwrap().position;
                    let (_, rows) = history.range(..=position).next_back().unwrap();
                    for ((table, _), rows) in copy.tables.iter().zip(&rows[number]) {
                        let sql = format!("SELECT * FROM {}_{table}", copy.name);
                        let when = format!("{} at {position}, round {round}", copy.name);
                        assert_eq!(&sorted(&replica, &sql), rows, "{when}");
                    }
                    if position >= latest || (stop_early && rng.below(4) == 0) {
                        break;
                    }
                    if let StepOutcome::Applied { .. } = sub.step(Duration::from_secs(20)).unwrap()
                    {
                        steps += 1;
                    }
                }
                // Without the last acknowledgement, the source sends commits again.
                subs[number] = (rng.below(3) > 0).then_some(sub);
            }
            if round == 6 {
                subs.iter_mut().for_each(|sub| *sub = None);
                replica.reopen();
            }
        }
        assert!(steps > 200, "{steps}");
        drop(subs);
    }
}

#[test]
fn a_commit_in_many_parts_is_applied_at_once() {
    let source = TestDb::new("parts_source");
    source.sql(TABLES);
    source.sql("CREATE MATERIALIZED VIEW v REFRESH SYNC AS SELECT x * 2 AS n FROM b");
    let replica = TestDb::new("parts_replica");
    let mut tables = replica
        .create_subscription("tables", framed(&source), only(&["a", "b"]))
        .unwrap();
    let mut view = replica
        .create_subscription("view", framed(&source), view("v", None, &[]))
        .unwrap();
    source.sql(
        "BEGIN; INSERT INTO b SELECT i, 0.5 FROM generate_series(1, 30000) AS g(i);
         INSERT INTO a SELECT i + 10, 0, 'x' FROM generate_series(1, 5000) AS g(i); COMMIT",
    );
    let before = replica.latest_commit_ts();
    assert_eq!(applied(&drain(&mut tables).unwrap()), 1);
    assert_eq!(replica.latest_commit_ts(), before + 1);
    assert_same(&source, &replica, &["a", "b"], "after a large commit");
    assert_eq!(applied(&drain(&mut view).unwrap()), 1);
    let copy = sorted(&replica, "SELECT n FROM v");
    assert_eq!(copy, sorted(&source, "SELECT x * 2 AS n FROM b"));
    // `TRUNCATE` arrives as deleted rows.
    source.sql("TRUNCATE TABLE b");
    assert_eq!(applied(&drain(&mut tables).unwrap()), 1);
    assert_eq!(applied(&drain(&mut view).unwrap()), 1);
    assert_same(&source, &replica, &["a", "b"], "after TRUNCATE");
    assert!(replica.rows("v").is_empty());
}

/// Stop following at every call to the source, continue with the files both databases had at that
/// point, and compare.
fn crash_at_every_point(crash_source: bool, sync_on_commit: bool) {
    let test = format!("follow_crash_{crash_source}_{sync_on_commit}");
    let config = DbConfig {
        sync_on_commit,
        ..DbConfig::default()
    };
    let mut seen = BTreeSet::new();
    for point in 0.. {
        let source = Arc::new(TestDb::with_config(
            &format!("{test}_source"),
            config.clone(),
        ));
        source.sql(TABLES);
        let replica = Arc::new(TestDb::with_config(
            &format!("{test}_replica"),
            config.clone(),
        ));
        drop(
            replica
                .create_subscription("sub", framed(&source), all())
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
                match *stopped {
                    None => Ok(()),
                    Some(_) => Err(Error::Cancelled),
                }
            }
        };
        let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 256), hook));
        let run = || -> Result<()> {
            let mut sub = replica.attach_subscription("sub", hooked)?;
            source.sql(
                "BEGIN; UPDATE a SET grp = 7; INSERT INTO b VALUES (1, 0.5), (8, 1.5); COMMIT",
            );
            drain(&mut sub)?;
            source.sql("DELETE FROM a WHERE id = 2; DELETE FROM b WHERE x = 1; CREATE VIEW o AS SELECT 1 AS n");
            drain(&mut sub).map(drop)
        };
        let result = run();
        let Some((name, files)) = stopped.lock().unwrap().take() else {
            result.unwrap();
            break;
        };
        assert!(matches!(result, Err(Error::Cancelled)));
        let when = format!("{test} at point {point}, {name}");
        seen.insert(name);
        let mut source = Arc::into_inner(source).unwrap();
        drop(Arc::into_inner(replica).unwrap());
        if crash_source {
            source = TestDb::open_files(files.0, config.clone());
        }
        let mut replica = TestDb::open_files(files.1, config.clone());
        source.sql("INSERT INTO b VALUES (1, 0.5); UPDATE a SET name = 'late' WHERE id = 3");
        for reopened in [false, true] {
            if reopened {
                replica.reopen();
                source.sql("INSERT INTO b VALUES (1, 0.5)");
            }
            let mut sub = replica
                .attach_subscription("sub", framed(&source))
                .unwrap_or_else(|e| panic!("{when}: {e}"));
            drain(&mut sub).unwrap_or_else(|e| panic!("{when}: {e}"));
            assert_same(&source, &replica, &["a", "b"], &when);
            assert_eq!(source.list_cdc_slots().len(), 1, "{when}");
            assert_eq!(acked(&source), source.latest_commit_ts(), "{when}");
        }
    }
    for name in ["identity", "slot_state", "resume", "next", "ack"] {
        for side in ["before", "after"] {
            assert!(seen.contains(&format!("{side} {name}")), "{side} {name}");
        }
    }
}

#[test]
fn a_crash_of_the_replica_between_two_steps_loses_and_repeats_nothing() {
    crash_at_every_point(false, true);
}

#[test]
fn a_crash_of_a_replica_that_does_not_sync_commits_loses_and_repeats_nothing() {
    crash_at_every_point(false, false);
}

#[test]
fn a_crash_of_both_between_two_steps_loses_and_repeats_nothing() {
    crash_at_every_point(true, true);
}

#[test]
fn a_crash_of_two_databases_that_do_not_sync_commits_loses_and_repeats_nothing() {
    crash_at_every_point(true, false);
}

#[test]
fn commits_that_arrive_again_are_skipped() {
    let source = Arc::new(TestDb::new("again_source"));
    source.sql(TABLES);
    let replica = TestDb::new("again_replica");
    // The source never gets an acknowledgement.
    let deaf = || {
        let hook = |point: &str| match point {
            "before ack" => Err(Error::Cancelled),
            _ => Ok(()),
        };
        Box::new(HookedSource::new(FramedSource::new(&source, 1 << 16), hook))
    };
    let mut sub = replica.create_subscription("sub", deaf(), all()).unwrap();
    let start = acked(&source);
    for n in 0..3 {
        source.sql(&format!("INSERT INTO b VALUES ({n}, 0.5)"));
    }
    assert!(matches!(drain(&mut sub), Err(Error::Cancelled)));
    assert_eq!(status(&replica).activity, SubscriptionActivity::Halted);
    assert_same(&source, &replica, &["a", "b"], "before the first one");
    drop(sub);
    let commits = replica.latest_commit_ts();
    let mut sub = replica.attach_subscription("sub", deaf()).unwrap();
    for _ in 0..3 {
        let outcome = sub.step(Duration::ZERO).unwrap();
        assert!(
            matches!(outcome, StepOutcome::Skipped { .. }),
            "{outcome:?}"
        );
    }
    // Attaching itself is one commit.
    assert_eq!(replica.latest_commit_ts(), commits + 1);
    assert_same(&source, &replica, &["a", "b"], "after they came again");
    assert_eq!(acked(&source), start);
    drop(sub);
    let mut sub = replica.attach_subscription("sub", framed(&source)).unwrap();
    drain(&mut sub).unwrap();
    assert_eq!(acked(&source), source.latest_commit_ts());
}

fn lost(result: Result<Subscription>) -> String {
    match result {
        Err(Error::SubscriptionInvalid(reason)) => reason,
        Err(other) => panic!("another error: {other}"),
        Ok(_) => panic!("it was attached"),
    }
}

#[test]
fn a_side_that_lost_commits_is_noticed() {
    let source = TestDb::new("lost_source");
    source.sql(TABLES);
    let replica = TestDb::new("lost_replica");
    let mut sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    let (old_source, old_replica) = (source.crash("old"), replica.crash("old"));
    source.sql("INSERT INTO b VALUES (5, 5.0); DELETE FROM a WHERE id = 1");
    drain(&mut sub).unwrap();
    drop(sub);

    let reason = lost(old_replica.attach_subscription("sub", framed(&source)));
    assert!(reason.contains("the copy has lost commits"), "{reason}");
    let reason = lost(replica.attach_subscription("sub", framed(&old_source)));
    assert!(reason.contains("the source has lost commits"), "{reason}");
    for db in [&old_replica, &replica] {
        let status = status(db);
        assert_eq!(status.activity, SubscriptionActivity::Halted);
        assert!(status.last_error.unwrap().contains("has lost commits"));
        assert_eq!(status.failed_commit_ts, None);
    }
    // The right source still works.
    drop(replica.attach_subscription("sub", framed(&source)).unwrap());
    let status = status(&replica);
    assert_eq!(status.activity, SubscriptionActivity::Detached);
    assert_eq!(status.last_error, None);

    let slot = source.list_cdc_slots().remove(0);
    source.drop_cdc_slot(&slot.name, slot.generation).unwrap();
    let gone = replica.attach_subscription("sub", framed(&source));
    assert!(matches!(gone, Err(Error::CdcSlotNotFound(_))));
}

#[test]
fn a_position_without_changes_is_stored_before_it_is_acknowledged() {
    let mut source = TestDb::new("quiet_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("quiet_replica");
    let mut sub = replica
        .create_subscription("sub", framed(&source), only(&["a"]))
        .unwrap();
    let start = acked(&source);
    let commits = replica.latest_commit_ts();
    let began = Instant::now();
    while acked(&source) == start {
        assert!(began.elapsed() < Duration::from_secs(60));
        source.sql("INSERT INTO b VALUES (1, 1.0)");
        sub.step(Duration::from_millis(50)).unwrap();
        assert_eq!(status(&replica).position, source.latest_commit_ts());
    }
    // Many commits of the source, but one here.
    assert_eq!(replica.latest_commit_ts(), commits + 1);
    drop(sub);
    replica.reopen();
    assert_eq!(status(&replica).position, acked(&source));
    // Also if the last commit of the source wrote nothing to its CDC log.
    source.reopen();
    let mut sub = replica.attach_subscription("sub", framed(&source)).unwrap();
    source.sql("INSERT INTO a VALUES (50, 0, 'x')");
    assert_eq!(applied(&drain(&mut sub).unwrap()), 1);
    assert_same(&source, &replica, &["a"], "after quiet commits");
}

#[test]
fn commits_are_synced_before_they_are_acknowledged() {
    let source = TestDb::new("synced_source");
    source.sql(TABLES);
    // Does not sync its commits by itself.
    let replica = Arc::new(TestDb::new("synced_replica"));
    let synced = Arc::new(Mutex::new(Vec::new()));
    let hook = {
        let (replica, synced) = (Arc::clone(&replica), Arc::clone(&synced));
        move |point: &str| {
            if point == "before ack" {
                let commits = replica.stats().wal.synced_commits;
                synced.lock().unwrap().push(commits);
            }
            Ok(())
        }
    };
    let hooked = Box::new(HookedSource::new(FramedSource::new(&source, 1 << 16), hook));
    let mut sub = replica.create_subscription("sub", hooked, all()).unwrap();
    let before = replica.stats().wal.synced_commits;
    source.sql("INSERT INTO b VALUES (1, 1.0); INSERT INTO b VALUES (2, 2.0); DELETE FROM a");
    assert_eq!(applied(&drain(&mut sub).unwrap()), 3);
    let synced = synced.lock().unwrap();
    assert!(synced[0] >= before + 3, "{before} {synced:?}");
}

#[test]
fn three_databases_in_a_row() {
    let first = TestDb::new("chain_first");
    first.sql(TABLES);
    let mut middle = TestDb::new("chain_middle");
    let last = TestDb::new("chain_last");
    let mut near = middle
        .create_subscription("sub", framed(&first), all())
        .unwrap();
    let mut far = last
        .create_subscription("sub", framed(&middle), all())
        .unwrap();
    assert_eq!(
        last.subscription("sub").unwrap().upstream_ids,
        [first.database_id()]
    );
    let mut session = SqlSession::new(Arc::clone(&first));
    let mut rng = Rng(91);
    for step in 0..60 {
        random_commit(&mut session, &mut rng, step);
        // The far copy shows every state of the middle, so one commit at a time.
        let near_applied = applied(&drain(&mut near).unwrap());
        assert_eq!(applied(&drain(&mut far).unwrap()), near_applied);
        assert_same(&first, &last, &["a", "b"], &format!("at step {step}"));
        if step == 30 {
            drop((near, far));
            middle.reopen();
            near = middle.attach_subscription("sub", framed(&first)).unwrap();
            far = last.attach_subscription("sub", framed(&middle)).unwrap();
        }
    }
    drop((near, far));
}

#[test]
fn workers_follow_until_they_are_stopped() {
    let source = TestDb::new("worker_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("worker_replica");
    let sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    let worker = sub.spawn().unwrap();
    assert_eq!(worker.name(), "sub");
    source.sql("INSERT INTO b VALUES (7, 7.0)");
    let latest = source.latest_commit_ts();
    assert!(replica.wait_for_source_commit("sub", latest, LONG).unwrap());
    assert_same(&source, &replica, &["a", "b"], "with a worker");
    let running = status(&replica);
    assert_eq!(running.activity, SubscriptionActivity::Running);
    assert!(running.position >= latest);
    assert!(!worker.is_finished());
    worker.stop().unwrap();
    // Although the last acknowledgement was less than a second ago.
    assert!(acked(&source) >= latest);
    assert_eq!(status(&replica).activity, SubscriptionActivity::Detached);
    source.sql("INSERT INTO b VALUES (8, 8.0)");
    let short = Some(Duration::from_millis(50));
    let latest = source.latest_commit_ts();
    assert!(
        !replica
            .wait_for_source_commit("sub", latest, short)
            .unwrap()
    );

    // Closing the database ends the thread, which releases the source and the files.
    let sub = replica.attach_subscription("sub", framed(&source)).unwrap();
    let worker = sub.spawn().unwrap();
    replica.wait_for_source_commit("sub", latest, LONG).unwrap();
    let weak = Arc::downgrade(&replica);
    let files = replica.crash_files("closed");
    let config = replica.config().clone();
    drop(std::mem::replace(
        &mut replica,
        TestDb::open_files(files, config),
    ));
    let began = Instant::now();
    while !worker.is_finished() {
        assert!(began.elapsed() < Duration::from_secs(20));
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(weak.upgrade().is_none());
    worker.stop().unwrap();
    assert_same(&source, &replica, &["a", "b"], "after closing the copy");
}

#[test]
fn a_followed_subscription_can_be_dropped() {
    let source = TestDb::new("busy_drop_source");
    source.sql(TABLES);
    let replica = Arc::new(TestDb::new("busy_drop_replica"));
    for tables in [OnDrop::Keep, OnDrop::Drop] {
        for busy in [true, false] {
            let options = SubscriptionOptions {
                name_prefix: format!("{tables:?}_{busy}_"),
                ..all()
            };
            let sub = replica
                .create_subscription("sub", framed(&source), options)
                .unwrap();
            let worker = sub.spawn().unwrap();
            let done = AtomicBool::new(false);
            std::thread::scope(|scope| {
                if busy {
                    scope.spawn(|| {
                        while !done.load(Ordering::Relaxed) {
                            source.sql("INSERT INTO b VALUES (1, 1.0)");
                        }
                    });
                }
                // Somebody waits for a commit that never comes.
                let waiting = scope.spawn(|| replica.wait_for_source_commit("sub", u64::MAX, None));
                std::thread::sleep(Duration::from_millis(100));
                let began = Instant::now();
                let left = replica.drop_subscription("sub", tables);
                done.store(true, Ordering::Relaxed);
                assert!(left.unwrap().is_none());
                assert!(began.elapsed() < Duration::from_secs(20));
                let woken = waiting.join().unwrap();
                assert!(matches!(woken, Err(Error::SubscriptionNotFound(_))));
            });
            worker.stop().unwrap();
            assert!(source.list_cdc_slots().is_empty());
            assert!(replica.list_subscriptions().unwrap().is_empty());
            let kept = replica.table_id(&format!("{tables:?}_{busy}_a")).is_ok();
            assert_eq!(kept, tables == OnDrop::Keep);
        }
    }
    let mut sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    replica.drop_subscription("sub", OnDrop::Drop).unwrap();
    let step = sub.step(Duration::ZERO);
    assert!(matches!(step, Err(Error::SubscriptionNotFound(_))));
}

#[test]
fn a_subscription_that_cannot_continue_halts_until_the_cause_is_gone() {
    let source = TestDb::new("halt_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("halt_replica");
    let mut sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    // Its sum does not fit into a BIGINT after the next commit.
    replica.sql("CREATE MATERIALIZED VIEW s REFRESH SYNC AS SELECT SUM(grp) AS n FROM a");
    source.sql("INSERT INTO b VALUES (6, 6.0)");
    source.sql(&format!(
        "BEGIN; INSERT INTO b VALUES (9, 9.0);
         INSERT INTO a VALUES (10, {max}, 'x'), (11, {max}, 'x'); COMMIT",
        max = i64::MAX
    ));
    let failing = source.latest_commit_ts();
    source.sql("DELETE FROM a WHERE id >= 10");
    let before_b = source.rows("b");
    for _ in 0..2 {
        assert!(drain(&mut sub).is_err());
        let status = status(&replica);
        assert_eq!(status.activity, SubscriptionActivity::Halted);
        assert_eq!(status.failed_commit_ts, Some(failing));
        assert!(status.last_error.is_some());
        assert!(status.position < failing && status.source_commit_ts >= status.position);
        assert_eq!(status.applied_commits, 1);
        // Nothing of the commit is visible.
        assert!(query(&replica, "SELECT x FROM b WHERE x = 9").is_empty());
        assert_eq!(query(&replica, "SELECT x FROM b WHERE x = 6").len(), 1);
    }
    let waited = replica.wait_for_source_commit("sub", failing, LONG);
    assert!(matches!(waited, Err(Error::SubscriptionInvalid(_))));

    // A worker ends with the error.
    let worker = sub.spawn().unwrap();
    let began = Instant::now();
    while !worker.is_finished() {
        assert!(began.elapsed() < Duration::from_secs(20));
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(worker.stop().is_err());
    let halted = status(&replica);
    assert_eq!(halted.activity, SubscriptionActivity::Halted);
    let row = query(&replica, "SHOW SUBSCRIPTIONS").remove(0);
    assert_eq!(row[1], text("Halted"));
    assert_eq!(row[7], int(failing as i64));
    assert_eq!(row[8], text(&halted.last_error.unwrap()));

    replica.reopen();
    assert_eq!(status(&replica).activity, SubscriptionActivity::Detached);
    replica.sql("DROP MATERIALIZED VIEW s");
    let mut sub = replica.attach_subscription("sub", framed(&source)).unwrap();
    drain(&mut sub).unwrap();
    assert_eq!(replica.rows("b"), before_b);
    assert_same(&source, &replica, &["a", "b"], "after dropping the view");
    let status = status(&replica);
    assert_eq!(status.activity, SubscriptionActivity::Running);
    assert_eq!((status.last_error, status.failed_commit_ts), (None, None));
}

#[test]
fn a_long_query_on_the_copy_can_halt_it_until_the_query_ends() {
    let source = TestDb::new("hot_source");
    source.sql(TABLES);
    let config = DbConfig {
        page_size: 8192,
        ..config()
    };
    let replica = TestDb::with_config("hot_replica", config);
    let mut sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    let reader = replica.begin_owned_txn();
    let before = rows(&reader, "a");
    let mut session = SqlSession::new(Arc::clone(&source));
    let mut updates = 0;
    let error = loop {
        updates += 1;
        assert!(updates < 5000);
        session
            .execute(&format!("UPDATE a SET grp = {updates} WHERE id = 1"))
            .unwrap();
        if let Err(error) = drain(&mut sub) {
            break error;
        }
    };
    assert!(
        matches!(error, Error::PageVersionChainFull { .. }),
        "{error}"
    );
    assert_eq!(rows(&reader, "a"), before);
    drop(reader);
    replica.vacuum(replica.table_id("a").unwrap()).unwrap();
    drain(&mut sub).unwrap();
    assert_same(&source, &replica, &["a", "b"], "after the query");
}

#[test]
fn a_commit_above_a_local_limit_halts() {
    let source = TestDb::new("limit_source");
    source.sql(TABLES);
    let mut config = config();
    config.ingest.max_rows_per_txn = 10;
    let replica = TestDb::with_config("limit_replica", config);
    let mut sub = replica
        .create_subscription("sub", framed(&source), all())
        .unwrap();
    source.sql("INSERT INTO b SELECT i, 0.5 FROM generate_series(1, 11) AS g(i)");
    let halted = sub.step(Duration::ZERO);
    assert!(matches!(halted, Err(Error::IngestRejected { .. })));
    assert_eq!(status(&replica).applied_commits, 0);
}

#[test]
fn changes_of_the_schema_halt_and_change_nothing() {
    let source = TestDb::new("ddl_source");
    source.sql(TABLES);
    let replica = TestDb::new("ddl_replica");
    let mut everything = replica
        .create_subscription("all", framed(&source), all())
        .unwrap();
    let options = SubscriptionOptions {
        name_prefix: "one_".into(),
        ..only(&["a"])
    };
    let mut one = replica
        .create_subscription("one", framed(&source), options)
        .unwrap();
    // A new table is only in the scope of the first one.
    source.sql("CREATE TABLE later (n BIGINT)");
    assert!(matches!(drain(&mut everything), Err(Error::Unsupported(_))));
    source.sql("INSERT INTO a VALUES (4, 4, 'four')");
    assert_eq!(applied(&drain(&mut one).unwrap()), 1);
    assert_eq!(source.rows("a"), replica.rows("one_a"));
    source.sql("ALTER TABLE a ADD COLUMN extra BIGINT; INSERT INTO a VALUES (5, 5, 'five', 5)");
    for _ in 0..2 {
        assert!(matches!(drain(&mut one), Err(Error::Unsupported(_))));
    }
    assert_eq!(replica.rows("one_a").len(), 4);
    assert!(replica.table_id("later").is_err());
}

/// What a source must never send. The first event that `change` replaces is the insertion of one
/// row into `b`, table 2.
#[test]
fn a_wrong_change_is_refused_and_changes_nothing() {
    type Change = fn(CommitPart) -> Vec<CommitPart>;
    fn rows(part: &CommitPart) -> fdb::ExecBatch {
        match &part.entries[0] {
            FrameEntry::Table { delta, .. } => delta.clone(),
            other => panic!("{other:?}"),
        }
    }
    fn table(mut part: CommitPart, id: u32, version: u32) -> Vec<CommitPart> {
        part.entries = vec![FrameEntry::Table {
            table_id: TableId(id),
            schema_version: version,
            delta: rows(&part),
        }];
        vec![part]
    }
    let changes: &[(&str, Change)] = &[
        ("unknown table", |p| table(p, 77, 1)),
        ("another version", |p| table(p, 2, 9)),
        ("rows of another table", |p| table(p, 1, 1)),
        ("a view", |mut p| {
            let delta = rows(&p);
            let view_id = ViewId(2);
            p.entries = vec![FrameEntry::View { view_id, delta }];
            vec![p]
        }),
        ("a row that is not there", |mut p| {
            let mut delta = rows(&p);
            delta.weights = Some(vec![-1; delta.num_rows()].into());
            p.entries = vec![FrameEntry::Table {
                table_id: TableId(2),
                schema_version: 1,
                delta,
            }];
            vec![p]
        }),
        ("no first part", |mut p| {
            p.part = 1;
            vec![p]
        }),
        ("a missing part", |p| {
            let first = CommitPart {
                last: false,
                ..p.clone()
            };
            vec![first, CommitPart { part: 2, ..p }]
        }),
        ("two commits at once", |p| {
            let first = CommitPart {
                last: false,
                ..p.clone()
            };
            let second = CommitPart {
                part: 1,
                commit_ts: p.commit_ts + 1,
                ..p
            };
            vec![first, second]
        }),
        ("an old commit", |mut p| {
            p.commit_ts = 1;
            vec![p]
        }),
    ];
    for (what, change) in changes {
        let source = TestDb::new("wrong_source");
        source.sql(TABLES);
        let replica = TestDb::new("wrong_replica");
        let changed = ChangedSource::new(&source, move |event| match event {
            SourceEvent::CommitPart(part) => change(part)
                .into_iter()
                .map(SourceEvent::CommitPart)
                .collect(),
            other => vec![other],
        });
        let mut sub = replica
            .create_subscription("sub", Box::new(changed), all())
            .unwrap();
        let (a, b) = (replica.rows("a"), replica.rows("b"));
        source.sql("INSERT INTO b VALUES (40, 4.0)");
        for _ in 0..2 {
            assert!(drain(&mut sub).is_err(), "{what}");
        }
        assert_eq!((replica.rows("a"), replica.rows("b")), (a, b), "{what}");
        assert_eq!(status(&replica).applied_commits, 0, "{what}");
        drop(sub);
        let mut sub = replica.attach_subscription("sub", framed(&source)).unwrap();
        drain(&mut sub).unwrap();
        assert_same(&source, &replica, &["a", "b"], what);
    }
}

#[test]
fn subscriptions_are_listed_in_sql() {
    let source = TestDb::new("list_source");
    source.sql(TABLES);
    let mut replica = TestDb::new("list_replica");
    assert!(query(&replica, "SHOW SUBSCRIPTIONS").is_empty());
    let create = |name: &str| {
        let options = SubscriptionOptions {
            name_prefix: format!("{name}_"),
            ..all()
        };
        replica.create_subscription(name, framed(&source), options)
    };
    let mut z = create("z").unwrap();
    let a = create("a").unwrap();
    source.sql("INSERT INTO b VALUES (3, 3.0), (3, 3.0); DELETE FROM b WHERE x = 1");
    assert_eq!(applied(&drain(&mut z).unwrap()), 2);
    drop(a);
    // Positions of subscriptions are no ingest streams, and no stream can take their names.
    assert!(query(&replica, "SHOW INGEST STREAMS").is_empty());
    assert!(replica.open_ingest_stream("\0subscription/1").is_err());
    assert!(!replica.drop_ingest_stream("\0subscription/1").unwrap());

    let latest = int(source.latest_commit_ts() as i64);
    let rows = query(&replica, "show subscriptions");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][..2], [text("a"), text("Detached")]);
    assert_eq!(
        rows[0][4..],
        [int(0), int(0), Value::Null, Value::Null, Value::Null]
    );
    assert_eq!(rows[1][..2], [text("z"), text("Running")]);
    assert_eq!(
        rows[1][2..6],
        [latest.clone(), latest.clone(), int(2), int(4)]
    );
    assert!(matches!(rows[1][6], Value::Timestamp(_)));
    let mut sql = SqlSession::new(Arc::clone(&replica));
    let stream = sql.execute_stream("SHOW SUBSCRIPTIONS").unwrap();
    assert_eq!(stream.columns().len(), 9);
    assert_eq!(
        stream.map(|batch| batch.unwrap().num_rows()).sum::<usize>(),
        2
    );
    assert!(matches!(
        sql.execute("SHOW SUBSCRIPTIONS x"),
        Err(Error::SqlParse(_))
    ));
    drop((sql, z));
    replica.reopen();
    // Only the position is stored.
    let rows = query(&replica, "SHOW SUBSCRIPTIONS");
    assert_eq!(
        rows[1][1..6],
        [text("Detached"), latest.clone(), latest, int(0), int(0)]
    );
    let missing = replica.wait_for_source_commit("other", 1, None);
    assert!(matches!(missing, Err(Error::SubscriptionNotFound(_))));
}

#[test]
fn two_databases_that_follow_each_other_do_not_block() {
    let left = TestDb::new("mutual_left");
    let right = TestDb::new("mutual_right");
    left.sql("CREATE TABLE l (n BIGINT PRIMARY KEY)");
    right.sql("CREATE TABLE r (n BIGINT PRIMARY KEY)");
    // Not through frames, so both use the locks of the other database directly.
    let direct = |db: &TestDb| Box::new(DatabaseSource::new(Arc::clone(db)));
    let workers = [
        left.create_subscription("sub", direct(&right), only(&["r"])),
        right.create_subscription("sub", direct(&left), only(&["l"])),
    ]
    .map(|sub| sub.unwrap().spawn().unwrap());
    std::thread::scope(|scope| {
        for (db, table) in [(&left, "l"), (&right, "r")] {
            scope.spawn(move || {
                for n in 0..200 {
                    db.sql(&format!("INSERT INTO {table} VALUES ({n})"));
                    if n % 50 == 0 {
                        db.checkpoint().unwrap();
                    }
                }
            });
        }
    });
    for (from, to) in [(&left, &right), (&right, &left)] {
        let latest = from.latest_commit_ts();
        assert!(to.wait_for_source_commit("sub", latest, LONG).unwrap());
    }
    assert_same(&left, &right, &["l", "r"], "with two workers");
    // The commits that only store positions must not chase each other.
    let before = (left.latest_commit_ts(), right.latest_commit_ts());
    std::thread::sleep(Duration::from_secs(3));
    let after = (left.latest_commit_ts(), right.latest_commit_ts());
    assert!(
        after.0 - before.0 <= 3 && after.1 - before.1 <= 3,
        "{before:?} {after:?}"
    );
    for worker in workers {
        worker.stop().unwrap();
    }
}
