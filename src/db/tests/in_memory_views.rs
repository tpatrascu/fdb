//! In-memory views with refused memory, failed commits and races forced by hooks.

use super::crash_copy::crash_copy;
use super::*;
use crate::CdcSubscription;
use crate::cdc::view_log::fault;
use crate::cdc::{CdcReadEvent, CdcSlotReader};
use crate::exec::MemoryReservation;
use crate::exec::spill::memory::refuse_nth_admission;
use crate::exec::spill::run_file::fail_run_reads_after;
use crate::{CancelToken, EvictionReason, SqlResult, SqlSession};

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
    /// Views to compare with the queries they were created from.
    views: Vec<(String, String)>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        Self::with_config(name, DbConfig::default())
    }

    fn with_config(name: &str, config: DbConfig) -> Self {
        let dir = std::env::temp_dir().join(format!("fdb_imv_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, config).unwrap());
        let fx = Self {
            dir,
            db,
            views: Vec::new(),
        };
        fx.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL, s VARCHAR)");
        fx.sql("CREATE TABLE u (g BIGINT PRIMARY KEY, name VARCHAR)");
        fx.sql("INSERT INTO t VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, NULL)");
        fx.sql("INSERT INTO u VALUES (1, 'one'), (3, 'three')");
        fx
    }

    fn view(&mut self, name: &str, query: &str) -> Arc<MaterializedView> {
        let view = self
            .db
            .create_in_memory_view(name, query, ViewRefreshMode::Sync, Some(1 << 20))
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        self.views.push((name.into(), query.into()));
        view
    }

    fn run(&self, sql: &str) -> Result<SqlResult> {
        SqlSession::new(Arc::clone(&self.db)).execute(sql)
    }

    fn sql(&self, sql: &str) {
        self.run(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn rows(&self, sql: &str) -> Vec<String> {
        let SqlResult::Query { rows, .. } = self.run(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
        else {
            panic!("expected rows")
        };
        let mut rows: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
        rows.sort();
        rows
    }

    fn check(&self) {
        for (name, query) in &self.views {
            if self.db.get_view(name).unwrap().check_live().is_ok() {
                assert_eq!(
                    self.rows(&format!("SELECT * FROM {name}")),
                    self.rows(query),
                    "{name}"
                );
            }
        }
    }

    fn assert_evicted(&self, name: &str, started: &str, ts: u64) {
        let evicted = |err: Error| {
            assert!(
                matches!(&err, Error::ViewEvicted { view, at_commit_ts, cause, .. }
                    if view == name && *at_commit_ts == ts && cause == started),
                "{err:?}"
            )
        };
        evicted(self.run(&format!("SELECT * FROM {name}")).unwrap_err());
        evicted(self.db.view_applied_commit_ts(name).unwrap_err());
        evicted(self.db.wait_for_view_commit_ts(name, 1, None).unwrap_err());
        evicted(self.db.open_view_cdc_reader(name).err().unwrap());
        let view = self.db.get_view(name).unwrap();
        evicted(view.snapshot_output().unwrap_err());
        evicted(view.materialize_rows().unwrap_err());
        let stats = self.db.view_memory_stats(name).unwrap();
        assert_eq!((stats.evicted_at, stats.state_bytes), (Some(ts), 0));
    }

    fn close(self) {
        assert!(Arc::into_inner(self.db).is_some(), "database still shared");
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Take all but `leave` bytes of the view's memory.
fn hog(view: &MaterializedView, leave: usize) -> MemoryReservation {
    let pool = view.memory_for_test();
    let mut res = pool.reserve("test_hog", None);
    res.try_grow(pool.available_bytes() - leave).unwrap();
    res
}

const QUERIES: [(&str, &str); 9] = [
    ("linear", "SELECT id, s FROM t WHERE g > 0"),
    (
        "agg",
        "SELECT g, COUNT(*) AS c, SUM(id) AS n, MIN(s) AS m FROM t GROUP BY g",
    ),
    ("joined", "SELECT t.id, u.name FROM t JOIN u ON t.g = u.g"),
    (
        "outer_joined",
        "SELECT t.id, u.name FROM t FULL JOIN u ON t.g = u.g",
    ),
    ("semi", "SELECT id FROM t WHERE g IN (SELECT g FROM u)"),
    (
        "anti",
        "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.g = t.g)",
    ),
    ("distinct_g", "SELECT DISTINCT g FROM t"),
    ("top", "SELECT id, g FROM t ORDER BY g DESC, id LIMIT 3"),
    (
        "win",
        "SELECT id, SUM(id) OVER (PARTITION BY g ORDER BY id) AS r FROM t",
    ),
];

#[test]
fn steps_never_try_to_write_files_and_match_the_query() {
    let mut fx = Fixture::new("no_files");
    for (name, query) in QUERIES {
        fx.view(name, query);
    }
    fx.view("over_agg", "SELECT c, COUNT(*) AS n FROM agg GROUP BY c");
    fx.view("same_agg", "SELECT * FROM agg");
    let recorded = fx.db.cdc.bytes_appended();
    let mut seed = 7u64;
    let mut random = |n: u64| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    for step in 0..400 {
        let (id, g) = (random(60), random(8));
        match random(5) {
            0 => fx.sql(&format!("DELETE FROM t WHERE id = {id}")),
            1 => fx.sql(&format!(
                "UPDATE t SET g = {g}, s = 'u{step}' WHERE id = {id}"
            )),
            2 => fx.sql(&format!("DELETE FROM u WHERE g = {g}")),
            3 => fx.sql(&format!(
                "INSERT INTO u VALUES ({g}, 'n{step}') ON CONFLICT DO NOTHING"
            )),
            _ => fx.sql(&format!(
                "INSERT INTO t VALUES ({id}, {g}, 's{step}') ON CONFLICT DO NOTHING"
            )),
        }
        if step % 40 == 39 {
            fx.check();
        }
    }
    for (name, _) in &fx.views {
        let view = fx.db.get_view(name).unwrap();
        assert_eq!(view.files_refused(), 0, "{name}");
        assert_eq!(view.spine_stats().disk_runs, 0, "{name}");
    }
    assert_eq!(fx.db.stats().in_memory_views.evictions, 0);
    assert_eq!(fx.db.cdc.bytes_appended(), recorded, "nothing was recorded");
    fx.close();
}

/// The first refusal merges the state and tries again, so it does not cost the view.
#[test]
fn one_refused_allocation_neither_fails_the_commit_nor_evicts() {
    let mut fx = Fixture::new("refuse_one");
    fx.view("agg", QUERIES[1].1);
    fx.view("joined", QUERIES[2].1);
    let table = fx.db.table_id("t").unwrap();
    let mut refused_by_views = 0;
    for nth in 0.. {
        let mut txn = fx.db.begin_txn();
        let id = 100 + nth as i64;
        txn.insert(table, vec![Value::Int64(id), Value::Int64(1), Value::Null])
            .unwrap();
        let (committed, refused) = refuse_nth_admission(nth, || txn.commit());
        committed.unwrap_or_else(|e| panic!("admission {nth} ({refused:?}): {e}"));
        fx.check();
        if refused.is_none() {
            break;
        }
        refused_by_views += 1;
    }
    assert!(refused_by_views > 10, "{refused_by_views}");
    assert_eq!(fx.db.stats().in_memory_views.evictions, 0);
    fx.close();
}

/// Nothing but its readers would notice that a view without contents missed a change.
#[test]
fn one_refused_allocation_loses_no_change_of_a_view_without_contents() {
    for group in [true, false] {
        let mut config = DbConfig::default();
        config.group_commit.enabled = group;
        let fx = Fixture::with_config(&format!("refuse_changes_{group}"), config);
        fx.sql(
            "CREATE MATERIALIZED VIEW v IN MEMORY (contents = none) AS
             SELECT id, s FROM t WHERE g > 0",
        );
        let view = fx.db.get_view("v").unwrap();
        let mut reader = fx.db.open_view_cdc_reader("v").unwrap();
        let table = fx.db.table_id("t").unwrap();
        for nth in 0.. {
            assert!(nth < 1000);
            let mut txn = fx.db.begin_txn();
            let id = 100 + nth as i64;
            txn.insert(table, vec![Value::Int64(id), Value::Int64(1), Value::Null])
                .unwrap();
            let (committed, refused) = refuse_nth_admission(nth, || txn.commit());
            let ts = committed.unwrap_or_else(|e| panic!("admission {nth} ({refused:?}): {e}"));
            assert_eq!(reader.next_batch().unwrap().unwrap().commit_ts, ts);
            assert!(reader.next_batch().unwrap().is_none());
            assert!(!view.exact_in_progress() && view.in_flight_reservations() == 0);
            if refused.is_none() {
                assert!(nth > 1, "{nth}");
                break;
            }
        }
        // Nothing else fits, so it is given up like every other view.
        let hogged = hog(&view, 64);
        fx.sql("INSERT INTO t VALUES (10, 5, 'x')");
        let ts = fx.db.latest_commit_ts();
        for error in [
            reader.next_batch().err(),
            fx.db.view_applied_commit_ts("v").err(),
            fx.db.open_view_cdc_reader("v").err(),
        ] {
            assert!(
                matches!(&error, Some(Error::ViewEvicted {
                    at_commit_ts,
                    reason: EvictionReason::OutOfMemory { .. },
                    ..
                }) if *at_commit_ts == ts),
                "{error:?}"
            );
        }
        drop((hogged, reader));
        assert_eq!(fx.db.view_memory_stats("v").unwrap().used_bytes, 0);
        drop(view);
        fx.close();
    }
}

#[test]
fn a_full_view_is_evicted_with_its_dependents_and_the_commit_succeeds() {
    let mut fx = Fixture::new("evict");
    let agg = fx.view("agg", QUERIES[1].1);
    fx.view("over_agg", "SELECT c, COUNT(*) AS n FROM agg GROUP BY c");
    fx.view("joined", QUERIES[2].1);
    fx.sql("CREATE MATERIALIZED VIEW kept AS SELECT g, COUNT(*) AS c FROM t GROUP BY g");
    let mut reader = fx.db.open_view_cdc_reader("agg").unwrap();
    fx.sql("INSERT INTO t VALUES (10, 5, 'x')");
    let old = agg.snapshot_output().unwrap();

    let hogged = hog(&agg, 64);
    fx.sql("INSERT INTO t VALUES (11, 6, 'y')");
    let ts = fx.db.latest_commit_ts();
    fx.assert_evicted("agg", "agg", ts);
    fx.assert_evicted("over_agg", "agg", ts);
    let stats = fx.db.stats().in_memory_views;
    assert_eq!((stats.evictions, stats.evicted_out_of_memory), (2, 2));
    fx.check();
    assert_eq!(fx.rows("SELECT * FROM kept").len(), 4);
    // The subscriber gets what was queued, then the reason.
    assert!(reader.next_batch().unwrap().is_some());
    assert!(matches!(
        reader.next_batch(),
        Err(Error::ViewEvicted { .. })
    ));
    // A reader that started before is not disturbed.
    let cancel = AtomicBool::new(false);
    let mut rows = 0;
    let mut scan = old.scan_all(&cancel).unwrap();
    while let Some((batch, _)) = scan.next_batch().unwrap() {
        rows += batch.num_rows();
    }
    assert_eq!(rows, 3);
    drop(scan);

    // Later commits and checkpoints go on, and transactions stop keeping changes for nobody.
    fx.sql("DELETE FROM t WHERE id = 11");
    fx.db.checkpoint().unwrap();
    fx.check();
    assert!(
        fx.db
            .create_in_memory_view("late", "SELECT * FROM agg", ViewRefreshMode::Sync, None)
            .is_err()
    );
    let err = fx.run("DROP TABLE t").unwrap_err().to_string();
    assert!(err.contains("agg"), "{err}");
    drop((hogged, old, reader, agg));
    for view in ["over_agg", "agg"] {
        fx.sql(&format!("DROP MATERIALIZED VIEW {view}"));
    }
    fx.views.retain(|(name, _)| name == "joined");
    let joined_used = fx.db.view_memory_stats("joined").unwrap().used_bytes;
    assert_eq!(fx.db.stats().in_memory_views.claimed_bytes, joined_used);
    assert!(joined_used > 0 && joined_used < (1 << 20));
    fx.view("agg", QUERIES[1].1);
    fx.sql("INSERT INTO t VALUES (12, 6, 'z')");
    fx.check();
    fx.close();
}

#[test]
fn a_commit_that_fails_after_preparing_an_eviction_leaves_the_view() {
    let mut fx = Fixture::with_config(
        "failed_commit",
        DbConfig {
            sync_on_commit: true,
            ..Default::default()
        },
    );
    let agg = fx.view("agg", QUERIES[1].1);
    let before = fx.rows("SELECT * FROM agg");
    let table = fx.db.table_id("t").unwrap();
    let hogged = hog(&agg, 64);
    let mut txn = fx.db.begin_txn();
    txn.insert(table, vec![Value::Int64(9), Value::Int64(9), Value::Null])
        .unwrap();
    *fx.db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(|| panic!("injected sync panic")));
    assert!(catch_unwind(AssertUnwindSafe(|| txn.commit())).is_err());
    assert!(!agg.exact_in_progress());
    assert_eq!(fx.rows("SELECT * FROM agg"), before);
    drop(hogged);
    fx.sql("INSERT INTO t VALUES (9, 9, NULL)");
    fx.check();
    assert_eq!(fx.db.stats().in_memory_views.evictions, 0);
    drop(agg);
    fx.close();
}

#[test]
fn publishing_an_eviction_does_not_allocate() {
    let mut fx = Fixture::new("no_alloc");
    let agg = fx.view("agg", QUERIES[1].1);
    fx.view("over_agg", "SELECT c, COUNT(*) AS n FROM agg GROUP BY c");
    let reader = fx.db.open_view_cdc_reader("agg").unwrap();
    let hogged = hog(&agg, 64);
    reset_stage3_alloc_probe(&fx.db);
    fx.sql("INSERT INTO t VALUES (9, 9, NULL)");
    assert_eq!(stage3_alloc_probe(&fx.db), (0, 1));
    assert_eq!(fx.db.stats().in_memory_views.evictions, 2);
    drop((hogged, reader, agg));
    fx.close();
}

/// A commit that chose its views before another one evicted them.
#[test]
fn a_commit_waiting_behind_an_eviction_skips_the_view() {
    let mut fx = Fixture::new("race");
    let agg = fx.view("agg", QUERIES[1].1);
    let hogged = hog(&agg, 64);
    let table = fx.db.table_id("t").unwrap();
    let insert = move |db: &Database, id: i64| {
        let mut txn = db.begin_txn();
        txn.insert(table, vec![Value::Int64(id), Value::Int64(id), Value::Null])
            .unwrap();
        txn.commit().unwrap()
    };
    let (started, second) = std::sync::mpsc::channel();
    let db = Arc::clone(&fx.db);
    fx.db
        .views
        .set_test_after_fallback_locks_hook(Box::new(move || {
            let thread = std::thread::spawn(move || insert(&db, 21));
            // Long enough for it to queue up behind the lock this commit holds.
            std::thread::sleep(Duration::from_millis(300));
            started.send(thread).unwrap();
        }));
    let ts = insert(&fx.db, 20);
    assert_eq!(second.recv().unwrap().join().unwrap(), ts + 1);
    fx.assert_evicted("agg", "agg", ts);
    assert_eq!(fx.rows("SELECT id FROM t WHERE id >= 20").len(), 2);
    drop((hogged, agg));
    fx.close();
}

/// Somebody relies on a durable view, so there the commit fails instead.
#[test]
fn an_overflowing_sum_fails_the_commit_only_for_a_durable_view() {
    let mut fx = Fixture::new("overflow");
    let sum = "SELECT SUM(id) AS n FROM t";
    fx.view("agg", sum);
    fx.sql(&format!("CREATE MATERIALIZED VIEW durable AS {sum}"));
    fx.sql(&format!(
        "INSERT INTO t VALUES ({}, 1, NULL)",
        i64::MAX - 10
    ));
    // The in-memory view is prepared first, and its eviction is discarded with the commit.
    let insert = "INSERT INTO t VALUES (100, 1, NULL)";
    let err = fx.run(insert).unwrap_err();
    assert!(
        matches!(&err, Error::SqlExec(m) if m.contains("overflow")),
        "{err:?}"
    );
    assert_eq!(fx.db.stats().in_memory_views.evictions, 0);
    fx.check();
    fx.sql("DROP MATERIALIZED VIEW durable");
    fx.sql(insert);
    fx.assert_evicted("agg", "agg", fx.db.latest_commit_ts());
    let stats = fx.db.stats().in_memory_views;
    assert_eq!((stats.evictions, stats.evicted_failed), (1, 1));
    fx.close();
}

/// Both commit paths: `halves` alone takes the fast one until its query fails.
#[test]
fn a_failed_commit_keeps_a_view_whose_query_failed() {
    let mut fx = Fixture::with_config(
        "failed_query",
        DbConfig {
            sync_on_commit: true,
            ..Default::default()
        },
    );
    fx.view("halves", "SELECT id, 10 / (g - 9) AS q FROM t");
    let table = fx.db.table_id("t").unwrap();
    for step in 0..2 {
        let mut txn = fx.db.begin_txn();
        txn.insert(table, vec![Value::Int64(9), Value::Int64(9), Value::Null])
            .unwrap();
        *fx.db.wal.test_sync_hook.lock().unwrap() =
            Some(Box::new(|| panic!("injected sync panic")));
        assert!(catch_unwind(AssertUnwindSafe(|| txn.commit())).is_err());
        assert!(!fx.db.get_view("halves").unwrap().exact_in_progress());
        assert_eq!(fx.db.stats().in_memory_views.evictions, 0);
        fx.check();
        fx.sql(&format!("INSERT INTO t VALUES ({}, 7, NULL)", 50 + step));
        fx.check();
        if step == 0 {
            fx.view("over", "SELECT q, COUNT(*) AS n FROM halves GROUP BY q");
        }
    }
    reset_stage3_alloc_probe(&fx.db);
    fx.sql("INSERT INTO t VALUES (9, 9, NULL)");
    assert_eq!(stage3_alloc_probe(&fx.db), (0, 1));
    let ts = fx.db.latest_commit_ts();
    fx.assert_evicted("halves", "halves", ts);
    fx.assert_evicted("over", "halves", ts);
    let err = fx.run("SELECT * FROM over").unwrap_err().to_string();
    assert!(
        err.contains("view 'halves' failed (SQL execution error: division by zero)"),
        "{err}"
    );
    fx.close();
}

/// The in-memory view reads the changes of the durable one, which are on disk. If that fails, its
/// query is not to blame.
#[test]
fn a_failed_read_of_a_durable_view_fails_the_commit() {
    let mut fx = Fixture::with_config(
        "read_error",
        DbConfig {
            exec: ExecutionConfig {
                spine_mem_budget_bytes: 1024,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    fx.sql("CREATE MATERIALIZED VIEW up AS SELECT id, g, s FROM t");
    let table = fx.db.table_id("t").unwrap();
    // One commit of 200 rows, of which only the first `reads` reads work.
    let commit = |first: i64, reads: usize| {
        let mut txn = fx.db.begin_txn();
        for id in first..first + 200 {
            let text = Value::VarChar(format!("{id:050}"));
            txn.insert(table, vec![Value::Int64(id), Value::Int64(id % 7), text])
                .unwrap();
        }
        fail_run_reads_after(reads, || txn.commit())
    };
    let (committed, of_durable) = commit(1000, usize::MAX);
    committed.unwrap();
    fx.db
        .create_in_memory_view(
            "copy",
            "SELECT id, s FROM up",
            ViewRefreshMode::Sync,
            Some(4 << 20),
        )
        .unwrap();
    let mut failed = 0;
    loop {
        let (committed, _) = commit(2000, failed);
        match committed {
            Ok(_) => break,
            Err(Error::Io(err)) => assert!(err.to_string().contains("injected"), "{err}"),
            Err(err) => panic!("read {failed}: {err:?}"),
        }
        assert_eq!(fx.db.stats().in_memory_views.evictions, 0, "read {failed}");
        failed += 1;
    }
    assert!(failed > of_durable, "{failed} reads, {of_durable} before");
    fx.views
        .push(("copy".into(), "SELECT id, s FROM up".into()));
    fx.views
        .push(("up".into(), "SELECT id, g, s FROM t".into()));
    fx.check();
    assert_eq!(fx.rows("SELECT id FROM copy").len(), 403);
    fx.close();
}

#[test]
fn a_full_async_view_is_evicted_and_gives_up_its_history() {
    let fx = Fixture::new("async");
    let view = fx
        .db
        .create_in_memory_view("a", QUERIES[1].1, ViewRefreshMode::Async, Some(1 << 20))
        .unwrap();
    let ts = fx.db.latest_commit_ts();
    assert!(
        fx.db
            .cdc
            .recording_policy()
            .includes(fx.db.table_id("t").unwrap())
    );
    let hogged = hog(&view, 64);
    fx.sql("INSERT INTO t VALUES (9, 9, NULL)");
    let pin_gone = |fx: &Fixture| {
        !fx.db
            .cdc
            .recording_policy()
            .includes(fx.db.table_id("t").unwrap())
    };
    // The worker waits for whoever holds the memory, here for good, until it is given back.
    std::thread::sleep(Duration::from_millis(100));
    assert!(view.check_live().is_ok());
    drop(hogged);
    let deadline = Instant::now() + Duration::from_secs(20);
    assert!(
        fx.db
            .wait_for_view_commit_ts("a", ts + 1, Some(Duration::from_secs(20)))
            .unwrap()
    );
    assert_eq!(fx.rows("SELECT * FROM a"), fx.rows(QUERIES[1].1));

    view.record_async_error(&Error::MemoryLimitExceeded {
        requested: 2,
        limit: 1,
        scope: crate::error::MemoryLimitScope::View,
    });
    fx.assert_evicted("a", "a", ts + 1);
    assert!(matches!(
        fx.run("SELECT * FROM a").unwrap_err(),
        Error::ViewEvicted {
            reason: EvictionReason::OutOfMemory {
                requested: 2,
                limit: 1
            },
            ..
        }
    ));
    fx.sql("INSERT INTO t VALUES (10, 9, NULL)");
    drop(view);
    fx.sql("DROP MATERIALIZED VIEW a");
    assert!(pin_gone(&fx) && Instant::now() < deadline);
    fx.close();
}

#[test]
fn an_unused_in_memory_view_expires() {
    let mut fx = Fixture::new("ttl");
    fx.view("v", QUERIES[1].1);
    let lsn = fx.db.stats().current_lsn;
    fx.sql("ALTER MATERIALIZED VIEW v SET (ttl_secs = 100)");
    fx.db.views.usage_clock().skip(Duration::from_secs(60));
    fx.check();
    fx.db.views.usage_clock().skip(Duration::from_secs(60));
    fx.db.view_ttl.sweep();
    assert!(fx.db.get_view("v").is_some(), "it was read a minute ago");
    fx.db.views.usage_clock().skip(Duration::from_secs(60));
    fx.db.view_ttl.sweep();
    assert!(fx.db.get_view("v").is_none());
    assert_eq!(fx.db.stats().view_ttl.expired, 1);
    assert_eq!(fx.db.stats().in_memory_views.claimed_bytes, 0);
    assert_eq!(fx.db.stats().current_lsn, lsn, "the catalog never had it");
    fx.close();
}

/// Queued changes are charged to the view, so a subscriber that never reads must lose first.
#[test]
fn a_stalled_subscriber_is_cut_off_before_it_costs_the_view() {
    let mut fx = Fixture::new("stalled");
    fx.view("v", "SELECT id, s FROM t WHERE id < 50");
    let mut reader = fx.db.open_view_cdc_reader("v").unwrap();
    let text = "x".repeat(20_000);
    for step in 0..100 {
        fx.sql(&format!("UPDATE t SET s = '{step}{text}' WHERE id = 1"));
    }
    let stats = fx.db.view_memory_stats("v").unwrap();
    assert_eq!(stats.evicted_at, None);
    // Only a few old versions of the one long row are left.
    assert!(stats.state_bytes < 256 << 10, "{stats:?}");
    fx.check();
    assert!(matches!(
        reader.next_batch(),
        Err(Error::CdcSlotExpired { .. })
    ));
    drop(reader);
    fx.close();
}

/// Reading an evicted view fails, which is not a use. It expires and gives its budget back.
#[test]
fn an_evicted_view_expires_after_its_last_successful_use() {
    let mut fx = Fixture::new("ttl_evicted");
    let view = fx.view("v", QUERIES[1].1);
    fx.db
        .set_view_ttl("v", Some(Duration::from_secs(100)))
        .unwrap();
    let hogged = hog(&view, 64);
    fx.sql("INSERT INTO t VALUES (9, 9, NULL)");
    drop((hogged, view));
    fx.db.views.usage_clock().skip(Duration::from_secs(60));
    fx.assert_evicted("v", "v", fx.db.latest_commit_ts());
    fx.db.views.usage_clock().skip(Duration::from_secs(60));
    fx.db.view_ttl.sweep();
    assert!(fx.db.get_view("v").is_none());
    let stats = fx.db.stats().in_memory_views;
    assert_eq!((stats.views, stats.claimed_bytes), (0, 0));
    fx.view("v", QUERIES[1].1);
    fx.check();
    fx.close();
}

/// Merging keeps the retractions of a small view that changes all the time from piling up.
#[test]
fn constant_updates_do_not_use_up_a_small_view() {
    let mut fx = Fixture::new("space");
    fx.view("agg", QUERIES[1].1);
    fx.view("copy", "SELECT * FROM t");
    for step in 0..2000 {
        fx.sql(&format!(
            "UPDATE t SET s = 'step {step}' WHERE id = {}",
            step % 3 + 1
        ));
    }
    fx.check();
    for view in ["agg", "copy"] {
        let stats = fx.db.view_memory_stats(view).unwrap();
        assert!(stats.runs <= 64, "{view}: {stats:?}");
        assert!(stats.state_bytes < 64 << 10, "{view}: {stats:?}");
        assert!(stats.peak_bytes < 256 << 10, "{view}: {stats:?}");
    }
    fx.close();
}

/// Views on one table see the same commits. They would always have the same number of runs, and
/// merge them in the same commit, if they did not share a budget.
#[test]
fn views_take_turns_with_large_merges() {
    const VIEWS: usize = 8;
    const ROWS: i64 = 2_000;
    let mut config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    config.exec.in_memory_view_default_limit_bytes = 16 << 20;
    let mut fx = Fixture::with_config("turns", config);
    let table = fx.db.table_id("t").unwrap();
    let text = |id: i64, change: usize| {
        let text = format!("{id} {change} {}", "x".repeat(1000));
        (2usize, Value::VarChar(text))
    };
    let mut txn = fx.db.begin_txn();
    let rows: Vec<_> = (0..ROWS)
        .map(|id| {
            let row = vec![Value::Int64(10 + id), Value::Int64(1), text(id, 0).1];
            txn.insert(table, row).unwrap()
        })
        .collect();
    txn.commit().unwrap();
    for i in 0..VIEWS {
        let (name, query) = (format!("v{i}"), format!("SELECT * FROM t WHERE id > {i}"));
        let mode = ViewRefreshMode::Sync;
        fx.db
            .create_in_memory_view(&name, &query, mode, None)
            .unwrap();
        fx.views.push((name, query));
    }
    let runs = |fx: &Fixture| -> Vec<usize> {
        let views = fx.views.iter();
        views
            .map(|(name, _)| fx.db.get_view(name).unwrap().spine_stats().mem_runs)
            .collect()
    };
    assert_eq!(runs(&fx), [1; VIEWS]);
    let (mut apart, mut most) = (0, 0);
    for change in 0..400 {
        let id = change * 7 % ROWS as usize;
        let mut txn = fx.db.begin_txn();
        txn.update(table, rows[id], &[text(id as i64, change)])
            .unwrap();
        txn.commit().unwrap();
        let runs = runs(&fx);
        apart += usize::from(runs.iter().any(|&n| n != runs[0]));
        most = most.max(runs.into_iter().max().unwrap());
    }
    // Those that waited are out of step from then on, which spreads later merges as well.
    assert!(apart > 0);
    assert!(most < 24, "{most} runs");
    fx.check();
    assert_eq!(fx.db.stats().in_memory_views.evictions, 0);
    fx.close();
}

/// A new view catches up with the last commits while others wait. Without a limit, an app could stop
/// everybody with a slow one.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn a_new_view_holds_up_commits_no_longer_than_its_limit() {
    // It compares every changed row with many numbers. So many rows take over 100 ms.
    const SLOW: usize = if cfg!(debug_assertions) { 2 } else { 200 };
    let slow = "SELECT t.id FROM t, generate_series(1, 50000) AS x(i) WHERE x.i + t.g = 2";
    // Insert that many rows before each of the first `rounds` times that the view keeps others out.
    let insert_before = |db: &Arc<Database>,
                         rounds: usize,
                         rows: usize,
                         cancel: Option<CancelToken>| {
        let weak = Arc::downgrade(db);
        *db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |call| {
            if call < rounds {
                let db = weak.upgrade().unwrap();
                let sql = format!(
                    "INSERT INTO t SELECT {} + i, 1, 'slow' FROM generate_series(1, {rows}) AS x(i)",
                    10_000 * (call + 1)
                );
                SqlSession::new(db).execute(&sql).unwrap();
                if let Some(cancel) = cancel.clone() {
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(100));
                        cancel.cancel();
                    });
                }
            }
        }));
    };
    for (rounds, limit, created) in [(1, 20, true), (3, 20, false), (3, 0, true)] {
        let mut fx = Fixture::new("slow_creation");
        insert_before(&fx.db, rounds, SLOW, None);
        let sql = format!(
            "CREATE MATERIALIZED VIEW v IN MEMORY (limit_step_ms = {limit})
             AS {slow}"
        );
        let result = fx.run(&sql);
        *fx.db.test_seed_register_hook.lock().unwrap() = None;
        let stats = fx.db.stats();
        if created {
            result.unwrap();
            fx.views.push(("v".into(), slow.into()));
            assert_eq!(stats.view_seeds.gated_timeouts, u64::from(limit > 0));
        } else {
            let limit = Duration::from_millis(limit);
            assert!(
                matches!(&result, Err(Error::ViewTooSlow { view, limit: found })
                    if view == "v" && *found == limit),
                "{result:?}"
            );
            assert_eq!(stats.view_seeds.gated_timeouts, 3);
            assert_eq!(stats.in_memory_views.claimed_bytes, 0);
            // Nothing is left of it.
            fx.view("v", "SELECT id, g FROM t");
        }
        fx.sql("INSERT INTO t VALUES (200, 1, 'after')");
        fx.check();
        fx.close();
    }

    let fx = Fixture::new("cancelled_creation");
    let token = CancelToken::new();
    insert_before(&fx.db, 1, 100 * SLOW, Some(token.clone()));
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    session.set_cancel_token(Some(token));
    let sql = format!("CREATE MATERIALIZED VIEW v IN MEMORY (limit_step_ms = 60000) AS {slow}");
    let result = session.execute(&sql);
    assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
    assert_eq!(fx.db.stats().view_seeds.gated_timeouts, 0);
    drop(session);
    fx.sql("DELETE FROM t WHERE id >= 10000");
    fx.close();
}

/// The time can also end while the last commits are read, not only while they are applied. The view
/// must not skip those that it had read already.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn a_new_view_that_runs_out_of_time_while_reading_loses_no_commits() {
    let mut fx = Fixture::new("timeout_while_reading");
    let weak = Arc::downgrade(&fx.db);
    // Right before the view keeps others out for the first time.
    *fx.db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |call| {
        if call == 0 {
            let db = weak.upgrade().unwrap();
            let mut session = SqlSession::new(Arc::clone(&db));
            for sql in [
                "INSERT INTO t VALUES (100, 1, 'late')",
                "DELETE FROM t WHERE id = 1",
                "INSERT INTO t VALUES (101, 1, 'late')",
            ] {
                session.execute(sql).unwrap();
            }
            // Use up the time after the first of them.
            *db.test_seed_read_hook.lock().unwrap() = Some(Box::new(|stopped| {
                let start = std::time::Instant::now();
                while !stopped.load(AtomicOrdering::Acquire) {
                    assert!(start.elapsed() < Duration::from_secs(60));
                    std::hint::spin_loop();
                }
            }));
        }
    }));
    let query = "SELECT id FROM t";
    fx.sql(&format!(
        "CREATE MATERIALIZED VIEW v IN MEMORY (limit_step_ms = 50) AS {query}"
    ));
    *fx.db.test_seed_register_hook.lock().unwrap() = None;
    fx.views.push(("v".into(), query.into()));
    assert_eq!(fx.db.stats().view_seeds.gated_timeouts, 1);
    fx.check();
    fx.sql("INSERT INTO t VALUES (200, 1, 'after')");
    fx.check();
    fx.close();
}

/// The timestamps of all commits that a slot still has to read.
fn commits_of(slot: &mut CdcSlotReader) -> Vec<u64> {
    let mut found = Vec::new();
    loop {
        match slot.next_event().unwrap() {
            Some(CdcReadEvent::Batch(batch)) => found.push(batch.commit_ts),
            Some(_) => {}
            None => return found,
        }
    }
}

/// Counts the syncs of `data.pax` and `wal.log` and the steps of writing `manifest.current`.
fn count_syncs(fx: &Fixture) -> (Arc<AtomicU64>, fault::Installed) {
    let count = Arc::new(AtomicU64::new(0));
    let observer: crate::storage::disk::IoObserver = {
        let count = Arc::clone(&count);
        Arc::new(move |_| _ = count.fetch_add(1, AtomicOrdering::SeqCst))
    };
    *fx.db.disk.test_observer.lock().unwrap() = Some(Arc::clone(&observer));
    *fx.db.wal.test_observer.lock().unwrap() = Some(observer);
    let steps = Arc::clone(&count);
    let installed = fault::install(&fx.dir, move |_| {
        steps.fetch_add(1, AtomicOrdering::SeqCst);
        Ok(())
    });
    (count, installed)
}

/// Run `hook` while the next view reads its first rows.
fn while_seeding(db: &Database, hook: impl FnOnce() + Send + 'static) {
    *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(hook));
}

/// Nobody has to wait for the disk when an app opens a query, and it can do so all the time.
#[test]
fn creating_and_dropping_a_view_syncs_no_file() {
    let fx = Fixture::new("no_sync");
    let manifest = fx.dir.join("cdc").join("manifest.current");
    let (before, seq) = (std::fs::read(&manifest).ok(), fx.db.cdc.test_manifest_seq());
    let (count, _installed) = count_syncs(&fx);
    for options in ["", "(contents = none)"] {
        for (name, query) in QUERIES {
            // Only simple queries can have no contents.
            if !options.is_empty() && name != "linear" {
                continue;
            }
            for mode in ["SYNC", "ASYNC"] {
                if !options.is_empty() && mode == "ASYNC" {
                    continue;
                }
                fx.sql(&format!(
                    "CREATE MATERIALIZED VIEW v REFRESH {mode} IN MEMORY {options} AS {query}"
                ));
                fx.sql("DROP MATERIALIZED VIEW v");
            }
        }
    }
    // One that does not have enough memory, and one that is cancelled while it reads.
    let db = &fx.db;
    let query = QUERIES[2].1;
    let small = db.create_in_memory_view("v", query, ViewRefreshMode::Sync, Some(1));
    assert!(small.is_err());
    let token = CancelToken::new();
    let mut session = SqlSession::new(Arc::clone(db));
    session.set_cancel_token(Some(token.clone()));
    while_seeding(db, move || token.cancel());
    let cancelled = session.execute(&format!(
        "CREATE MATERIALIZED VIEW v REFRESH SYNC IN MEMORY AS {query}"
    ));
    assert!(matches!(cancelled, Err(Error::Cancelled)), "{cancelled:?}");
    drop(session);

    assert_eq!(count.load(AtomicOrdering::SeqCst), 0);
    assert_eq!(db.cdc.test_manifest_seq(), seq);
    assert_eq!(std::fs::read(&manifest).ok(), before);
    assert!(db.cdc_recording_scope().is_empty());
    for table in ["t", "u"] {
        let table = db.table_id(table).unwrap();
        assert_eq!(db.cdc.test_in_memory_floor(table), 0);
    }
    // The counters work.
    fx.sql("INSERT INTO t VALUES (9, 9, NULL)");
    assert!(count.load(AtomicOrdering::SeqCst) > 0);
    fx.close();
}

/// It is the first change that this database records, so the log begins with it.
#[test]
fn the_first_recorded_change_reaches_the_view_that_is_reading() {
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let fx = Fixture::new("first_frame");
        let db = Arc::clone(&fx.db);
        while_seeding(&fx.db, move || {
            let mut session = SqlSession::new(db);
            for id in 10..13 {
                let sql = format!("INSERT INTO t VALUES ({id}, 1, 'meanwhile')");
                session.execute(&sql).unwrap();
            }
        });
        let query = QUERIES[0].1;
        let view = fx.db.create_in_memory_view("v", query, mode, None).unwrap();
        if mode == ViewRefreshMode::Async {
            let ts = fx.db.latest_commit_ts();
            fx.db.wait_for_view_commit_ts("v", ts, None).unwrap();
        }
        assert_eq!(fx.rows("SELECT * FROM v"), fx.rows(query));
        assert_eq!(fx.rows(query).len(), 6);
        // It did not have to begin again.
        let stats = fx.db.stats().view_seeds;
        assert_eq!((stats.fresh_snapshots, stats.gated_history_gaps), (0, 0));
        drop(view);
        fx.close();
    }
}

/// The commits of which the log has a change to `table`, from `from` on.
fn recorded(db: &Database, table: TableId, from: u64) -> Vec<u64> {
    let mut reader = db.open_cdc_reader(from, Some(vec![table])).unwrap();
    std::iter::from_fn(|| reader.next_batch().unwrap().map(|batch| batch.commit_ts)).collect()
}

/// If the manifest claims to have the changes to `table` after a crash, it has all of them.
fn check_claim(dir: &std::path::Path, table: TableId, commits: &[u64], case: &str) {
    let copy = dir.with_extension("crash");
    let _ = std::fs::remove_dir_all(&copy);
    crash_copy(dir, &copy);
    let db = Database::open(&copy, DbConfig::default()).unwrap();
    let head = db.latest_commit_ts();
    let status = db.cdc_table_status(table);
    assert_eq!(status.complete_from.is_some(), status.enabled, "{case}");
    assert_eq!(db.cdc.test_in_memory_floor(table), 0, "{case}");
    if let Some(from) = status.complete_from {
        let from = from.max(status.min_available.unwrap());
        let expected: Vec<u64> = (commits.iter().copied())
            .filter(|ts| (from..=head).contains(ts))
            .collect();
        assert_eq!(recorded(&db, table, from), expected, "{case}, from {from}");
    }
    assert!(db.cdc_degradation().is_none(), "{case}");
    drop(db);
    std::fs::remove_dir_all(&copy).unwrap();
}

/// While an in-memory view reads, a slot or a stored view that needs the same table begins, ends,
/// or both. The changes of each are complete, also if the manifest cannot be written, and after a
/// crash at any step of writing it.
#[test]
fn other_consumers_begin_and_end_while_a_view_reads() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Other {
        Slot,
        View,
    }
    for other in [Other::Slot, Other::View] {
        for (begins, ends) in [(true, false), (false, true), (true, true)] {
            for fails in [false, true] {
                let case = format!("{other:?}, begins {begins}, ends {ends}, fails {fails}");
                let fx = Fixture::new("others");
                let table = fx.db.table_id("t").unwrap();
                let commits = Arc::new(Mutex::new(Vec::new()));
                let commit = {
                    let commits = Arc::clone(&commits);
                    move |db: &Arc<Database>, id: i64| {
                        let mut txn = db.begin_txn();
                        let row = vec![Value::Int64(id), Value::Int64(1), Value::Null];
                        txn.insert(table, row).unwrap();
                        // Counted before anybody can read it.
                        let mut commits = commits.lock().unwrap();
                        commits.push(txn.commit().unwrap());
                    }
                };
                let begin = move |db: &Arc<Database>| match other {
                    Other::Slot => {
                        let from = db.latest_commit_ts() + 1;
                        let tables = CdcSubscription::tables([table]);
                        db.create_cdc_slot("other", from, tables).map(drop)
                    }
                    Other::View => db
                        .create_materialized_view(
                            "other",
                            "SELECT id FROM t",
                            ViewRefreshMode::Sync,
                        )
                        .map(drop),
                };
                let end = move |db: &Arc<Database>| match other {
                    Other::Slot => {
                        let slot = db.cdc.get_slot("other")?;
                        db.drop_cdc_slot("other", slot.generation)
                    }
                    Other::View => db.drop_view("other").map(drop),
                };
                if !begins {
                    begin(&fx.db).unwrap();
                    commit(&fx.db, 100);
                }
                // Copy the files before every step of writing the manifest.
                let _installed = {
                    let (dir, commits, case) = (fx.dir.clone(), Arc::clone(&commits), case.clone());
                    fault::install(&fx.dir, move |step| {
                        // A commit in progress has the lock, and is not known to be saved.
                        if let Ok(commits) = commits.try_lock() {
                            check_claim(&dir, table, &commits, &format!("{case}, {step:?}"));
                        }
                        Ok(())
                    })
                };
                let ran = Arc::new(AtomicBool::new(false));
                while_seeding(&fx.db, {
                    let (db, ran, commit) =
                        (Arc::downgrade(&fx.db), Arc::clone(&ran), commit.clone());
                    move || {
                        let db = db.upgrade().unwrap();
                        let fail = || {
                            if fails {
                                let error = Error::Io(std::io::Error::other("injected"));
                                db.cdc.test_fail_next_manifest_write(error);
                            }
                        };
                        commit(&db, 101);
                        if begins {
                            fail();
                            assert_eq!(begin(&db).is_err(), fails);
                            // The failed attempt has left nothing behind.
                            if fails {
                                begin(&db).unwrap();
                            }
                            commit(&db, 102);
                        }
                        if ends {
                            fail();
                            let _ = end(&db);
                            commit(&db, 103);
                        }
                        ran.store(true, AtomicOrdering::SeqCst);
                    }
                });
                let query = QUERIES[0].1;
                (fx.db)
                    .create_in_memory_view("v", query, ViewRefreshMode::Sync, None)
                    .unwrap();
                assert!(ran.load(AtomicOrdering::SeqCst), "{case}");
                commit(&fx.db, 104);
                assert_eq!(fx.rows("SELECT * FROM v"), fx.rows(query), "{case}");
                let stats = fx.db.stats().view_seeds;
                assert_eq!((stats.fresh_snapshots, stats.gated_history_gaps), (0, 0));
                assert_eq!(fx.db.cdc.test_in_memory_floor(table), 0, "{case}");
                {
                    let commits = commits.lock().unwrap();
                    let status = fx.db.cdc_table_status(table);
                    let gone =
                        fx.db.cdc.get_slot("other").is_err() && fx.db.get_view("other").is_none();
                    if gone && !fails {
                        assert!(!status.enabled, "{case}");
                    } else if let Some(from) = status.complete_from {
                        let from = from.max(status.min_available.unwrap());
                        let expected: Vec<u64> =
                            commits.iter().copied().filter(|ts| *ts >= from).collect();
                        assert_eq!(recorded(&fx.db, table, from), expected, "{case}");
                    }
                    if !gone {
                        assert!(status.enabled, "{case}");
                    }
                    check_claim(&fx.dir, table, &commits, &case);
                }
                let _ = end(&fx.db);
                fx.db.checkpoint().unwrap();
                assert!(fx.db.cdc_recording_scope().is_empty(), "{case}");
                fx.close();
            }
        }
    }
}

/// The log has the changes of `t` since the view began to read, although the slot for all tables came
/// later.
#[test]
fn a_dropped_slot_for_all_tables_keeps_older_changes_for_a_view() {
    let fx = Fixture::new("all_then_some");
    let table = fx.db.table_id("t").unwrap();
    let seed = fx.db.latest_commit_ts();
    let db = Arc::downgrade(&fx.db);
    while_seeding(&fx.db, move || {
        let db = db.upgrade().unwrap();
        let mut session = SqlSession::new(Arc::clone(&db));
        let mut insert = |id| {
            let sql = format!("INSERT INTO t VALUES ({id}, 1, NULL)");
            session.execute(&sql).unwrap();
        };
        insert(10);
        insert(11);
        let from = db.latest_commit_ts() + 1;
        let all = db.create_cdc_slot("all", from, CdcSubscription::AllTables);
        insert(12);
        let some = || CdcSubscription::tables([table]);
        db.create_cdc_slot("some", from, some()).unwrap();
        db.drop_cdc_slot("all", all.unwrap().generation).unwrap();
        assert_eq!(db.cdc.test_table_recording_floor(table), seed + 1);
        db.create_cdc_slot("early", seed + 1, some()).unwrap();
        assert_eq!(recorded(&db, table, seed + 1).len(), 3);
    });
    fx.db
        .create_in_memory_view("v", QUERIES[0].1, ViewRefreshMode::Sync, None)
        .unwrap();
    assert_eq!(fx.rows("SELECT * FROM v"), fx.rows(QUERIES[0].1));
    fx.close();
}

/// A slot can begin at a change that was only recorded for a view that is still reading.
#[test]
fn a_slot_can_begin_with_changes_that_were_recorded_for_a_view() {
    let fx = Fixture::new("older_start");
    let table = fx.db.table_id("t").unwrap();
    let seed = fx.db.latest_commit_ts();
    let db = Arc::downgrade(&fx.db);
    while_seeding(&fx.db, move || {
        let db = db.upgrade().unwrap();
        let mut session = SqlSession::new(Arc::clone(&db));
        for id in 10..15 {
            let sql = format!("INSERT INTO t VALUES ({id}, 1, NULL)");
            session.execute(&sql).unwrap();
        }
        assert_eq!(db.cdc.test_table_recording_floor(table), 0);
        assert_eq!(db.cdc.test_in_memory_floor(table), seed + 1);
        assert_eq!(db.cdc_table_status(table).complete_from, Some(seed + 1));
        let tables = || CdcSubscription::tables([table]);
        let early = db.create_cdc_slot("s", seed, tables());
        assert!(matches!(early, Err(Error::CdcSlotExpired { .. })));
        db.create_cdc_slot("s", seed + 1, tables()).unwrap();
        assert_eq!(db.cdc.test_table_recording_floor(table), seed + 1);
    });
    fx.db
        .create_in_memory_view("v", QUERIES[0].1, ViewRefreshMode::Sync, None)
        .unwrap();
    fx.sql("INSERT INTO t VALUES (15, 1, NULL)");
    let copy = fx.dir.with_extension("copy");
    let _ = std::fs::remove_dir_all(&copy);
    crash_copy(&fx.dir, &copy);
    let crashed = Arc::new(Database::open(&copy, DbConfig::default()).unwrap());
    for db in [&fx.db, &crashed] {
        let mut slot = db.open_cdc_slot("s").unwrap();
        let found = commits_of(&mut slot);
        assert_eq!(found, (seed + 1..=seed + 6).collect::<Vec<_>>());
    }
    drop(crashed);
    std::fs::remove_dir_all(&copy).unwrap();
    fx.close();
}

/// All kinds of consumers come and go while others write. What each of them gets is complete, and
/// so is what the manifest claims after a crash.
#[test]
fn consumers_come_and_go_while_others_write() {
    for seed in 0..6 {
        let fx = Fixture::new(&format!("come_and_go_{seed}"));
        let table = fx.db.table_id("t").unwrap();
        fx.db
            .update_cdc_config(|config| config.segment_size_bytes = 4096)
            .unwrap();
        let stop = AtomicBool::new(false);
        let commits = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for writer in 0..2i64 {
                let (db, stop, commits) = (&fx.db, &stop, &commits);
                scope.spawn(move || {
                    let mut id = 1000 * (writer + 1);
                    while !stop.load(AtomicOrdering::Relaxed) {
                        id += 1;
                        let mut txn = db.begin_txn();
                        let text = Value::VarChar("x".repeat(100));
                        let row = vec![Value::Int64(id), Value::Int64(id % 5), text];
                        txn.insert(table, row).unwrap();
                        match txn.commit() {
                            Ok(ts) => commits.lock().unwrap().push(ts),
                            Err(Error::CdcConsumerRaced { .. }) => {}
                            Err(err) => panic!("{err}"),
                        }
                    }
                });
            }
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut random = seed * 7919 + 1;
                for step in 0..80 {
                    random = u64::wrapping_mul(random, 6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    let (name, query) = QUERIES[(random >> 40) as usize % QUERIES.len()];
                    let mode = [ViewRefreshMode::Sync, ViewRefreshMode::Async]
                        [(random >> 50) as usize % 2];
                    match (random >> 33) % 8 {
                        0..=2 => {
                            let _ = fx.db.create_in_memory_view(name, query, mode, None);
                        }
                        3 => _ = fx.db.drop_view(name),
                        4 => {
                            let _ = fx.db.create_materialized_view("stored", query, mode);
                        }
                        5 => _ = fx.db.drop_view("stored"),
                        6 => match fx.db.cdc.get_slot("s") {
                            Ok(slot) => fx.db.drop_cdc_slot("s", slot.generation).unwrap(),
                            Err(_) => {
                                let from = fx.db.latest_commit_ts() + 1;
                                // Fails if commits were not recorded since then.
                                let tables = CdcSubscription::tables([table]);
                                let _ = fx.db.create_cdc_slot("s", from, tables);
                            }
                        },
                        _ => {
                            fx.db.checkpoint().unwrap();
                        }
                    }
                    if step % 20 == 19 {
                        let copy = fx.dir.with_extension("claim");
                        let _ = std::fs::remove_dir_all(&copy);
                        crash_copy(&fx.dir, &copy);
                        let db = Database::open(&copy, DbConfig::default()).unwrap();
                        let head = db.latest_commit_ts();
                        let status = db.cdc_table_status(table);
                        if let Some(from) = status.complete_from {
                            let from = from.max(status.min_available.unwrap());
                            // The writers may not have noted their last commits yet.
                            let found = recorded(&db, table, from);
                            let known = commits.lock().unwrap();
                            for ts in known.iter().filter(|ts| (from..=head).contains(ts)) {
                                assert!(found.binary_search(ts).is_ok(), "{ts} from {from}");
                            }
                        }
                        drop(db);
                        std::fs::remove_dir_all(&copy).unwrap();
                    }
                }
            }));
            stop.store(true, AtomicOrdering::Relaxed);
            if let Err(panic) = result {
                std::panic::resume_unwind(panic);
            }
        });
        let head = fx.db.latest_commit_ts();
        for (name, query) in QUERIES {
            if let Some(view) = fx.db.get_view(name) {
                if view.refresh_mode() == ViewRefreshMode::Async {
                    fx.db.wait_for_view_commit_ts(name, head, None).unwrap();
                }
                assert_eq!(
                    fx.rows(&format!("SELECT * FROM {name}")).len(),
                    fx.rows(query).len(),
                    "{name}"
                );
                if name != "top" {
                    let found = fx.rows(&format!("SELECT * FROM {name}"));
                    assert_eq!(found, fx.rows(query), "{name}");
                }
                fx.db.drop_view(name).unwrap();
            }
        }
        let _ = fx.db.drop_view("stored");
        if let Ok(slot) = fx.db.cdc.get_slot("s") {
            let mut commits = commits.into_inner().unwrap();
            commits.sort_unstable();
            commits.retain(|ts| *ts > slot.acked_commit_ts);
            let mut reader = fx.db.open_cdc_slot("s").unwrap();
            let found = commits_of(&mut reader);
            assert_eq!(found, commits);
            drop(reader);
            fx.db.drop_cdc_slot("s", slot.generation).unwrap();
        }
        fx.db.checkpoint().unwrap();
        assert!(fx.db.cdc_recording_scope().is_empty());
        assert_eq!(fx.db.cdc.test_in_memory_floor(table), 0);
        fx.close();
    }
}
