//! In-memory views with refused memory, failed commits and races forced by hooks.

use super::*;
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
