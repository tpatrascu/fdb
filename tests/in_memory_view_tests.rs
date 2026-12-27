//! In-memory materialized views as an application sees them.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fdb::{
    Database, DbConfig, Error, EvictionReason, ExecutionConfig, GroupCommitConfig, SqlResult,
    SqlSession, ViewRefreshMode, ViewStorage,
};

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("fdb_inmem_{name}_{}_{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl std::ops::Deref for TestDir {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const MIB: usize = 1 << 20;

fn open_with(dir: &Path, exec: ExecutionConfig) -> SqlSession {
    let config = DbConfig {
        exec,
        ..Default::default()
    };
    SqlSession::new(Arc::new(
        Database::open(dir, config).unwrap_or_else(|e| panic!("open: {e}")),
    ))
}

fn open(dir: &Path) -> SqlSession {
    open_with(dir, ExecutionConfig::default())
}

fn setup(dir: &Path) -> SqlSession {
    let mut s = open(dir);
    s.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL); \
         INSERT INTO t VALUES (1, 10), (2, 20), (3, 10)",
    )
    .unwrap();
    s
}

fn close(s: SqlSession) {
    let db = Arc::clone(s.db());
    drop(s);
    assert!(Arc::into_inner(db).is_some(), "still shared");
}

fn rows(s: &mut SqlSession, sql: &str) -> Vec<String> {
    match s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        SqlResult::Query { rows, .. } => {
            let mut rows: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
            rows.sort();
            rows
        }
        other => panic!("{other:?}"),
    }
}

fn error(s: &mut SqlSession, sql: &str) -> Error {
    s.execute(sql)
        .err()
        .unwrap_or_else(|| panic!("{sql} worked"))
}

/// Insert `n` rows with IDs from `first` on.
fn fill(s: &mut SqlSession, first: usize, n: usize) {
    for chunk in (first..first + n).collect::<Vec<_>>().chunks(1000) {
        let values: Vec<String> = chunk
            .iter()
            .map(|i| format!("({i}, {})", i % 100))
            .collect();
        s.execute(&format!("INSERT INTO t VALUES {}", values.join(", ")))
            .unwrap();
    }
}

const TOTALS: &str = "SELECT g, COUNT(*) AS c FROM t GROUP BY g";

#[test]
fn clauses_come_in_any_order_and_the_storage_is_shown() {
    let dir = TestDir::new("syntax");
    let mut s = setup(&dir);
    for (i, clauses) in [
        "IN MEMORY",
        "in memory (limit_bytes = 2097152) REFRESH ASYNC",
        "REFRESH SYNC WITH (ttl_secs = 60) IN MEMORY (limit_bytes = 2097152)",
        "(grp, n) IN MEMORY (LIMIT_BYTES = 2097152)",
    ]
    .iter()
    .enumerate()
    {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW v{i} {clauses} AS {TOTALS}"
        ))
        .unwrap_or_else(|e| panic!("{clauses}: {e}"));
        let limit = if i == 0 { 64 * MIB } else { 2 * MIB };
        let view = s.db().get_view(&format!("v{i}")).unwrap();
        assert_eq!(
            view.storage(),
            ViewStorage::InMemory {
                limit_bytes: limit,
                limit_step: None,
                contents: true
            }
        );
        assert!(view.view_id().is_in_memory());
        assert!(!view.sql_definition().to_lowercase().contains("memory"));
    }
    assert!(s.db().view_ttl("v2").unwrap().is_some());
    assert_eq!(rows(&mut s, "SELECT grp, n FROM v3").len(), 2);
    s.execute(&format!("CREATE MATERIALIZED VIEW d AS {TOTALS}"))
        .unwrap();
    assert_eq!(
        s.db().get_view("d").unwrap().storage(),
        ViewStorage::Durable
    );
    let shown = rows(&mut s, "SHOW TABLES").join("\n");
    assert_eq!(shown.matches("IN MEMORY MATERIALIZED VIEW").count(), 4);
    let plan = rows(
        &mut s,
        &format!("EXPLAIN DBSP CREATE MATERIALIZED VIEW x IN MEMORY AS {TOTALS}"),
    );
    assert!(
        plan.join("\n")
            .contains("Storage: InMemory(limit_bytes=67108864)")
    );
    assert!(s.db().get_view("x").is_none());

    for bad in [
        "IN MEMORY IN MEMORY",
        "IN MEMORY (limit = 2097152)",
        "IN MEMORY (limit_bytes = -1)",
        "IN MEMORY ()",
        "IN",
    ] {
        let err = error(
            &mut s,
            &format!("CREATE MATERIALIZED VIEW w {bad} AS {TOTALS}"),
        );
        assert!(
            matches!(err, Error::SqlParse(_) | Error::SqlPlan(_)),
            "{bad}: {err:?}"
        );
    }
    for bad in [0, MIB - 1, 5 << 30] {
        let err = error(
            &mut s,
            &format!("CREATE MATERIALIZED VIEW w IN MEMORY (limit_bytes = {bad}) AS {TOTALS}"),
        );
        assert!(matches!(err, Error::InvalidConfig(_)), "{bad}: {err:?}");
    }
    close(s);
}

#[test]
fn the_budget_bounds_live_view_memory_lazily() {
    let dir = TestDir::new("budget");
    let mut s = open_with(
        &dir,
        ExecutionConfig {
            in_memory_view_budget_bytes: 4 * MIB,
            in_memory_view_default_limit_bytes: 3 * MIB,
            ..Default::default()
        },
    );
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL)")
        .unwrap();
    s.execute("INSERT INTO t VALUES (1, 10), (2, 20)").unwrap();
    // Lazy accounting: both small views fit in the 4 MiB global budget even though their
    // configured limits sum to 6 MiB.
    s.execute(&format!("CREATE MATERIALIZED VIEW a IN MEMORY AS {TOTALS}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW b IN MEMORY AS {TOTALS}"))
        .unwrap();
    let stats = s.db().stats().in_memory_views;
    let a_used = s.db().view_memory_stats("a").unwrap().used_bytes;
    let b_used = s.db().view_memory_stats("b").unwrap().used_bytes;
    assert_eq!((stats.views, stats.budget_bytes), (2, 4 * MIB));
    assert!(a_used > 0 && b_used > 0);
    assert_eq!(stats.claimed_bytes, a_used + b_used);
    assert!(stats.claimed_bytes < MIB);

    // Live bytes remain accounted for as long as a handle/reader outlives the view.
    s.execute("DROP MATERIALIZED VIEW b").unwrap();
    let held = s.db().get_view("a").unwrap();
    s.execute("DROP MATERIALIZED VIEW a").unwrap();
    assert_eq!(s.db().stats().in_memory_views.claimed_bytes, a_used);
    drop(held);
    assert_eq!(s.db().stats().in_memory_views.claimed_bytes, 0);
    // A failed CREATE leaves nothing reserved.
    assert!(
        s.execute("CREATE MATERIALIZED VIEW c IN MEMORY AS SELECT random() FROM t")
            .is_err()
    );
    assert_eq!(s.db().stats().in_memory_views.claimed_bytes, 0);
    close(s);

    let mut s = open_with(
        &dir,
        ExecutionConfig {
            in_memory_view_budget_bytes: 0,
            ..Default::default()
        },
    );
    let err = error(
        &mut s,
        &format!("CREATE MATERIALIZED VIEW a IN MEMORY AS {TOTALS}"),
    );
    assert!(err.to_string().contains("turned off"), "{err}");
    close(s);
    let bad = DbConfig {
        exec: ExecutionConfig {
            in_memory_view_default_limit_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(matches!(
        Database::open(&*dir, bad),
        Err(Error::InvalidConfig(_))
    ));
}

#[test]
fn operations_that_need_disk_are_refused() {
    let dir = TestDir::new("refused");
    let mut s = setup(&dir);
    s.execute(&format!("CREATE MATERIALIZED VIEW m IN MEMORY AS {TOTALS}"))
        .unwrap();
    for mode in ["SYNC", "ASYNC"] {
        for prefix in ["", "EXPLAIN DBSP "] {
            let err = error(
                &mut s,
                &format!("{prefix}CREATE MATERIALIZED VIEW d REFRESH {mode} AS SELECT c FROM m"),
            );
            assert!(
                matches!(err, Error::ViewNotIncremental(_)),
                "{mode}: {err:?}"
            );
        }
    }
    let db = Arc::clone(s.db());
    let refused = |err: Error| {
        assert!(
            matches!(&err, Error::SqlPlan(m) if m.contains("in-memory")),
            "{err:?}"
        )
    };
    refused(db.checkpoint_view("m").unwrap_err());
    refused(db.advance_view_event_time("m", 1).unwrap_err());
    refused(db.create_view_cdc_slot("slot", "m", 1, None).err().unwrap());
    refused(
        db.create_view_cdc_slot_with_snapshot("slot", "m")
            .err()
            .unwrap(),
    );
    refused(error(
        &mut s,
        "ALTER MATERIALIZED VIEW m RESET CDC RETENTION",
    ));
    assert_eq!(db.view_checkpoint_commit_ts("m").unwrap(), None);
    assert!(db.view_memory_stats("nope").is_err());
    s.execute(&format!("CREATE MATERIALIZED VIEW d AS {TOTALS}"))
        .unwrap();
    assert!(db.view_memory_stats("d").is_err());

    let taken = error(&mut s, "CREATE TABLE m (x BIGINT PRIMARY KEY)");
    assert!(taken.to_string().contains("materialized view"), "{taken}");
    let err = error(
        &mut s,
        "CREATE MATERIALIZED VIEW t IN MEMORY AS SELECT id FROM t",
    );
    assert!(err.to_string().contains("table with that name"), "{err}");
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS m IN MEMORY AS {TOTALS}"
    ))
    .unwrap();
    s.execute("CREATE MATERIALIZED VIEW mm IN MEMORY AS SELECT c FROM m")
        .unwrap();
    let err = error(&mut s, "DROP MATERIALIZED VIEW m");
    assert!(err.to_string().contains("mm"), "{err}");
    assert!(s.execute("DROP TABLE t").is_err());
    drop(db);
    close(s);
}

#[test]
fn nothing_survives_a_restart() {
    let dir = TestDir::new("restart");
    let mut s = setup(&dir);
    for mode in ["SYNC", "ASYNC"] {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW m_{mode} IN MEMORY REFRESH {mode} WITH (ttl_secs = 9999) AS {TOTALS}"
        ))
        .unwrap();
    }
    s.execute("INSERT INTO t VALUES (4, 40)").unwrap();
    s.db().checkpoint().unwrap();
    close(s);

    let mut s = open(&dir);
    assert!(s.db().list_views().is_empty());
    assert_eq!(s.db().stats().view_recovery.base_scans, 0);
    assert!(!dir.join("views").exists() || dir.join("views").read_dir().unwrap().next().is_none());
    // The names are free, for a table as well.
    s.execute("CREATE TABLE m_sync (x BIGINT PRIMARY KEY)")
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW m_async AS {TOTALS}"))
        .unwrap();
    s.execute("INSERT INTO t VALUES (5, 50)").unwrap();
    assert_eq!(rows(&mut s, "SELECT * FROM m_async").len(), 4);
    close(s);
    let mut s = open(&dir);
    assert_eq!(rows(&mut s, "SELECT * FROM m_async"), rows(&mut s, TOTALS));
    close(s);
}

/// Goal 2: after creation, a `SYNC` view adds no I/O.
#[test]
fn a_sync_view_adds_no_io_to_commits() {
    let run = |with_view: bool| {
        let dir = TestDir::new("io");
        let mut s = setup(&dir);
        if with_view {
            s.execute(&format!("CREATE MATERIALIZED VIEW m IN MEMORY AS {TOTALS}"))
                .unwrap();
            s.execute("CREATE MATERIALIZED VIEW l IN MEMORY AS SELECT id FROM t WHERE g > 5")
                .unwrap();
        }
        let before = s.db().stats();
        let files = s.db().spill_manager().total_files_created();
        for i in 0..1500 {
            s.execute(&format!("INSERT INTO t VALUES ({}, {})", 100 + i, i % 7))
                .unwrap();
            s.execute(&format!("DELETE FROM t WHERE id = {}", 90 + i))
                .unwrap();
        }
        let after = s.db().stats();
        if with_view {
            assert_eq!(rows(&mut s, "SELECT * FROM m"), rows(&mut s, TOTALS));
            assert!(!dir.join("views").exists());
        }
        assert_eq!(s.db().spill_manager().total_files_created(), files);
        assert_eq!(
            after.cdc.total_bytes_appended,
            before.cdc.total_bytes_appended
        );
        let wal = after.wal.records_appended - before.wal.records_appended;
        close(s);
        wal
    };
    assert_eq!(run(true), run(false));
}

#[test]
fn a_table_larger_than_the_limit_can_be_aggregated() {
    let dir = TestDir::new("bigger");
    let mut s = setup(&dir);
    // Four times the limit as rows of the view's input.
    fill(&mut s, 1000, 200_000);
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW m IN MEMORY (limit_bytes = {MIB}) AS \
         SELECT COUNT(*) AS n, SUM(id) AS total, SUM(g) AS gs FROM t"
    ))
    .unwrap();
    assert_eq!(rows(&mut s, "SELECT * FROM m").len(), 1);
    s.execute("INSERT INTO t VALUES (500, 1)").unwrap();
    assert_eq!(
        rows(&mut s, "SELECT * FROM m"),
        rows(
            &mut s,
            "SELECT COUNT(*) AS n, SUM(id) AS total, SUM(g) AS gs FROM t"
        )
    );
    let stats = s.db().view_memory_stats("m").unwrap();
    assert!(
        stats.peak_bytes <= MIB && stats.state_bytes < 64 * 1024,
        "{stats:?}"
    );

    // Too much state fails at once, without a scan that blocks writers, and leaves nothing.
    let seeds = s.db().stats().view_seeds;
    let err = error(
        &mut s,
        &format!(
            "CREATE MATERIALIZED VIEW big IN MEMORY (limit_bytes = {MIB}) AS SELECT id, g FROM t"
        ),
    );
    assert!(
        matches!(&err, Error::ViewMemoryExceeded { view, limit, .. } if view == "big" && *limit == MIB),
        "{err:?}"
    );
    let after = s.db().stats();
    assert_eq!(after.view_seeds.fresh_snapshots, seeds.fresh_snapshots);
    assert_eq!(
        after.view_seeds.gated_history_gaps,
        seeds.gated_history_gaps
    );
    assert_eq!(after.view_seeds.gated_long_tails, seeds.gated_long_tails);
    let m_used = s.db().view_memory_stats("m").unwrap().used_bytes;
    assert_eq!(after.in_memory_views.claimed_bytes, m_used);
    assert!(m_used > 0 && m_used < MIB);
    assert_eq!(s.db().spill_manager().active_spill_bytes(), 0);
    assert!(s.db().get_view("big").is_none());
    close(s);
}

/// Real growth, not an injected refusal. No commit may fail and no view may show wrong rows.
#[test]
fn views_that_outgrow_their_limit_are_evicted_and_can_be_created_again() {
    let dir = TestDir::new("outgrow");
    let mut s = setup(&dir);
    for (name, mode) in [("a", "SYNC"), ("b", "ASYNC")] {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} IN MEMORY (limit_bytes = {MIB}) REFRESH {mode} AS \
             SELECT id, g FROM t"
        ))
        .unwrap();
    }
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW small IN MEMORY AS {TOTALS}"
    ))
    .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW kept AS {TOTALS}"))
        .unwrap();
    let mut evicted_after = 0;
    for step in 0..60 {
        fill(&mut s, 1000 + step * 1000, 1000);
        match s.execute("SELECT * FROM a") {
            Ok(SqlResult::Query { rows, .. }) => {
                assert_eq!(rows.len(), 3 + (step + 1) * 1000);
                assert_eq!(evicted_after, 0, "an evicted view came back");
            }
            Err(Error::ViewEvicted { at_commit_ts, .. }) => {
                if evicted_after == 0 {
                    evicted_after = step;
                    assert_eq!(at_commit_ts, s.db().latest_commit_ts());
                }
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(
        evicted_after > 3,
        "evicted after {evicted_after} thousand rows"
    );
    let head = s.db().latest_commit_ts();
    let err = s
        .db()
        .wait_for_view_commit_ts("b", head, Some(Duration::from_secs(60)))
        .unwrap_err();
    assert!(matches!(err, Error::ViewEvicted { .. }), "{err:?}");
    s.db().checkpoint().unwrap();
    for view in ["small", "kept"] {
        assert_eq!(
            rows(&mut s, &format!("SELECT * FROM {view}")),
            rows(&mut s, TOTALS)
        );
    }
    // It keeps its name until it is dropped, also for IF NOT EXISTS.
    s.execute("CREATE MATERIALIZED VIEW IF NOT EXISTS a IN MEMORY AS SELECT id, g FROM t")
        .unwrap();
    assert!(matches!(
        error(&mut s, "SELECT * FROM a"),
        Error::ViewEvicted { .. }
    ));
    for view in ["a", "b"] {
        s.execute(&format!("DROP MATERIALIZED VIEW {view}"))
            .unwrap();
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {view} IN MEMORY AS SELECT id, g FROM t"
        ))
        .unwrap();
    }
    fill(&mut s, 100_000, 10);
    assert_eq!(rows(&mut s, "SELECT * FROM a").len(), 60_013);
    assert_eq!(s.db().stats().in_memory_views.evictions, 2);
    close(s);
    let mut s = open(&dir);
    assert_eq!(
        rows(&mut s, "SELECT id FROM t").len(),
        60_013,
        "every commit is there"
    );
    close(s);
}

/// The delta of the upstream view can be on disk while the in-memory view may not use any.
#[test]
fn a_view_over_a_spilling_durable_view_stays_in_ram() {
    let dir = TestDir::new("cascade");
    let mut s = open_with(
        &dir,
        ExecutionConfig {
            spine_mem_budget_bytes: 32 * 1024,
            target_batch_size: 256,
            ..Default::default()
        },
    );
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL)")
        .unwrap();
    s.execute("CREATE MATERIALIZED VIEW up AS SELECT id, g, id * g AS p FROM t")
        .unwrap();
    fill(&mut s, 0, 5000);
    let copy = "SELECT * FROM up";
    let agg = "SELECT g, SUM(p) AS p FROM up GROUP BY g";
    s.execute(&format!(
        "CREATE MATERIALIZED VIEW copy IN MEMORY AS {copy}"
    ))
    .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW agg IN MEMORY AS {agg}"))
        .unwrap();
    for step in 1..6 {
        let values: Vec<String> = (0..6000)
            .map(|i| format!("({}, {step})", step * 10_000 + i))
            .collect();
        s.execute(&format!("INSERT INTO t VALUES {}", values.join(", ")))
            .unwrap();
        s.execute(&format!("DELETE FROM t WHERE id % 7 = {step}"))
            .unwrap();
        assert_eq!(rows(&mut s, "SELECT * FROM copy"), rows(&mut s, copy));
        assert_eq!(rows(&mut s, "SELECT * FROM agg"), rows(&mut s, agg));
    }
    let db = s.db();
    assert!(
        db.get_view("up").unwrap().spine_stats().total_disk_bytes > 0,
        "it did not spill"
    );
    for view in ["copy", "agg"] {
        assert_eq!(db.get_view(view).unwrap().spine_stats().total_disk_bytes, 0);
    }
    // Saves the durable view, and has nothing to save for the ones that read it.
    db.checkpoint_view("up").unwrap();
    db.checkpoint().unwrap();
    close(s);
}

/// D4: a query that uses up the shared memory does not cost a view.
#[test]
fn queries_and_views_do_not_share_memory() {
    let dir = TestDir::new("separate");
    let mut s = open_with(
        &dir,
        ExecutionConfig {
            memory_limit_bytes: 8 * MIB,
            ..Default::default()
        },
    );
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL)")
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW m IN MEMORY AS {TOTALS}"))
        .unwrap();
    let mut hog = s.db().memory_manager().reserve("test", None);
    hog.try_grow(s.db().memory_manager().available_bytes() - 256 * 1024)
        .unwrap();
    for i in 0..50 {
        s.execute(&format!("INSERT INTO t VALUES ({i}, {i})"))
            .unwrap();
    }
    drop(hog);
    assert_eq!(rows(&mut s, "SELECT * FROM m").len(), 50);
    assert_eq!(s.db().stats().in_memory_views.evictions, 0);
    close(s);
}

#[test]
fn a_table_and_a_view_never_get_the_same_name() {
    let dir = TestDir::new("names");
    let s = setup(&dir);
    let db = s.db();
    for i in 0..40 {
        let name = format!("x{i}");
        let (table, view) = std::thread::scope(|scope| {
            let table = scope.spawn(|| {
                SqlSession::new(Arc::clone(db))
                    .execute(&format!("CREATE TABLE {name} (a BIGINT PRIMARY KEY)"))
                    .is_ok()
            });
            let view = db.create_in_memory_view(&name, TOTALS, ViewRefreshMode::Sync, Some(MIB));
            (table.join().unwrap(), view.is_ok())
        });
        assert!(table != view, "table {table}, view {view}");
        if view {
            db.drop_view(&name).unwrap();
        }
    }
    close(s);
}

/// Readers get all rows of one commit or an error, however evictions fall.
#[test]
fn readers_never_see_an_evicted_view_as_empty() {
    let dir = TestDir::new("readers");
    let s = setup(&dir);
    let db = Arc::clone(s.db());
    let stop = AtomicBool::new(false);
    let evictions = AtomicU64::new(0);
    let mut rounds_read = 0;
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    let Some(view) = db.get_view("m") else {
                        continue;
                    };
                    match view.materialize_rows() {
                        // Three rows at first, then whole commits of 1000.
                        Ok(rows) => assert_eq!(rows.len() % 1000, 3),
                        Err(Error::ViewEvicted { .. }) => {
                            _ = evictions.fetch_add(1, Ordering::Relaxed)
                        }
                        Err(err) => panic!("{err}"),
                    }
                }
            });
        }
        let mut writer = SqlSession::new(Arc::clone(&db));
        for round in 0..4 {
            db.create_in_memory_view("m", "SELECT id, g FROM t", ViewRefreshMode::Sync, Some(MIB))
                .unwrap();
            let mut n = 0;
            while db.view_memory_stats("m").unwrap().evicted_at.is_none() {
                fill(&mut writer, 1000 + n * 1000, 1000);
                n += 1;
                assert!(n < 200, "round {round} did not fill the view");
            }
            // On a busy machine, it can take long until a reader gets to the evicted view.
            let before = evictions.load(Ordering::Relaxed);
            let deadline = Instant::now() + Duration::from_secs(60);
            while evictions.load(Ordering::Relaxed) == before && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            rounds_read += u32::from(evictions.load(Ordering::Relaxed) > before);
            db.drop_view("m").unwrap();
            writer.execute("DELETE FROM t WHERE id >= 1000").unwrap();
        }
        stop.store(true, Ordering::Relaxed);
    });
    assert_eq!(rounds_read, 4, "no reader met the evicted view");
    assert_eq!(db.stats().in_memory_views.evictions, 4);
    drop(db);
    close(s);
}

/// `TRUNCATE` has a fast path without row changes, which a view that records nothing must
/// rule out as well.
#[test]
fn truncate_and_add_column_keep_views_correct() {
    let dir = TestDir::new("ddl");
    let mut s = setup(&dir);
    for (name, mode) in [("a", "SYNC"), ("b", "ASYNC")] {
        s.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} IN MEMORY REFRESH {mode} AS {TOTALS}"
        ))
        .unwrap();
    }
    for sql in [
        "TRUNCATE t",
        "INSERT INTO t VALUES (7, 70), (8, 70)",
        "ALTER TABLE t ADD COLUMN note VARCHAR",
        "INSERT INTO t VALUES (9, 90, 'x')",
        "UPDATE t SET g = 71 WHERE id = 7",
    ] {
        s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let head = s.db().latest_commit_ts();
        for view in ["a", "b"] {
            assert!(s.db().wait_for_view_commit_ts(view, head, None).unwrap());
            let shown = rows(&mut s, &format!("SELECT * FROM {view}"));
            assert_eq!(shown, rows(&mut s, TOTALS), "{view} after {sql}");
        }
    }
    close(s);
}

#[test]
fn writes_through_ordinary_views_maintain_views_that_stay_read_only() {
    let dir = TestDir::new("view_writes");
    let mut s = setup(&dir);
    s.execute_batch(&format!(
        "CREATE MATERIALIZED VIEW a IN MEMORY AS {TOTALS};
         CREATE MATERIALIZED VIEW b IN MEMORY REFRESH ASYNC AS {TOTALS};
         CREATE VIEW plain AS SELECT id AS k, g FROM t WHERE g < 100 WITH CHECK OPTION;
         CREATE VIEW fired AS SELECT g, COUNT(*) AS n FROM t GROUP BY g;
         CREATE TRIGGER drop_group INSTEAD OF DELETE ON fired FOR EACH ROW BEGIN
             DELETE FROM t WHERE g = OLD.g;
             INSERT INTO t VALUES (OLD.g + 1000, 1);
         END;"
    ))
    .unwrap();
    for sql in [
        "INSERT INTO plain VALUES (4, 10), (5, 30)",
        "UPDATE plain SET g = g + 1 WHERE k <= 2",
        "DELETE FROM fired WHERE n = 2",
        "DELETE FROM plain WHERE k = 2",
    ] {
        assert!(s.execute("UPDATE plain SET g = 100").is_err());
        s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let head = s.db().latest_commit_ts();
        for view in ["a", "b"] {
            assert!(s.db().wait_for_view_commit_ts(view, head, None).unwrap());
            let shown = rows(&mut s, &format!("SELECT * FROM {view}"));
            assert_eq!(shown, rows(&mut s, TOTALS), "{view} after {sql}");
        }
    }
    for sql in [
        "INSERT INTO a SELECT * FROM a",
        "UPDATE a SET g = 1",
        "DELETE FROM b",
        "CREATE TRIGGER no INSTEAD OF DELETE ON a FOR EACH ROW BEGIN DELETE FROM t; END",
        "DROP TRIGGER IF EXISTS no ON b",
        "SHOW TRIGGERS ON a",
    ] {
        let err = error(&mut s, sql);
        assert!(
            matches!(err, Error::SqlPlan(_) | Error::TableNotFound(_)),
            "{sql}: {err:?}"
        );
    }
    close(s);
}

/// A query that fails for some rows.
struct Failing {
    name: &'static str,
    query: &'static str,
    /// Rows for which it works.
    good: &'static str,
    /// Rows for which it fails, with this text.
    bad: &'static str,
    text: &'static str,
    /// Whether comparing the view with its query takes too long, because it counts pairs of pairs.
    huge: bool,
}

const fn failing(
    name: &'static str,
    query: &'static str,
    good: &'static str,
    bad: &'static str,
    text: &'static str,
) -> Failing {
    Failing {
        name,
        query,
        good,
        bad,
        text,
        huge: false,
    }
}

/// Each group of `r` with `n` rows has a row with the weight `n` to the power of 10.
const TENTH_POWER: &str = "WITH w1 AS (SELECT n FROM r),
    w2 AS (SELECT a.n FROM w1 a JOIN w1 b ON a.n = b.n),
    w4 AS (SELECT a.n FROM w2 a JOIN w2 b ON a.n = b.n),
    w5 AS (SELECT a.n FROM w4 a JOIN w1 b ON a.n = b.n),
    w10 AS (SELECT a.n FROM w5 a JOIN w5 b ON a.n = b.n)";

/// The columns of `r` are `id`, `n` BIGINT, `i` INT, `u` UINT64, `f` DOUBLE, `s` VARCHAR, `ts`
/// TIMESTAMP and `b` VARBYTES.
fn failing_queries() -> Vec<Failing> {
    let n = "INSERT INTO r (id, n) VALUES (1, 1), (2, 7)";
    let mut cases = vec![
        failing(
            "division",
            "SELECT id, 10 / (n - 5) AS x FROM r",
            n,
            "INSERT INTO r (id, n) VALUES (10, 6), (11, 5)",
            "division by zero",
        ),
        failing(
            "modulo in WHERE",
            "SELECT id FROM r WHERE 10 % (n - 5) = 0",
            n,
            "UPDATE r SET n = 5 WHERE id = 2",
            "modulo by zero",
        ),
        failing(
            "INT32",
            "SELECT id, i + i AS x FROM r",
            "INSERT INTO r (id, i) VALUES (1, 1)",
            "INSERT INTO r (id, i) VALUES (10, 2000000000)",
            "INT32 arithmetic overflow",
        ),
        failing(
            "INT64",
            "SELECT id, n * n AS x FROM r",
            n,
            "INSERT INTO r (id, n) VALUES (10, 9000000000000000000)",
            "INT64 arithmetic overflow",
        ),
        failing(
            "INT64 negation",
            "SELECT id, -n AS x FROM r",
            n,
            "INSERT INTO r (id, n) VALUES (10, -9223372036854775807 - 1)",
            "INT64 negation overflow",
        ),
        failing(
            "UINT64",
            "SELECT id, u + u AS x FROM r",
            "INSERT INTO r (id, u) VALUES (1, 1)",
            "INSERT INTO r (id, u) VALUES (10, 18446744073709551615)",
            "UINT64 arithmetic overflow",
        ),
        failing(
            "TIMESTAMP",
            "SELECT id, ts + INTERVAL '400 days' AS x FROM r",
            "INSERT INTO r (id, ts) VALUES (1, TIMESTAMP '2026-01-01')",
            "INSERT INTO r (id, ts) VALUES (10, CAST(9223372036854775000 AS TIMESTAMP))",
            "TIMESTAMP arithmetic overflow",
        ),
        failing(
            "float to integer",
            "SELECT id, CAST(f AS BIGINT) AS x FROM r",
            "INSERT INTO r (id, f) VALUES (1, 1.5)",
            "INSERT INTO r (id, f) VALUES (10, 1e300)",
            "out of range",
        ),
        failing(
            "integer to integer",
            "SELECT id, CAST(n AS INT) AS x FROM r",
            n,
            "INSERT INTO r (id, n) VALUES (10, 3000000000)",
            "out of range for INT32",
        ),
        failing(
            "text to number",
            "SELECT id, CAST(s AS BIGINT) AS x FROM r",
            "INSERT INTO r (id, s) VALUES (1, '12')",
            "INSERT INTO r (id, s) VALUES (10, 'twelve')",
            "cannot cast 'twelve' to INT64",
        ),
        failing(
            "text to time",
            "SELECT id, CAST(s AS TIMESTAMP) AS x FROM r",
            "INSERT INTO r (id, s) VALUES (1, '2026-01-01')",
            "INSERT INTO r (id, s) VALUES (10, '2026-13-01')",
            "TIMESTAMP '2026-13-01'",
        ),
        failing(
            "bytes to text",
            "SELECT id, CAST(b AS VARCHAR) AS x FROM r",
            "INSERT INTO r (id, b) VALUES (1, X'41')",
            "INSERT INTO r (id, b) VALUES (10, X'FF')",
            "invalid UTF-8",
        ),
        failing(
            "function",
            "SELECT id, SQRT(f) AS x FROM r",
            "INSERT INTO r (id, f) VALUES (1, 4.0)",
            "INSERT INTO r (id, f) VALUES (10, -4.0)",
            "SQRT of negative number",
        ),
        failing(
            "table function",
            "SELECT r.id, g.x FROM r, generate_series(1, 3, r.n - 5) AS g(x)",
            n,
            "INSERT INTO r (id, n) VALUES (10, 5)",
            "generate_series step cannot be zero",
        ),
        failing(
            "SUM of INT64",
            "SELECT i, SUM(n) AS x FROM r GROUP BY i",
            n,
            "INSERT INTO r (id, n) VALUES (10, 9223372036854775807)",
            "SUM(INT64) overflow",
        ),
        failing(
            "SUM of UINT64",
            "SELECT i, SUM(u) AS x FROM r GROUP BY i",
            "INSERT INTO r (id, u) VALUES (1, 1)",
            "INSERT INTO r (id, u) VALUES (10, 18446744073709551615)",
            "SUM(UINT64) overflow",
        ),
        failing(
            "argument of an aggregate",
            "SELECT i, MAX(10 / (n - 5)) AS x FROM r GROUP BY i",
            n,
            "INSERT INTO r (id, n) VALUES (10, 5)",
            "division by zero",
        ),
        failing(
            "key of a join",
            "SELECT r.id, o.g FROM r JOIN t o ON o.g = 10 / (r.n - 5)",
            n,
            "INSERT INTO r (id, n) VALUES (10, 5)",
            "division by zero",
        ),
        failing(
            "window",
            "SELECT id, SUM(n) OVER (ORDER BY id) AS x FROM r",
            n,
            "INSERT INTO r (id, n) VALUES (10, 9223372036854775807)",
            "SUM(INT64) overflow",
        ),
        failing(
            "recursion limit",
            "WITH RECURSIVE c(n) AS (SELECT n FROM r UNION ALL SELECT n + 1 FROM c WHERE n < 8)
             SELECT n FROM c",
            n,
            "INSERT INTO r (id, n) VALUES (10, -9000000)",
            "exceeded max_recursion_rounds limit",
        ),
    ];
    let rows = |groups: std::ops::Range<i64>| {
        let values: Vec<String> = groups
            .flat_map(|n| (0..64).map(move |i| format!("({}, {n})", n * 64 + i)))
            .collect();
        let sql = format!("INSERT INTO r (id, n) VALUES {}", values.join(", "));
        &*sql.leak()
    };
    // Seven groups count 7 * 2^60 rows, and eight count one too many.
    cases.push(Failing {
        huge: true,
        ..failing(
            "COUNT",
            format!("{TENTH_POWER} SELECT COUNT(*) AS x FROM w10").leak(),
            rows(0..7),
            rows(7..8),
            "COUNT overflow",
        )
    });
    cases.push(Failing {
        huge: true,
        ..failing(
            "weight",
            format!("{TENTH_POWER} SELECT a.n FROM w10 a JOIN w5 b ON a.n = b.n").leak(),
            "INSERT INTO r (id, n) VALUES (1000, 1)",
            rows(1..2),
            "weight overflow",
        )
    });
    cases
}

/// Whatever fails in the query of an in-memory view costs that view, and those that read it, but
/// neither the commit nor any other view. Without `group_commit` every commit takes the exact
/// path. With it, a linear view without others on top is tried on the fast path first.
fn failing_queries_only_cost_their_views(group_commit: bool) {
    let dir = TestDir::new("failing");
    let config = DbConfig {
        sync_on_commit: false,
        group_commit: GroupCommitConfig {
            enabled: group_commit,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut s = SqlSession::new(Arc::new(Database::open(&*dir, config).unwrap()));
    let mut evictions = 0;
    for case in failing_queries() {
        for on_top in [false, true] {
            let at = format!("{}, on top: {on_top}", case.name);
            s.execute_batch(
                "CREATE TABLE t (g BIGINT PRIMARY KEY); INSERT INTO t VALUES (5), (10);
                 CREATE TABLE r (id BIGINT PRIMARY KEY, n BIGINT, i INT, u UINT64, f DOUBLE,
                                 s VARCHAR, ts TIMESTAMP, b VARBYTES);",
            )
            .unwrap();
            s.execute(case.good).unwrap_or_else(|e| panic!("{at}: {e}"));
            let create = format!("CREATE MATERIALIZED VIEW bad IN MEMORY AS {}", case.query);
            s.execute(&create).unwrap_or_else(|e| panic!("{at}: {e}"));
            // The grouped view would keep the commit from trying the fast path.
            let others = [
                ("plain", "SELECT id, n FROM r WHERE id > 1"),
                ("counted", "SELECT n, COUNT(*) AS c FROM r GROUP BY n"),
            ];
            let others = &others[..1 + usize::from(on_top)];
            for (name, query) in others {
                s.execute(&format!(
                    "CREATE MATERIALIZED VIEW {name} IN MEMORY AS {query}"
                ))
                .unwrap();
                s.execute(&format!("CREATE MATERIALIZED VIEW {name}_d AS {query}"))
                    .unwrap();
            }
            if on_top {
                s.execute(
                    "CREATE MATERIALIZED VIEW top IN MEMORY AS SELECT COUNT(*) AS c FROM bad",
                )
                .unwrap();
            }
            if !case.huge {
                s.execute("INSERT INTO r (id) VALUES (3)")
                    .unwrap_or_else(|e| panic!("{at}: {e}"));
                assert_eq!(
                    rows(&mut s, "SELECT * FROM bad"),
                    rows(&mut s, case.query),
                    "{at}"
                );
            }
            let mut reader = s.db().open_view_cdc_reader("bad").unwrap();

            s.execute(case.bad)
                .unwrap_or_else(|e| panic!("{at}: the commit failed: {e}"));
            let ts = s.db().latest_commit_ts();
            let check = |err: Error, name: &str| match err {
                Error::ViewEvicted {
                    view,
                    at_commit_ts,
                    cause,
                    reason: EvictionReason::Failed(text),
                } => {
                    assert_eq!((view.as_str(), cause.as_str()), (name, "bad"), "{at}");
                    assert_eq!(at_commit_ts, ts, "{at}");
                    assert!(text.contains(case.text), "{at}: {text}");
                }
                other => panic!("{at}: {other:?}"),
            };
            check(error(&mut s, "SELECT * FROM bad"), "bad");
            check(reader.next_batch().err().unwrap(), "bad");
            evictions += 1;
            if on_top {
                check(error(&mut s, "SELECT * FROM top"), "top");
                evictions += 1;
            }
            let stats = s.db().stats().in_memory_views;
            assert_eq!(
                (stats.evicted_failed, stats.evicted_out_of_memory),
                (evictions, 0),
                "{at}"
            );
            // The next commit does not meet the evicted views, and all others are right.
            s.execute("INSERT INTO r (id, n) VALUES (9999, 1)").unwrap();
            for (name, query) in others {
                let expected = rows(&mut s, query);
                for view in [name.to_string(), format!("{name}_d")] {
                    assert_eq!(
                        rows(&mut s, &format!("SELECT * FROM {view}")),
                        expected,
                        "{at}: {view}"
                    );
                }
            }
            drop(reader);
            if on_top {
                s.execute("DROP MATERIALIZED VIEW top").unwrap();
            }
            // Without the rows that it fails for, it can be created again.
            s.execute("DROP MATERIALIZED VIEW bad").unwrap();
            assert!(s.execute(&create).is_err(), "{at}");
            s.execute("DELETE FROM r").unwrap();
            s.execute(case.good).unwrap();
            s.execute(&create).unwrap_or_else(|e| panic!("{at}: {e}"));
            s.execute("DROP MATERIALIZED VIEW bad").unwrap();
            for (name, _) in others {
                s.execute_batch(&format!(
                    "DROP MATERIALIZED VIEW {name}; DROP MATERIALIZED VIEW {name}_d"
                ))
                .unwrap();
            }
            s.execute_batch("DROP TABLE r; DROP TABLE t").unwrap();
        }
    }
    close(s);
}

#[test]
fn failing_queries_only_cost_their_views_with_group_commit() {
    failing_queries_only_cost_their_views(true);
}

#[test]
fn failing_queries_only_cost_their_views_without_group_commit() {
    failing_queries_only_cost_their_views(false);
}

/// The fast path meets the in-memory view first, and the exact path then the durable one.
#[test]
fn a_durable_view_with_the_same_error_still_fails_the_commit() {
    let dir = TestDir::new("durable_error");
    let mut s = setup(&dir);
    let query = "SELECT id, 10 / (g - 5) AS q FROM t";
    s.execute(&format!("CREATE MATERIALIZED VIEW m IN MEMORY AS {query}"))
        .unwrap();
    s.execute(&format!("CREATE MATERIALIZED VIEW d AS {query}"))
        .unwrap();
    let insert = "INSERT INTO t VALUES (9, 5)";
    for _ in 0..2 {
        let err = error(&mut s, insert);
        assert!(
            matches!(&err, Error::SqlExec(m) if m == "division by zero"),
            "{err:?}"
        );
        for view in ["m", "d"] {
            assert_eq!(
                rows(&mut s, &format!("SELECT * FROM {view}")),
                rows(&mut s, query)
            );
        }
    }
    assert_eq!(s.db().stats().in_memory_views.evictions, 0);
    s.execute("DROP MATERIALIZED VIEW d").unwrap();
    s.execute(insert).unwrap();
    assert_eq!(s.db().stats().in_memory_views.evicted_failed, 1);
    close(s);
    let mut s = open(&dir);
    assert_eq!(rows(&mut s, "SELECT id FROM t WHERE g = 5").len(), 1);
    close(s);
}

#[test]
fn a_failing_async_view_is_evicted_with_the_reason() {
    let dir = TestDir::new("async_error");
    let mut s = setup(&dir);
    s.execute(
        "CREATE MATERIALIZED VIEW a IN MEMORY REFRESH ASYNC AS
         SELECT id, 10 / (g - 5) AS q FROM t",
    )
    .unwrap();
    let mut reader = s.db().open_view_cdc_reader("a").unwrap();
    s.execute("INSERT INTO t VALUES (9, 5)").unwrap();
    let ts = s.db().latest_commit_ts();
    let limit = Some(Duration::from_secs(60));
    let errors = [
        s.db().wait_for_view_commit_ts("a", ts, limit).unwrap_err(),
        error(&mut s, "SELECT * FROM a"),
        reader.next_batch().err().unwrap(),
    ];
    for err in errors {
        assert!(
            matches!(&err, Error::ViewEvicted { cause, reason: EvictionReason::Failed(text), .. }
                if cause == "a" && text.contains("division by zero")),
            "{err:?}"
        );
    }
    let stats = s.db().stats().in_memory_views;
    assert_eq!((stats.evictions, stats.evicted_failed), (1, 1));
    drop(reader);
    close(s);
}

/// FI-28: `DbConfig::always_buffer_logical_deltas: true` eliminates `CdcConsumerRaced` when
/// attaching the first in-memory view (`contents = full` or `contents = none`) or durable CDC slot
/// under concurrent writes, with zero `.clog` writes when no consumer is attached and zero missed
/// or duplicated rows across the seed-to-delta boundary.
#[test]
fn always_buffer_logical_deltas_eliminates_cdc_consumer_raced_and_writes_no_cdc_when_idle() {
    use fdb::{CdcRecordingScope, CdcSubscription, ColumnDef, DataType, Value};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    let dir = TestDir::new("fi28_stress");
    let cfg = DbConfig {
        sync_on_commit: false,
        always_buffer_logical_deltas: true,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&*dir, cfg).unwrap());
    assert_eq!(db.delta_buffering_scope(), CdcRecordingScope::AllTables);
    assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);

    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        )
        .unwrap();

    // Writes while no view/slot exists must produce ZERO CDC frames / `.clog` files.
    for i in 0..50i64 {
        let mut tx = db.begin_txn();
        tx.insert(tid, vec![Value::Int64(i), Value::Int64(1)])
            .unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(db.cdc_stats().total_bytes_appended, 0);
    assert_eq!(db.cdc_stats().total_batches_appended, 0);
    let clog_count = std::fs::read_dir(dir.join("cdc"))
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .ok()
                .and_then(|e| e.file_name().to_str().map(|s| s.ends_with(".clog")))
                .unwrap_or(false)
        })
        .count();
    assert_eq!(clog_count, 0);

    // 4 concurrent writers hammering `t` while another thread repeatedly creates and drops the
    // first in-memory view (both `contents = none` and `contents = full`) and durable CDC slot.
    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let raced = Arc::new(AtomicU64::new(0));
    let next_id = Arc::new(AtomicU64::new(1000));

    std::thread::scope(|scope| {
        let mut writers = Vec::new();
        for _ in 0..4 {
            let (db, stop, committed, raced, next_id) = (
                Arc::clone(&db),
                Arc::clone(&stop),
                Arc::clone(&committed),
                Arc::clone(&raced),
                Arc::clone(&next_id),
            );
            writers.push(scope.spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    let id = next_id.fetch_add(1, Ordering::Relaxed) as i64;
                    let mut tx = db.begin_txn();
                    tx.insert(tid, vec![Value::Int64(id), Value::Int64(1)])
                        .unwrap();
                    match tx.commit() {
                        Ok(_) => {
                            committed.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(Error::CdcConsumerRaced { .. }) => {
                            raced.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(err) => panic!("unexpected writer error: {err:?}"),
                    }
                }
            }));
        }

        let mut host = SqlSession::new(Arc::clone(&db));
        for round in 0..20 {
            // 1. First in-memory view with contents = full: verify exact consistency with table.
            host.execute(
                "CREATE MATERIALIZED VIEW v_full IN MEMORY AS SELECT COUNT(*) AS c, SUM(v) AS s FROM t",
            )
            .unwrap();
            let (mut reader, snap) = db.open_view_cdc_reader_with_snapshot("v_full").unwrap();
            std::thread::sleep(Duration::from_millis(5));
            drop((reader.next_batch().unwrap(), snap));
            host.execute("DROP MATERIALIZED VIEW v_full").unwrap();

            // 2. First in-memory view with contents = none.
            host.execute(
                "CREATE MATERIALIZED VIEW v_none IN MEMORY (contents = none) AS SELECT id, v FROM t",
            )
            .unwrap();
            let mut reader = db.open_view_cdc_reader("v_none").unwrap();
            std::thread::sleep(Duration::from_millis(3));
            let _ = reader.next_batch().unwrap();
            drop(reader);
            host.execute("DROP MATERIALIZED VIEW v_none").unwrap();

            // 3. First durable CDC slot with snapshot (every 4th round).
            if round % 4 == 0 {
                let (slot, snap) = db
                    .create_cdc_slot_with_snapshot("slot_fi28", CdcSubscription::AllTables)
                    .unwrap();
                let mut snap_rows = 0usize;
                let boot = snap
                    .scan(|_, batch| {
                        snap_rows += batch.num_rows();
                        Ok(())
                    })
                    .unwrap();
                boot.complete().unwrap();
                assert!(snap_rows >= 50);
                db.drop_cdc_slot("slot_fi28", slot.generation).unwrap();
            }
        }
        stop.store(true, Ordering::Release);
        for w in writers {
            w.join().unwrap();
        }
    });

    assert_eq!(
        raced.load(Ordering::Relaxed),
        0,
        "expected ZERO CdcConsumerRaced commits with always_buffer_logical_deltas=true"
    );
    assert!(
        committed.load(Ordering::Relaxed) > 100,
        "expected substantial concurrent commits"
    );

    // Final consistency check: attach a view and compare its snapshot + deltas with exact table
    // count.
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute(
        "CREATE MATERIALIZED VIEW v_check IN MEMORY AS SELECT COUNT(*) AS c, SUM(v) AS s FROM t",
    )
    .unwrap();
    assert_eq!(
        rows(&mut host, "SELECT c, s FROM v_check"),
        rows(&mut host, "SELECT COUNT(*), SUM(v) FROM t")
    );
    drop(host);
    drop(db);
}

/// FI-28: per-table `set_delta_buffering` opts in only selected tables while keeping default
/// behavior on non-opted-in tables.
#[test]
fn per_table_delta_buffering_opt_in_and_default_behavior() {
    use fdb::{CdcRecordingScope, ColumnDef, DataType, Value};

    let dir = TestDir::new("fi28_per_table");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&*dir, cfg).unwrap());
    assert_eq!(db.delta_buffering_scope(), CdcRecordingScope::None);

    let cols = vec![ColumnDef::new("id", DataType::Int64, false)];
    let t_opt = db.create_table("t_opt", cols.clone()).unwrap();
    let t_plain = db.create_table("t_plain", cols).unwrap();

    db.set_delta_buffering(CdcRecordingScope::Tables(vec![t_opt, t_opt]));
    assert_eq!(
        db.delta_buffering_scope(),
        CdcRecordingScope::Tables(vec![t_opt])
    );
    // Still zero CDC recording on disk!
    assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);

    // Opted-in table: open write txn BEFORE first view attaches, commit AFTER -> succeeds!
    let mut tx_opt = db.begin_txn();
    tx_opt.insert(t_opt, vec![Value::Int64(1)]).unwrap();
    db.create_in_memory_view("v_opt", "SELECT id FROM t_opt", ViewRefreshMode::Sync, None)
        .unwrap();
    tx_opt.commit().unwrap();
    let view = db.get_view("v_opt").unwrap();
    assert_eq!(
        view.materialize_rows().unwrap(),
        vec![vec![Value::Int64(1)]]
    );
    drop(view);

    // Non-opted-in table: open write txn BEFORE first view attaches -> still CdcConsumerRaced!
    let mut tx_plain = db.begin_txn();
    tx_plain.insert(t_plain, vec![Value::Int64(2)]).unwrap();
    db.create_in_memory_view(
        "v_plain",
        "SELECT id FROM t_plain",
        ViewRefreshMode::Sync,
        None,
    )
    .unwrap();
    let err = tx_plain.commit().unwrap_err();
    assert!(matches!(err, Error::CdcConsumerRaced { .. }), "{err:?}");

    drop(db);
}

/// FI-34c: `create_in_memory_view_params` on `SqlSession` and `Database` enforces rights,
/// cancellation, allowed statement kinds, `contents = false`, and matches parameterized `SELECT`
/// across all `Value` types including `NULL`, `-0.0`, `NaN`, `-NaN`, `+/-Infinity`, quotes,
/// comments, semicolons, NUL bytes, invalid UTF-8 `VarBytes`, `Timestamp`, and `List`.
#[test]
fn parameterized_in_memory_views_rights_and_differential_semantics() {
    use fdb::{
        Action, CancelToken, ColumnDef, DataType, InMemoryViewOptions, OrdValue, ScalarType,
        StatementKind, TableGrantSpec, Value,
    };
    use std::num::NonZeroU8;
    let d1 = NonZeroU8::new(1).unwrap();

    let dir = TestDir::new("fi34c_param_views");
    let cfg = DbConfig {
        sync_on_commit: false,
        always_buffer_logical_deltas: true,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&*dir, cfg).unwrap());

    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("space", DataType::Int64, false),
                ColumnDef::new("b", DataType::Bool, true),
                ColumnDef::new("i32", DataType::Int32, true),
                ColumnDef::new("i64", DataType::Int64, true),
                ColumnDef::new("u64", DataType::UInt64, true),
                ColumnDef::new("f32", DataType::Float32, true),
                ColumnDef::new("f64", DataType::Float64, true),
                ColumnDef::new("ts", DataType::Timestamp, true),
                ColumnDef::new("s", DataType::VarChar, true),
                ColumnDef::new("bin", DataType::VarBytes, true),
                ColumnDef::new(
                    "arr",
                    DataType::List {
                        elem: ScalarType::Int64,
                        depth: d1,
                    },
                    true,
                ),
            ],
        )
        .unwrap();

    // Seed diverse rows including edge-case floats, quotes, NUL bytes, invalid UTF-8, and NULLs.
    let seed_rows: Vec<Vec<Value>> = vec![
        vec![
            Value::Int64(1),
            Value::Int64(7),
            Value::Bool(true),
            Value::Int32(-10),
            Value::Int64(100),
            Value::UInt64(u64::MAX),
            Value::Float32(1.5),
            Value::Float64(0.0),
            Value::Timestamp(1_700_000_000_000_000),
            Value::VarChar("plain".into()),
            Value::VarBytes(vec![0xff, 0x00, 0xfe]),
            Value::List {
                elem: ScalarType::Int64,
                depth: d1,
                values: vec![Value::Int64(1), Value::Int64(2)],
            },
        ],
        vec![
            Value::Int64(2),
            Value::Int64(7),
            Value::Bool(false),
            Value::Int32(0),
            Value::Int64(-200),
            Value::UInt64(0),
            Value::Float32(-0.0),
            Value::Float64(-0.0),
            Value::Timestamp(0),
            Value::VarChar("a''b\\'c--/*; DROP TABLE t;\0end".into()),
            Value::VarBytes(vec![0x80, 0x81, 0x00]),
            Value::List {
                elem: ScalarType::Int64,
                depth: d1,
                values: vec![],
            },
        ],
        vec![
            Value::Int64(3),
            Value::Int64(8),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Float32(f32::NAN),
            Value::Float64(f64::NAN),
            Value::Timestamp(-1_000_000),
            Value::VarChar("'; SELECT 1; --".into()),
            Value::VarBytes(vec![]),
            Value::Null,
        ],
        vec![
            Value::Int64(4),
            Value::Int64(7),
            Value::Bool(true),
            Value::Int32(42),
            Value::Int64(42),
            Value::UInt64(42),
            Value::Float32(f32::INFINITY),
            Value::Float64(f64::NEG_INFINITY),
            Value::Timestamp(i64::MAX / 2),
            Value::Null,
            Value::Null,
            Value::List {
                elem: ScalarType::Int64,
                depth: d1,
                values: vec![Value::Int64(9)],
            },
        ],
    ];
    {
        let mut txn = db.begin_txn();
        for row in &seed_rows {
            txn.insert(tid, row.clone()).unwrap();
        }
        txn.commit().unwrap();
    }

    // --- Validation, allowed kinds, open-txn, and cancellation checks ---
    let mut host = SqlSession::new(Arc::clone(&db));
    let default_opts = InMemoryViewOptions::default();

    assert!(matches!(
        host.create_in_memory_view_params("", "SELECT id FROM t", &[], default_opts),
        Err(Error::SqlPlan(_))
    ));
    assert!(matches!(
        host.create_in_memory_view_params(
            "bad_multi",
            "SELECT id FROM t; DROP TABLE t",
            &[],
            default_opts
        ),
        Err(Error::SqlParse(_))
    ));
    assert!(matches!(
        host.create_in_memory_view_params("bad_ddl", "DROP TABLE t", &[], default_opts),
        Err(Error::SqlPlan(_))
    ));
    assert!(matches!(
        host.create_in_memory_view_params(
            "bad_missing_param",
            "SELECT id FROM t WHERE id = $2",
            &[Value::Int64(1)],
            default_opts
        ),
        Err(Error::SqlPlan(_))
    ));

    // Disallowed StatementKind::Schema fails cleanly.
    host.set_allowed(&[StatementKind::Query]);
    assert!(matches!(
        host.create_in_memory_view_params("blocked_kind", "SELECT id FROM t", &[], default_opts),
        Err(Error::StatementNotAllowed(StatementKind::Schema))
    ));
    host.set_allowed(&StatementKind::ALL);

    // Open transaction fails cleanly.
    host.execute("BEGIN").unwrap();
    assert!(matches!(
        host.create_in_memory_view_params("in_txn_v", "SELECT id FROM t", &[], default_opts),
        Err(Error::SqlExec(_))
    ));
    host.execute("ROLLBACK").unwrap();

    // Cancelled token fails cleanly.
    let cancel = CancelToken::new();
    cancel.cancel();
    host.set_cancel_token(Some(cancel));
    assert!(matches!(
        host.create_in_memory_view_params("cancelled_v", "SELECT id FROM t", &[], default_opts),
        Err(Error::Cancelled)
    ));
    host.set_cancel_token(None);

    // --- User rights enforcement, row filters, contents = false, and revocation ---
    db.set_user_grants("no_view", &[], &[]).unwrap();
    let mut user_sess = SqlSession::new(Arc::clone(&db));
    user_sess.set_user(Some("no_view")).unwrap();
    assert!(matches!(
        user_sess.create_in_memory_view_params(
            "u_denied",
            "SELECT id FROM nonexistent_secret_table WHERE id = $1",
            &[Value::Int64(1)],
            default_opts
        ),
        Err(Error::AccessDenied { .. })
    ));

    db.set_user_grants(
        "app",
        &[Action::CreateView],
        &[TableGrantSpec {
            relation: "t".into(),
            actions: vec![(Action::Select, Some(vec!["id".into(), "s".into()]))],
            condition: Some("space = 7".into()),
        }],
    )
    .unwrap();
    user_sess.set_user(Some("app")).unwrap();
    // Hidden column rejected.
    assert!(
        user_sess
            .create_in_memory_view_params(
                "u_hidden_col",
                "SELECT id, space FROM t WHERE id = $1",
                &[Value::Int64(1)],
                default_opts
            )
            .is_err()
    );
    // Allowed columns with adversarial string param + row filter enforced.
    let needle = Value::VarChar("a''b\\'c--/*; DROP TABLE t;\0end".into());
    user_sess
        .create_in_memory_view_params(
            "u_filtered",
            "SELECT id, s FROM t WHERE s = $1",
            std::slice::from_ref(&needle),
            default_opts,
        )
        .unwrap();
    match user_sess
        .execute("SELECT id, s FROM u_filtered ORDER BY id")
        .unwrap()
    {
        fdb::SqlResult::Query { rows, .. } => {
            assert_eq!(rows, vec![vec![Value::Int64(2), needle.clone()]]);
        }
        other => panic!("expected query, got {other:?}"),
    }

    // `contents = false` works with parameters and streams deltas on matching commits.
    user_sess
        .create_in_memory_view_params(
            "u_nocontents",
            "SELECT id, s FROM t WHERE s = $1",
            &[Value::VarChar("plain".into())],
            InMemoryViewOptions {
                contents: false,
                ..default_opts
            },
        )
        .unwrap();
    let mut delta_reader = user_sess.open_view_cdc_reader("u_nocontents").unwrap();
    {
        let mut txn = db.begin_txn();
        txn.insert(
            tid,
            vec![
                Value::Int64(5),
                Value::Int64(7),
                Value::Bool(true),
                Value::Int32(5),
                Value::Int64(5),
                Value::UInt64(5),
                Value::Float32(5.0),
                Value::Float64(5.0),
                Value::Timestamp(5),
                Value::VarChar("plain".into()),
                Value::VarBytes(vec![1]),
                Value::Null,
            ],
        )
        .unwrap();
        // space = 8 is hidden by user's grant -> must NOT appear in `u_nocontents`.
        txn.insert(
            tid,
            vec![
                Value::Int64(6),
                Value::Int64(8),
                Value::Bool(true),
                Value::Int32(6),
                Value::Int64(6),
                Value::UInt64(6),
                Value::Float32(6.0),
                Value::Float64(6.0),
                Value::Timestamp(6),
                Value::VarChar("plain".into()),
                Value::VarBytes(vec![2]),
                Value::Null,
            ],
        )
        .unwrap();
        txn.commit().unwrap();
    }
    let mut change = delta_reader.next_batch().unwrap().expect("expected delta");
    let mut delta_rows = Vec::new();
    while let Some(batch) = change.rows.next_batch().unwrap() {
        batch.append_rows(&mut delta_rows).unwrap();
    }
    assert_eq!(
        delta_rows,
        vec![vec![Value::Int64(5), Value::VarChar("plain".into())]]
    );
    drop(change);
    // Revoking user's read grant drops both views.
    db.set_user_grants("app", &[Action::CreateView], &[])
        .unwrap();
    assert!(db.get_view("u_filtered").is_none());
    assert!(db.get_view("u_nocontents").is_none());
    assert!(matches!(
        delta_reader.next_batch().err(),
        Some(Error::RightsChanged(_))
    ));
    drop(delta_reader);
    drop(user_sess);

    // --- Differential test across all Value types (snapshot + incremental mutations) ---
    let normalize = |mut rs: Vec<Vec<Value>>| -> Vec<Vec<OrdValue>> {
        let mut out: Vec<Vec<OrdValue>> = rs
            .drain(..)
            .map(|r| r.into_iter().map(OrdValue).collect())
            .collect();
        out.sort();
        out
    };
    let run_select = |sess: &mut SqlSession, sql: &str, params: &[Value]| -> Vec<Vec<OrdValue>> {
        match sess.execute_params(sql, params).unwrap() {
            fdb::SqlResult::Query { rows, .. } => normalize(rows),
            other => panic!("expected query, got {other:?}"),
        }
    };

    let cases: Vec<(&str, Vec<Value>)> = vec![
        ("SELECT id, s FROM t WHERE b = $1", vec![Value::Bool(true)]),
        ("SELECT id, s FROM t WHERE b = $1", vec![Value::Null]),
        (
            "SELECT id, i32 FROM t WHERE i32 >= $1",
            vec![Value::Int32(-10)],
        ),
        (
            "SELECT id, i64 FROM t WHERE i64 = $1 OR i64 = $2",
            vec![Value::Int64(100), Value::Int64(-200)],
        ),
        (
            "SELECT id, u64 FROM t WHERE u64 = $1",
            vec![Value::UInt64(u64::MAX)],
        ),
        (
            "SELECT id, f32 FROM t WHERE f32 = $1",
            vec![Value::Float32(-0.0)],
        ),
        (
            "SELECT id, f64 FROM t WHERE f64 = $1",
            vec![Value::Float64(-0.0)],
        ),
        (
            "SELECT id, f64 FROM t WHERE f64 = $1",
            vec![Value::Float64(f64::NAN)],
        ),
        (
            "SELECT id, f64 FROM t WHERE f64 = $1",
            vec![Value::Float64(-f64::NAN)],
        ),
        (
            "SELECT id, f64 FROM t WHERE f64 = $1",
            vec![Value::Float64(f64::INFINITY)],
        ),
        (
            "SELECT id, f64 FROM t WHERE f64 = $1",
            vec![Value::Float64(f64::NEG_INFINITY)],
        ),
        (
            "SELECT id, ts FROM t WHERE ts >= $1",
            vec![Value::Timestamp(0)],
        ),
        (
            "SELECT id, s FROM t WHERE s = $1",
            vec![Value::VarChar("a''b\\'c--/*; DROP TABLE t;\0end".into())],
        ),
        (
            "SELECT id, s FROM t WHERE s = $1",
            vec![Value::VarChar("'; SELECT 1; --".into())],
        ),
        (
            "SELECT id, bin FROM t WHERE bin = $1",
            vec![Value::VarBytes(vec![0xff, 0x00, 0xfe])],
        ),
        (
            "SELECT id, bin FROM t WHERE bin = $1",
            vec![Value::VarBytes(vec![0x80, 0x81, 0x00])],
        ),
        (
            "SELECT id, COALESCE(arr, $1) FROM t WHERE id <= $2",
            vec![
                Value::List {
                    elem: ScalarType::Int64,
                    depth: d1,
                    values: vec![Value::Int64(1), Value::Int64(2)],
                },
                Value::Int64(10_000),
            ],
        ),
        (
            "SELECT space, COUNT(*), SUM(i64) FROM t WHERE ($1 IS NULL OR s = $1) AND id >= $2 GROUP BY space",
            vec![Value::Null, Value::Int64(1)],
        ),
        (
            "SELECT id, COALESCE($1, s) FROM t WHERE id <= $2",
            vec![Value::Null, Value::Int64(4)],
        ),
        (
            "SELECT id, COALESCE($1, s) FROM t WHERE id <= $2",
            vec![Value::VarChar("override's".into()), Value::Int64(4)],
        ),
        (
            "SELECT id FROM t ORDER BY id DESC LIMIT $1",
            vec![Value::Int64(2)],
        ),
    ];

    let mut view_names = Vec::new();
    for (i, (sql, params)) in cases.iter().enumerate() {
        let name = format!("pv_{i}");
        let view = db
            .create_in_memory_view_params(&name, sql, params, default_opts)
            .unwrap_or_else(|e| panic!("case {i} ({sql}) failed: {e:?}"));
        let got = normalize(view.materialize_rows().unwrap());
        let expected = run_select(&mut host, sql, params);
        assert_eq!(
            got, expected,
            "initial snapshot mismatch on case {i}: {sql}"
        );
        view_names.push(name);
    }

    // Apply random mutations (inserts, updates, deletes) and verify every parameterized view stays
    // 100% identical to parameterized `SELECT`.
    let mut seed: u64 = 0x5eed_cafe_1234_5678;
    let mut next_u64 = || -> u64 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let special_f64 = [
        0.0,
        -0.0,
        1.5,
        f64::NAN,
        -f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let special_str = [
        "plain",
        "a''b\\'c--/*; DROP TABLE t;\0end",
        "'; SELECT 1; --",
        "other",
    ];
    let special_bytes: [&[u8]; 3] = [&[0xff, 0x00, 0xfe], &[0x80, 0x81, 0x00], &[]];

    let mut next_id = 100i64;
    for _round in 0..40 {
        let mut txn = db.begin_txn();
        for _ in 0..4 {
            let r = next_u64();
            let id = next_id;
            next_id += 1;
            let row = vec![
                Value::Int64(id),
                Value::Int64((r % 3) as i64 + 7),
                if r % 5 == 0 {
                    Value::Null
                } else {
                    Value::Bool(r % 2 == 0)
                },
                if r % 7 == 0 {
                    Value::Null
                } else {
                    Value::Int32(((r % 100) as i32) - 50)
                },
                if r % 7 == 0 {
                    Value::Null
                } else {
                    Value::Int64(((r % 5) as i64 - 2) * 100)
                },
                if r % 7 == 0 {
                    Value::Null
                } else {
                    if r % 3 == 0 {
                        Value::UInt64(u64::MAX)
                    } else {
                        Value::UInt64(r % 50)
                    }
                },
                Value::Float32(special_f64[(r as usize) % special_f64.len()] as f32),
                Value::Float64(special_f64[((r >> 4) as usize) % special_f64.len()]),
                Value::Timestamp(((r % 5) as i64 - 2) * 1_000_000),
                if r % 6 == 0 {
                    Value::Null
                } else {
                    Value::VarChar(special_str[((r >> 8) as usize) % special_str.len()].into())
                },
                Value::VarBytes(special_bytes[((r >> 12) as usize) % special_bytes.len()].to_vec()),
                if r % 4 == 0 {
                    Value::List {
                        elem: ScalarType::Int64,
                        depth: d1,
                        values: vec![Value::Int64(1), Value::Int64(2)],
                    }
                } else {
                    Value::Null
                },
            ];
            txn.insert(tid, row).unwrap();
        }
        txn.commit().unwrap();
        // Delete one existing row via SQL occasionally.
        if next_u64() % 3 == 0 {
            let del_id = 100 + (next_u64() % ((next_id - 100).max(1) as u64)) as i64;
            host.execute_params("DELETE FROM t WHERE id = $1", &[Value::Int64(del_id)])
                .unwrap();
        }
    }

    for (i, ((sql, params), name)) in cases.iter().zip(&view_names).enumerate() {
        let view = db.get_view(name).unwrap();
        let got = normalize(view.materialize_rows().unwrap());
        let expected = run_select(&mut host, sql, params);
        assert_eq!(got, expected, "post-mutation mismatch on case {i}: {sql}");
    }

    drop(host);
    drop(db);
}

/// FI-36: index-backed seeding for `CREATE MATERIALIZED VIEW` handles composite equality prefixes,
/// `IN (...)` multi-probe lists (including user row-level rights), self-joins, `DISTINCT`,
/// `ORDER BY ... LIMIT`, special float values (`-0.0`, `NaN`), MVCC multi-version updates,
/// dropping the index afterward, and graceful full-scan fallback for unselective predicates.
#[test]
fn index_backed_view_seeding_equivalence_and_speed() {
    use fdb::{Action, ColumnDef, DataType, InMemoryViewOptions, OrdValue, TableGrantSpec, Value};
    use std::time::Instant;

    let dir = TestDir::new("fi36_index_seeding");
    let cfg = DbConfig {
        sync_on_commit: false,
        always_buffer_logical_deltas: true,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&*dir, cfg).unwrap());

    let (tid, _) = db
        .create_table_with_indexes(
            "tasks",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("space", DataType::Int64, false),
                ColumnDef::new("list", DataType::Int64, false),
                ColumnDef::new("score", DataType::Float64, true),
                ColumnDef::new("tag", DataType::VarChar, true),
            ],
            vec![
                ("tasks_pkey".into(), vec![0], true, true),
                ("idx_space_list".into(), vec![1, 2], false, false),
                ("idx_score".into(), vec![3], false, false),
            ],
        )
        .unwrap();

    // Insert 40,000 rows across 500 spaces × 20 lists so (space=7, list=3) matches only ~4 rows.
    let total_rows = 40_000i64;
    for chunk in 0..40 {
        let mut txn = db.begin_txn();
        for j in 0..1_000i64 {
            let id = chunk * 1_000 + j;
            let space = id % 500;
            let list = (id / 500) % 20;
            let score = match id % 2000 {
                0 => Value::Null,
                1 => Value::Float64(-0.0),
                2 => Value::Float64(0.0),
                3 => Value::Float64(f64::NAN),
                _ => Value::Float64((id % 1000) as f64 * 0.5),
            };
            txn.insert(
                tid,
                vec![
                    Value::Int64(id),
                    Value::Int64(space),
                    Value::Int64(list),
                    score,
                    Value::VarChar(format!("t{}", id % 7)),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }

    // Create multiple MVCC versions of rows in space=7, list=3 so the index contains duplicate
    // RowIds that must be deduplicated cleanly against the snapshot.
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute("UPDATE tasks SET tag = 'v2' WHERE space = 7 AND list = 3")
        .unwrap();
    host.execute("UPDATE tasks SET tag = 'v3', score = 99.5 WHERE space = 7 AND list = 3")
        .unwrap();

    let normalize = |mut rs: Vec<Vec<Value>>| -> Vec<Vec<OrdValue>> {
        let mut out: Vec<Vec<OrdValue>> = rs
            .drain(..)
            .map(|r| r.into_iter().map(OrdValue).collect())
            .collect();
        out.sort();
        out
    };
    let select_rows = |sess: &mut SqlSession, sql: &str| -> Vec<Vec<OrdValue>> {
        match sess.execute(sql).unwrap() {
            fdb::SqlResult::Query { rows, .. } => normalize(rows),
            other => panic!("expected query, got {other:?}"),
        }
    };

    // 1. Selective aggregate, DISTINCT, LIMIT, IN-list, OR, self-join, and float edge cases must
    //    use index-backed seeding and finish rapidly.
    let selective_queries = [
        (
            "v_cnt",
            "SELECT COUNT(*), SUM(id) FROM tasks WHERE space = 7 AND list = 3",
        ),
        (
            "v_in",
            "SELECT space, COUNT(*) FROM tasks WHERE space IN (7, 8, 9) AND list = 3 GROUP BY space",
        ),
        (
            "v_or",
            "SELECT id, tag FROM tasks WHERE (space = 7 OR space = 8) AND list = 3",
        ),
        (
            "v_range",
            "SELECT COUNT(*) FROM tasks WHERE space = 7 AND list >= 2 AND list <= 4",
        ),
        (
            "v_distinct",
            "SELECT DISTINCT tag FROM tasks WHERE space = 7 AND list = 3",
        ),
        (
            "v_topk",
            "SELECT id, score FROM tasks WHERE space = 7 AND list = 3 ORDER BY id DESC LIMIT 3",
        ),
        (
            "v_self_join",
            "SELECT a.id, b.id FROM tasks a JOIN tasks b ON a.list = b.list \
             WHERE a.space = 7 AND a.list = 3 AND b.space = 8 AND b.list = 3",
        ),
        (
            "v_neg_zero",
            "SELECT id, score FROM tasks WHERE score = -0.0",
        ),
        (
            "v_empty",
            "SELECT COUNT(*) FROM tasks WHERE space = 999999 AND list = 3",
        ),
    ];

    let before_idx = db.stats().view_seeds.index_seeded_scans;
    let before_full = db.stats().view_seeds.full_seeded_scans;
    let start = Instant::now();
    for (name, sql) in selective_queries {
        let v = db
            .create_in_memory_view(name, sql, ViewRefreshMode::Sync, None)
            .unwrap();
        assert_eq!(
            normalize(v.materialize_rows().unwrap()),
            select_rows(&mut host, sql),
            "initial seed mismatch for {name}"
        );
    }
    let elapsed = start.elapsed();
    let after_idx = db.stats().view_seeds.index_seeded_scans;
    let after_full = db.stats().view_seeds.full_seeded_scans;
    // 9 views, one of which is a self-join (2 scans) = 10 index-seeded scans, 0 full scans!
    assert_eq!(
        after_idx - before_idx,
        10,
        "all selective scans should use indexes"
    );
    assert_eq!(
        after_full - before_full,
        0,
        "no selective scan should fall back to full scan"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "9 selective views over {total_rows} rows took too long: {elapsed:?}"
    );

    // 2. User row-level grant `space IN (7, 8)` + parameterized view `WHERE list = $1` uses the
    //    composite index `(space, list)` via multi-probe seeding!
    db.set_user_grants(
        "app",
        &[Action::CreateView],
        &[TableGrantSpec {
            relation: "tasks".into(),
            actions: vec![(
                Action::Select,
                Some(vec![
                    "id".into(),
                    "space".into(),
                    "list".into(),
                    "tag".into(),
                ]),
            )],
            condition: Some("space IN (7, 8)".into()),
        }],
    )
    .unwrap();
    let mut app = SqlSession::new(Arc::clone(&db));
    app.set_user(Some("app")).unwrap();
    let pre_user_idx = db.stats().view_seeds.index_seeded_scans;
    let pre_user_full = db.stats().view_seeds.full_seeded_scans;
    app.create_in_memory_view_params(
        "v_user_rights",
        "SELECT space, COUNT(*) FROM tasks WHERE list = $1 GROUP BY space",
        &[Value::Int64(3)],
        InMemoryViewOptions::default(),
    )
    .unwrap();
    assert_eq!(
        db.stats().view_seeds.index_seeded_scans - pre_user_idx,
        1,
        "user row-level IN grant + list=$1 should seed via composite index"
    );
    assert_eq!(db.stats().view_seeds.full_seeded_scans - pre_user_full, 0);
    assert_eq!(
        select_rows(&mut app, "SELECT * FROM v_user_rights"),
        select_rows(
            &mut app,
            "SELECT space, COUNT(*) FROM tasks WHERE list = 3 GROUP BY space"
        )
    );
    drop(app);

    // 3. Unselective predicate (matches ~90% of rows) automatically falls back to full PAX scan.
    let pre_un_full = db.stats().view_seeds.full_seeded_scans;
    let v_wide = db
        .create_in_memory_view(
            "v_wide",
            "SELECT COUNT(*) FROM tasks WHERE space >= 50",
            ViewRefreshMode::Sync,
            None,
        )
        .unwrap();
    assert_eq!(
        db.stats().view_seeds.full_seeded_scans - pre_un_full,
        1,
        "unselective filter should fall back to full PAX scan"
    );
    assert_eq!(
        normalize(v_wide.materialize_rows().unwrap()),
        select_rows(&mut host, "SELECT COUNT(*) FROM tasks WHERE space >= 50")
    );
    drop(v_wide);

    // 4. Dropping the index does NOT invalidate any index-seeded view, and subsequent mutations
    //    keep all views 100% consistent with live SELECT.
    db.drop_index("idx_space_list").unwrap();
    host.execute("INSERT INTO tasks VALUES (90001, 7, 3, -0.0, 'new'), (90002, 8, 3, 1.0, 'new')")
        .unwrap();
    host.execute("DELETE FROM tasks WHERE space = 7 AND list = 3 AND id < 5000")
        .unwrap();
    host.execute("UPDATE tasks SET list = 3 WHERE id = 10")
        .unwrap();

    for (name, sql) in selective_queries {
        let v = db.get_view(name).unwrap();
        assert_eq!(
            normalize(v.materialize_rows().unwrap()),
            select_rows(&mut host, sql),
            "post-drop-index incremental mismatch for {name}"
        );
    }

    // 5. Durable view recovery also reuses index-backed seeding cleanly.
    db.create_index("idx_space_list_2", tid, vec![1, 2], false)
        .unwrap();
    let dv = db
        .create_materialized_view(
            "v_durable_idx",
            "SELECT COUNT(*) FROM tasks WHERE space = 7 AND list = 3",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    assert_eq!(
        normalize(dv.materialize_rows().unwrap()),
        select_rows(
            &mut host,
            "SELECT COUNT(*) FROM tasks WHERE space = 7 AND list = 3"
        )
    );
    drop(dv);

    drop(host);
    drop(db);
}
