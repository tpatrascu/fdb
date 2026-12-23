//! In-memory materialized views as an application sees them.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fdb::{
    Database, DbConfig, Error, ExecutionConfig, SqlResult, SqlSession, ViewRefreshMode, ViewStorage,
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
        assert_eq!(view.storage(), ViewStorage::InMemory { limit_bytes: limit });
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
fn the_budget_bounds_the_sum_of_limits() {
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
    s.execute(&format!("CREATE MATERIALIZED VIEW a IN MEMORY AS {TOTALS}"))
        .unwrap();
    let err = error(
        &mut s,
        &format!("CREATE MATERIALIZED VIEW b IN MEMORY AS {TOTALS}"),
    );
    assert!(
        matches!(&err, Error::InvalidConfig(m) if m.contains("3145728")),
        "{err:?}"
    );
    let stats = s.db().stats().in_memory_views;
    assert_eq!(
        (stats.views, stats.budget_bytes, stats.claimed_bytes),
        (1, 4 * MIB, 3 * MIB)
    );

    // The claim lasts as long as a reader that outlives the view.
    let held = s.db().get_view("a").unwrap();
    s.execute("DROP MATERIALIZED VIEW a").unwrap();
    assert_eq!(s.db().stats().in_memory_views.claimed_bytes, 3 * MIB);
    drop(held);
    assert_eq!(s.db().stats().in_memory_views.claimed_bytes, 0);
    // A failed CREATE gives it back too.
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
    assert_eq!(after.in_memory_views.claimed_bytes, MIB);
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
