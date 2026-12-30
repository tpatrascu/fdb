//! Threads of an idle database sleep until something happens, and then notice it. Everything is
//! in one binary whose tests take turns, because it counts the wakeups of its own threads.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use fdb::{CdcReadEvent, CdcRetentionOverride, Database, DbConfig, SqlSession, Value};

static TURN: Mutex<()> = Mutex::new(());

/// The database closes first, then its directory goes, then the next test begins.
struct Fixture {
    sql: SqlSession,
    db: Arc<Database>,
    _dir: Directory,
    _turn: MutexGuard<'static, ()>,
}

struct Directory(PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A database with the tables `t` and `other`, and maybe a view `v` of `t` with the slot `s`.
fn fixture(name: &str, view: &str, configure: impl FnOnce(&mut DbConfig)) -> Fixture {
    let turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
    let dir = std::env::temp_dir().join(format!("fdb_idle_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut config = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        sync_on_commit: false,
        ..DbConfig::default()
    };
    config.hint_sweeper.enabled = false;
    configure(&mut config);
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));
    sql.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL);
         CREATE TABLE other (id BIGINT PRIMARY KEY);
         INSERT INTO t VALUES (1, 1), (2, 2);",
    )
    .unwrap();
    if !view.is_empty() {
        sql.execute(&format!(
            "CREATE MATERIALIZED VIEW v REFRESH {view} AS SELECT id, n FROM t WHERE n > 0"
        ))
        .unwrap();
        let (_, snapshot) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
        snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
    }
    Fixture {
        sql,
        db,
        _dir: Directory(dir),
        _turn: turn,
    }
}

fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Name and context switches of every thread that belongs to a database.
#[cfg(target_os = "linux")]
fn wakeups() -> std::collections::BTreeMap<String, u64> {
    let mut found = std::collections::BTreeMap::new();
    for task in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
        let Ok(status) = std::fs::read_to_string(task.path().join("status")) else {
            continue;
        };
        let field = |name| {
            let mut lines = status.lines();
            lines
                .find_map(|line| line.strip_prefix(name))
                .unwrap()
                .trim()
        };
        if field("Name:").starts_with("fdb-") {
            let id = format!("{} {}", field("Name:"), field("Pid:"));
            found.insert(id, field("voluntary_ctxt_switches:").parse().unwrap());
        }
    }
    found
}

/// Wait until no thread of the database has woken up for a while. Polling every 100 ms, or even
/// every second, would never get there.
#[cfg(target_os = "linux")]
fn sleeps(threads: &[&str]) {
    // A new thread gets its name when it first runs, which can take a moment.
    for name in threads {
        eventually(&format!("there is a thread {name}"), || {
            wakeups().keys().any(|thread| thread.starts_with(name))
        });
    }
    let mut before = wakeups();
    let mut quiet = Instant::now();
    let deadline = Instant::now() + Duration::from_secs(30);
    while quiet.elapsed() < Duration::from_millis(1_500) {
        std::thread::sleep(Duration::from_millis(50));
        let now = wakeups();
        if now != before {
            assert!(
                Instant::now() < deadline,
                "still wake up: {before:?} {now:?}"
            );
            before = now;
            quiet = Instant::now();
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn sleeps(_: &[&str]) {
    std::thread::sleep(Duration::from_millis(1_500));
}

#[test]
fn sweeper_sleeps_and_wakes_up_for_commits_and_rollbacks() {
    let mut f = fixture("sweeper", "", |config| {
        config.hint_sweeper.enabled = true;
        config.hint_sweeper.quiet_read_stamping = false;
        config.hint_sweeper.sweep_interval_ms = 20;
    });
    let sweeper = ["fdb-hint-sweepe"];
    sleeps(&sweeper);
    let hinted = f.db.hint_sweeper_stats().slots_hinted;
    assert!(hinted >= 2);

    f.sql.execute("INSERT INTO t VALUES (3, 3)").unwrap();
    eventually("a commit wakes the sweeper", || {
        f.db.hint_sweeper_stats().slots_hinted > hinted
    });
    sleeps(&sweeper);

    // The page gets no hints while a row in it is being deleted. The delete is undone last.
    let table = f.db.table_id("t").unwrap();
    let hinted = f.db.hint_sweeper_stats().slots_hinted;
    let mut insert = f.db.begin_txn();
    let row = insert
        .insert(table, vec![Value::Int64(4), Value::Int64(4)])
        .unwrap();
    let mut delete = f.db.begin_txn();
    let first = fdb::RowId(row.0 - 1);
    assert!(delete.delete(table, first).unwrap());
    insert.commit().unwrap();
    sleeps(&sweeper);
    assert_eq!(f.db.hint_sweeper_stats().slots_hinted, hinted);
    delete.abort().unwrap();
    eventually("a rollback wakes the sweeper", || {
        f.db.hint_sweeper_stats().slots_hinted > hinted
    });
    sleeps(&sweeper);
}

#[test]
fn output_writer_sleeps_and_records_commits_with_and_without_output() {
    for mode in ["SYNC", "ASYNC"] {
        let mut f = fixture("output", mode, |_| {});
        let durable = |f: &Fixture| {
            let stats = f.db.view_cdc_stats("v").unwrap().unwrap();
            assert_eq!(stats.last_error, None);
            stats.durable_commit_ts
        };
        let threads = ["fdb-view-output", "fdb-view-ckpt"];
        sleeps(&threads);
        for (statement, why) in [
            ("INSERT INTO t VALUES (3, 3)", "output"),
            (
                "INSERT INTO t VALUES (4, -4)",
                "a change the view leaves out",
            ),
            ("INSERT INTO other VALUES (1)", "a change to another table"),
            ("CREATE TABLE third (id BIGINT PRIMARY KEY)", "a new table"),
            ("DELETE FROM t WHERE id = 3", "output again"),
        ] {
            f.sql.execute(statement).unwrap();
            let head = f.db.latest_commit_ts();
            eventually(&format!("{mode}: {why} is recorded"), || {
                durable(&f) >= head
            });
            sleeps(&threads);
        }
        let mut reader = f.db.open_cdc_slot("s").unwrap();
        let mut batches = 0;
        while let Some(event) = reader.next_event().unwrap() {
            batches += usize::from(matches!(event, CdcReadEvent::Batch(_)));
        }
        assert_eq!(batches, 2);
        drop(reader);
        let start = Instant::now();
        drop(f);
        assert!(start.elapsed() < Duration::from_secs(5), "closing waits");
    }
}

#[test]
fn async_view_without_slot_sleeps_catches_up_and_can_be_dropped() {
    let mut f = fixture("async", "", |_| {});
    f.sql
        .execute("CREATE MATERIALIZED VIEW a REFRESH ASYNC AS SELECT SUM(n) AS n FROM t")
        .unwrap();
    for i in 0..3 {
        sleeps(&["fdb-view-a"]);
        f.sql
            .execute(&format!("INSERT INTO t VALUES ({}, 1)", 10 + i))
            .unwrap();
        let head = f.db.latest_commit_ts();
        let limit = Some(Duration::from_secs(20));
        assert!(f.db.wait_for_view_commit_ts("a", head, limit).unwrap());
    }
    sleeps(&["fdb-view-a"]);
    let start = Instant::now();
    f.sql.execute("DROP MATERIALIZED VIEW a").unwrap();
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn enough_new_changes_wake_the_checkpoint_worker() {
    let mut f = fixture("checkpoint", "SYNC", |config| {
        config.exec.view_checkpoint_delta_bytes = 20_000;
    });
    let mut from = 100;
    for _ in 0..2 {
        sleeps(&["fdb-view-ckpt"]);
        let old = f.db.view_checkpoint_commit_ts("v").unwrap();
        // Below the limit, nothing happens.
        f.sql
            .execute(&format!("INSERT INTO t VALUES ({from}, 1)"))
            .unwrap();
        sleeps(&["fdb-view-ckpt"]);
        assert_eq!(f.db.view_checkpoint_commit_ts("v").unwrap(), old);
        f.sql
            .execute(&format!(
                "INSERT INTO t SELECT i, i FROM generate_series({}, {}) AS g(i)",
                from + 1,
                from + 5_000
            ))
            .unwrap();
        eventually("a large change is checkpointed", || {
            f.db.view_checkpoint_commit_ts("v").unwrap() > old
        });
        from += 10_000;
    }
    sleeps(&["fdb-view-ckpt"]);
}

#[test]
fn old_changes_expire_while_idle() {
    let mut f = fixture("age", "SYNC", |_| {});
    let segments = |f: &Fixture| {
        (
            f.db.stats().cdc.segments,
            f.db.view_cdc_stats("v").unwrap().unwrap().segments,
        )
    };
    f.sql
        .execute(
            "ALTER DATABASE SET CDC (max_retention_secs = 86400, view_max_retention_secs = 86400)",
        )
        .unwrap();
    f.sql.execute("INSERT INTO t VALUES (3, 3)").unwrap();
    let written = Instant::now();
    sleeps(&["fdb-view-output", "fdb-view-ckpt"]);
    let (log, output) = segments(&f);
    assert!(log > 0 && output > 0, "{log} {output}");
    // The threads sleep for a day unless this wakes them. There is no commit that could.
    f.db.update_cdc_config(|config| {
        config.max_retention_secs = 6;
        config.view_max_retention_secs = 6;
    })
    .unwrap();
    eventually("the output of the view goes when it is too old", || {
        segments(&f).1 == 0
    });
    eventually("the log goes when it is too old", || {
        f.db.stats().cdc.bytes_retained == 0
    });
    assert!(written.elapsed() >= Duration::from_secs(5), "too early");
    // The slot missed changes. It has expired, and nothing writes output for it any more.
    sleeps(&["fdb-view-ckpt"]);

    // A table with a limit of its own.
    f.sql.execute("INSERT INTO t VALUES (5, 5)").unwrap();
    let table = f.db.table_id("t").unwrap();
    f.db.set_table_cdc_retention(
        table,
        Some(CdcRetentionOverride {
            min_retention_secs: None,
            max_retention_secs: Some(1),
            max_retention_bytes: None,
        }),
    )
    .unwrap();
    eventually("the shorter limit of a table counts", || {
        f.db.stats().cdc.bytes_retained == 0
    });
}

#[cfg(target_os = "linux")]
#[test]
fn the_time_limit_of_a_view_wakes_no_thread_without_commits() {
    let mut f = fixture("steps", "", |_| {});
    assert!(
        !wakeups()
            .keys()
            .any(|thread| thread.starts_with("fdb-view-steps"))
    );
    for limit in [30, 3_600_000] {
        f.sql
            .execute(&format!(
                "CREATE MATERIALIZED VIEW v{limit} IN MEMORY (limit_step_ms = {limit}) AS
                 SELECT t.id FROM t, generate_series(1, t.n) AS x(i) WHERE x.i = 1"
            ))
            .unwrap();
    }
    sleeps(&["fdb-view-steps"]);
    f.sql.execute("INSERT INTO t VALUES (3, 3)").unwrap();
    sleeps(&["fdb-view-steps"]);
    // It still wakes up for a step that takes too long.
    f.sql.execute("INSERT INTO t VALUES (4, 3000000)").unwrap();
    assert_eq!(f.db.stats().in_memory_views.evicted_too_slow, 1);
    sleeps(&["fdb-view-steps"]);
}
