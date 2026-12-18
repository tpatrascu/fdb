//! Lifecycle of the worker pool that a `Database` owns. The thread counts are those of the whole
//! process, so this binary holds a single test.
#![cfg(target_os = "linux")]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use fdb::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};

/// Names of all live threads of this process.
fn threads() -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("comm")).ok())
        .map(|name| name.trim().to_string())
        .collect();
    names.sort();
    names
}

fn pool_threads() -> usize {
    threads()
        .iter()
        .filter(|n| n.starts_with("fdb-pipe"))
        .count()
}

/// The kernel removes a joined thread from `/proc` a moment after `join` returns.
fn wait_for_threads(expected: &[String]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while threads() != expected {
        assert!(
            Instant::now() < deadline,
            "threads left: {:?}, expected {expected:?}",
            threads()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Workers start with the first parallel query, are reused by later ones and by concurrent
/// sessions, survive failing and cancelled queries, and are gone after the database is dropped.
#[test]
fn database_drop_joins_every_pipeline_worker() {
    const WORKERS: usize = 4;
    let dir = std::env::temp_dir().join(format!("fdb_exec_pool_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let baseline = threads();
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        exec: ExecutionConfig {
            worker_threads: WORKERS,
            target_batch_size: 256,
            ..ExecutionConfig::default()
        },
        ..DbConfig::default()
    };
    for round in 0..3 {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        assert_eq!(pool_threads(), 0, "opening a database starts no worker");
        let mut s = SqlSession::new(Arc::clone(&db));
        if round == 0 {
            s.execute("CREATE TABLE t (id BIGINT NOT NULL, g INT NOT NULL, big BIGINT NOT NULL)")
                .unwrap();
            let tid = db.table_id("t").unwrap();
            let mut txn = db.begin_txn();
            for i in 0..20_000i64 {
                let row = vec![
                    Value::Int64(i),
                    Value::Int32((i % 97) as i32),
                    Value::Int64(i64::MAX - i),
                ];
                txn.insert(tid, row).unwrap();
            }
            txn.commit().unwrap();
        }
        let grouped = "SELECT COUNT(*), SUM(n) FROM (SELECT g, COUNT(*) AS n FROM t GROUP BY g) q";
        let want = vec![vec![Value::Int64(97), Value::Int64(20_000)]];
        let check = |s: &mut SqlSession| match s.execute(grouped).unwrap() {
            SqlResult::Query { rows, .. } => assert_eq!(rows, want),
            other => panic!("{other:?}"),
        };
        check(&mut s);
        let started = pool_threads();
        assert!((1..=WORKERS).contains(&started), "{started} workers");

        // An error raised inside a worker fails that query alone.
        assert!(s.execute("SELECT g, SUM(big) FROM t GROUP BY g").is_err());
        assert!(s.execute("SELECT id / (id - 777) FROM t").is_err());
        check(&mut s);

        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| {
                    let mut s = SqlSession::new(Arc::clone(&db));
                    for _ in 0..10 {
                        check(&mut s);
                    }
                    // A stream dropped half way leaves no work behind.
                    let mut stream = s.execute_stream("SELECT id, g FROM t").unwrap();
                    assert!(stream.next_batch().unwrap().is_ok());
                    drop(stream);
                    stop.store(true, Ordering::Relaxed);
                });
            }
            while !stop.load(Ordering::Relaxed) {
                assert!(pool_threads() <= WORKERS);
                std::thread::yield_now();
            }
        });
        check(&mut s);
        assert!(pool_threads() <= WORKERS, "workers are reused");

        drop(s);
        drop(db);
        wait_for_threads(&baseline);
    }
    std::fs::remove_dir_all(dir).unwrap();
}
