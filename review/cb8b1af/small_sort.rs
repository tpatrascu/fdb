//! Reproduction for SORT_MEMORY_BUG.md, for `cb8b1af`. Copy it to `tests/` and run it with a local
//! `TMPDIR`:
//!
//! ```sh
//! TMPDIR=/var/tmp cargo test --locked --test small_sort -- --nocapture --test-threads=1
//! ```
//!
//! Each test sorts the same 60,000 rows again and again for 50 s. Whether a sort fails depends on the
//! timing of its workers, so `sixteen_workers` can also pass. Run several at once if it does.

use std::sync::Arc;
use std::time::{Duration, Instant};

use fdb::{Database, DbConfig, Error, SqlSession};

fn sort_again_and_again(name: &str, workers: usize, limit: usize) {
    let dir = std::env::temp_dir().join(format!("fdb_small_sort_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut config = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..DbConfig::default()
    };
    config.exec.memory_limit_bytes = limit;
    config.exec.spine_mem_budget_bytes = 1 << 20;
    config.exec.worker_threads = workers;
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));
    sql.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, name VARCHAR NOT NULL)")
        .unwrap();
    for from in (0..60_000).step_by(10_000) {
        sql.execute(&format!(
            "INSERT INTO t SELECT i, i % 7, 'a name that takes some space ' || CAST(i AS VARCHAR)
             FROM generate_series({from}, {}) AS g(i)",
            from + 9_999
        ))
        .unwrap();
    }
    let sorted = sql
        .prepare("SELECT * FROM t ORDER BY name DESC, n")
        .unwrap();
    let (mut runs, mut failed) = (0, 0);
    let end = Instant::now() + Duration::from_secs(50);
    while Instant::now() < end {
        runs += 1;
        match sql.execute_prepared_stream(&sorted, &[]) {
            Ok(mut rows) => drop(rows.next_batch().unwrap().unwrap()),
            Err(err @ Error::MemoryLimitExceeded { .. }) => {
                failed += 1;
                println!("run {runs}: {err}");
            }
            Err(err) => panic!("{err:?}"),
        }
    }
    println!("{name}: {failed} of {runs} sorts failed");
    drop((sql, db));
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(failed, 0, "a sort that can spill ran out of memory");
}

#[test]
fn sixteen_workers() {
    sort_again_and_again("sixteen_workers", 16, 4 << 20);
}

#[test]
fn one_worker() {
    sort_again_and_again("one_worker", 1, 4 << 20);
}

#[test]
fn sixteen_workers_and_twice_the_memory() {
    sort_again_and_again("sixteen_workers_and_twice_the_memory", 16, 8 << 20);
}
