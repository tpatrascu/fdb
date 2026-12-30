//! Values on overflow pages count toward the memory limit of a statement, from planning to the last
//! batch, and an index scan returns the same rows as a table scan.

mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use arrow_array::ArrayRef;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use fdb::{DbConfig, SqlSession, Value};
use support::*;

/// Counts the bytes that are allocated now, by all threads, and remembers the most.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grow(bytes: usize) {
    let live = LIVE.fetch_add(bytes, Ordering::Relaxed) + bytes;
    PEAK.fetch_max(live, Ordering::Relaxed);
}

fn shrink(bytes: usize) {
    LIVE.fetch_sub(bytes, Ordering::Relaxed);
}

// SAFETY: every call goes to `System` unchanged. The counters neither allocate nor unwind.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grow(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        grow(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // Both can exist while the contents are copied.
        grow(size);
        let new = unsafe { System.realloc(ptr, layout, size) };
        shrink(layout.size());
        new
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        shrink(layout.size());
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// The counters belong to the process, so only one test runs at a time.
fn alone() -> MutexGuard<'static, ()> {
    static ALONE: Mutex<()> = Mutex::new(());
    ALONE.lock().unwrap_or_else(|e| e.into_inner())
}

const MB: usize = 1 << 20;
const LIMIT: usize = 16 * MB;
const ALLOWED: usize = 32 * MB;

fn one_worker() -> DbConfig {
    let mut config = config();
    config.exec.worker_threads = 1;
    config
}

fn session(db: &TestDb) -> SqlSession {
    let mut session = SqlSession::new((**db).clone());
    session
        .execute(&format!("SET statement_memory_limit_bytes = {LIMIT}"))
        .unwrap();
    session
}

/// A long text that differs between rows only at its end.
fn long_text(id: usize, bytes: usize) -> String {
    let id = format!("{id:08}");
    "x".repeat(bytes - id.len()) + &id
}

/// `t (id, n, body)` with `rows` rows, `n` in reverse order, and a text of `bytes(id)` bytes.
fn table(name: &str, rows: usize, bytes: impl Fn(usize) -> usize) -> TestDb {
    let db = TestDb::with_config(name, one_worker());
    db.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, body TEXT NOT NULL)");
    let id = db.table_id("t").unwrap();
    let mut txn = db.begin_owned_txn();
    for i in 0..rows {
        let n = (rows - i) as i64;
        let body = Value::VarChar(long_text(i, bytes(i)));
        txn.insert(id, vec![Value::Int64(i as i64), Value::Int64(n), body])
            .unwrap();
    }
    txn.commit().unwrap();
    db
}

struct Outcome {
    /// With only the length and the end of each text.
    rows: Vec<Vec<String>>,
    /// The most bytes that were allocated in addition, from planning to the last batch.
    peak: usize,
}

fn run(session: &SqlSession, sql: &str) -> Outcome {
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let mut rows = Vec::new();
    for batch in session.execute_stream(sql).unwrap() {
        let batch = batch.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let batch = batch.into_record_batch();
        for row in 0..batch.num_rows() {
            let value = |column: &ArrayRef| match column.as_string_view_opt() {
                Some(texts) => {
                    let text = texts.value(row);
                    format!("{} {}", text.len(), &text[text.len().saturating_sub(8)..])
                }
                None => column.as_primitive::<Int64Type>().value(row).to_string(),
            };
            rows.push(batch.columns().iter().map(value).collect());
        }
    }
    Outcome {
        rows,
        peak: PEAK.load(Ordering::Relaxed) - before,
    }
}

fn explain(session: &SqlSession, sql: &str) -> String {
    session.prepare(sql).unwrap().plan().explain()
}

const TABLE_SCAN: &str = "SELECT * FROM t";

/// A query that uses the index. The optimizer reads the table instead if the range has more than
/// about 50 entries in these small tables.
fn index_scan(session: &SqlSession, below: usize) -> String {
    let sql = format!("SELECT * FROM t WHERE id >= 0 AND id < {below}");
    let plan = explain(session, &sql);
    assert!(plan.contains("IndexScan"), "{plan}");
    sql
}

/// Queries on `rows` rows of `bytes` each stay below 32 MB with a limit of 16 MiB, each of them
/// right after the database was opened, when no statistics are cached.
fn check(name: &str, rows: usize, bytes: usize) {
    let _alone = alone();
    let mut db = table(name, rows, |_| bytes);
    let few = rows.min(40);
    let through_index = index_scan(&session(&db), few);
    let queries = [
        ("SELECT id FROM t", rows, MB),
        (TABLE_SCAN, rows, ALLOWED),
        (&through_index, few, ALLOWED),
        ("SELECT * FROM t ORDER BY n", rows, ALLOWED),
    ];
    let mut results = Vec::new();
    for (sql, expected, allowed) in queries {
        db.reopen();
        let found = run(&session(&db), sql);
        println!("{name}: {:.1} MB for {sql}", found.peak as f64 / 1e6);
        assert!(found.peak <= allowed, "{sql} used {} bytes", found.peak);
        assert_eq!(found.rows.len(), expected, "{sql}");
        results.push(found.rows);
    }
    assert_eq!(results[1][..few], results[2]);
    results[3].reverse();
    assert_eq!(results[1], results[3]);
}

#[test]
fn rows_of_100_kb_stay_within_the_memory_limit() {
    check("long_100k", 500, 100_000);
}

#[test]
fn rows_of_1_mb_stay_within_the_memory_limit() {
    check("long_1m", 60, 1_000_000);
}

#[test]
fn rows_of_4_mb_stay_within_the_memory_limit() {
    check("long_4m", 15, 4_000_000);
}

#[test]
fn an_index_scan_needs_as_much_memory_as_a_table_scan_of_mixed_rows() {
    let _alone = alone();
    // Rows that fill a batch alone or together with others, and short ones between them.
    let db = table("long_mixed", 45, |id| match id % 9 {
        0 | 1 => 3_900_000,
        4 | 5 => 1_500_000,
        6 => 5000,
        _ => 20,
    });
    let session = session(&db);
    // Planning reads the statistics, so that only the scans are measured.
    let through_index = index_scan(&session, 45);
    let scan = run(&session, TABLE_SCAN);
    let index = run(&session, &through_index);
    assert_eq!(scan.rows.len(), 45);
    assert_eq!(scan.rows, index.rows);
    println!("long_mixed: {} and {} bytes", scan.peak, index.peak);
    assert!(
        index.peak <= scan.peak + 4 * MB,
        "{} and {}",
        scan.peak,
        index.peak
    );

    // The scan goes on after each batch in the same way with a residual filter and a limit.
    let filtered = format!("{through_index} AND n % 3 = 0 LIMIT 11");
    assert!(explain(&session, &filtered).contains("IndexScan"));
    let found = run(&session, &filtered);
    let expected = scan.rows.iter().filter(|row| {
        let n: i64 = row[1].parse().unwrap();
        n % 3 == 0
    });
    assert_eq!(found.rows, expected.take(11).cloned().collect::<Vec<_>>());
}

#[test]
fn an_index_scan_over_old_entries_of_long_rows_returns_each_row_once() {
    let _alone = alone();
    let db = table("long_stale", 30, |_| 1_000_000);
    // The entries of the old keys and of the deleted rows stay in the index.
    db.sql("UPDATE t SET id = id + 1000 WHERE id < 10");
    db.sql("DELETE FROM t WHERE id >= 25 AND id < 30");
    let session = session(&db);
    let index = run(&session, &index_scan(&session, 2000));
    let ids: Vec<i64> = (index.rows.iter())
        .map(|row| row[0].parse().unwrap())
        .collect();
    assert_eq!(ids, (10..25).chain(1000..1010).collect::<Vec<_>>());
    assert!(index.peak <= ALLOWED, "{}", index.peak);
}

#[test]
fn planning_does_not_copy_a_long_default_for_every_row() {
    let _alone = alone();
    let mut db = TestDb::with_config("long_default", one_worker());
    db.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL)");
    db.sql("INSERT INTO t SELECT i, i FROM generate_series(0, 1999) AS s(i)");
    // It has to fit into the catalog page.
    let default = long_text(0, 20_000);
    db.sql(&format!(
        "ALTER TABLE t ADD COLUMN body TEXT DEFAULT '{default}'"
    ));
    db.reopen();
    let found = run(&session(&db), "SELECT id FROM t");
    assert_eq!(found.rows.len(), 2000);
    assert!(found.peak <= 4 * MB, "{}", found.peak);

    let session = session(&db);
    let scan = run(&session, TABLE_SCAN);
    let index = run(&session, &index_scan(&session, 40));
    assert_eq!(scan.rows[..40], index.rows);
}
