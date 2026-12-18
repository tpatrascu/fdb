//! A1.2 release benchmark (reconstructs the A1.1 workloads; see the A1.2 results file).
//!
//! Usage: `fdb-a1-2-bench <label> [runs]`. Prints one TSV line per measured run:
//! `label workload run ms peak_bytes spilled_bytes spill_files`.
//!
//! Workloads, for each limit (`mem` = 1 GiB, `spill` = 8 MiB), 4 workers:
//! - fact(id, grp, v, s) with 400,000 rows (`s` is a 57-byte string), dim(id, name) with 1,000 rows.
//! - SQL queries `scan_filter`, `scan_agg`, `sort_full`, `topk`, `join_agg`, `project_join`,
//!   `window`, `group_many`: one warm-up, then `runs` measured executions.
//! - `dbsp`: three REFRESH SYNC views (group-by, join, filter/project) maintained over 40 commits
//!   of 2,500 rows (total commit time); `dbsp_read` reads every view once afterwards.

//! Set FDB_BENCH_VECTOR=1 to include the V0–V5 Arrow workloads on the same fixtures.
//! Set FDB_BENCH_ONLY=a5 for the A5 cells: typed and generic groups, DISTINCT and joins, global
//! aggregates, wide top-k, index choice and DML over wide rows.

use std::sync::Arc;
use std::time::Instant;

use fdb::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};

const MIB: usize = 1024 * 1024;
const FACT_ROWS: i64 = 400_000;
const DIM_ROWS: i64 = 1_000;

fn open(dir: &std::path::Path, limit: usize) -> Arc<Database> {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).unwrap();
    let mut exec = ExecutionConfig {
        memory_limit_bytes: limit,
        worker_threads: 4,
        ..ExecutionConfig::default()
    };
    // `FDB_BENCH_BATCH=rows,bytes` overrides the batch targets.
    if let Ok(batch) = std::env::var("FDB_BENCH_BATCH") {
        let (rows, bytes) = batch.split_once(',').expect("rows,bytes");
        exec.target_batch_size = rows.parse().unwrap();
        exec.target_batch_bytes = bytes.parse().unwrap();
    }
    let cfg = DbConfig {
        sync_on_commit: false,
        exec,
        ..DbConfig::default()
    };
    Arc::new(Database::open(dir, cfg).unwrap())
}

fn exec(session: &mut SqlSession, sql: &str) -> usize {
    match session.execute(sql) {
        Ok(SqlResult::Query { rows, .. }) => rows.len(),
        Ok(_) => 0,
        Err(error) => panic!("`{sql}` failed: {error}"),
    }
}

fn pad(i: i64) -> String {
    // 57 bytes.
    format!("{:08}-{}", i, "s".repeat(48))
}

fn load_fact(db: &Database, table: &str, rows: std::ops::Range<i64>) {
    let tid = db.table_id(table).unwrap();
    let mut start = rows.start;
    while start < rows.end {
        let end = (start + 20_000).min(rows.end);
        let mut txn = db.begin_txn();
        for i in start..end {
            txn.insert(
                tid,
                vec![
                    Value::Int64(i),
                    Value::Int64((i * 7919) % DIM_ROWS),
                    Value::Int64((i * 104_729) % 1_000_003),
                    Value::VarChar(pad((i * 31) % FACT_ROWS)),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();
        start = end;
    }
}

fn load_dim(db: &Database) {
    let tid = db.table_id("dim").unwrap();
    let mut txn = db.begin_txn();
    for i in 0..DIM_ROWS {
        txn.insert(
            tid,
            vec![Value::Int64(i), Value::VarChar(format!("name_{i:04}"))],
        )
        .unwrap();
    }
    txn.commit().unwrap();
}

const QUERIES: &[(&str, &str)] = &[
    (
        "scan_filter",
        "SELECT COUNT(*) FROM fact WHERE v % 7 = 3 AND grp < 500",
    ),
    (
        "scan_agg",
        "SELECT SUM(v), MIN(v), MAX(v), COUNT(*) FROM fact",
    ),
    ("sort_full", "SELECT id, grp, v, s FROM fact ORDER BY s, id"),
    (
        "topk",
        "SELECT id, v, s FROM fact ORDER BY v DESC, id LIMIT 100",
    ),
    (
        "join_agg",
        "SELECT d.name, COUNT(*), SUM(f.v) FROM fact f JOIN dim d ON f.grp = d.id GROUP BY d.name",
    ),
    (
        "project_join",
        "SELECT f.id, f.v * 2, d.name FROM fact f JOIN dim d ON f.grp = d.id WHERE f.id % 100 = 0",
    ),
    (
        "window",
        "SELECT id, grp, SUM(v) OVER (PARTITION BY grp ORDER BY id) FROM fact",
    ),
    (
        "group_many",
        "SELECT id % 100000, COUNT(*), SUM(v) FROM fact GROUP BY id % 100000",
    ),
];

fn vector_queries(session: &mut SqlSession, label: &str, mode: &str, runs: usize) {
    let mut measure = |name: &str, sql: &str| {
        assert_eq!(exec(session, sql), 1);
        for run in 0..runs {
            let started = Instant::now();
            assert_eq!(exec(session, sql), 1);
            let ms = started.elapsed().as_secs_f64() * 1e3;
            let st = session.last_exec_stats();
            println!(
                "{label}\t{mode}_{name}\t{run}\t{ms:.3}\t{}\t{}\t{}",
                st.peak_memory_bytes, st.bytes_spilled, st.spill_files_created
            );
        }
    };
    for (width, expr) in [("narrow", "v"), ("wide", "length(s)")] {
        measure(
            &format!("{width}_dense"),
            &format!("SELECT SUM({expr}) FROM fact"),
        );
        for pct in [0, 1, 25, 100] {
            measure(
                &format!("{width}_{pct}"),
                &format!("SELECT SUM({expr}) FROM fact WHERE grp < {}", pct * 10),
            );
        }
    }
    measure(
        "i64_join",
        "SELECT SUM(f.v) FROM fact f JOIN dim d ON f.grp = d.id",
    );
    measure(
        "i64_large",
        "SELECT COUNT(*) FROM fact f JOIN fact g ON f.id = g.id",
    );
}

// One insertion and one retraction for each source row, in separate commits.
fn signed_deltas(session: &mut SqlSession, db: &Database, label: &str, mode: &str, runs: usize) {
    exec(
        session,
        "CREATE TABLE changes (id BIGINT NOT NULL, v BIGINT NOT NULL)",
    );
    exec(
        session,
        "CREATE MATERIALIZED VIEW kept AS SELECT v FROM changes WHERE id < 250",
    );
    let table = db.table_id("changes").unwrap();
    for run in 0..=runs {
        let started = Instant::now();
        for _ in 0..10 {
            let mut txn = db.begin_txn();
            let ids: Vec<_> = (0..1000)
                .map(|i| {
                    txn.insert(table, vec![Value::Int64(i), Value::Int64(i * 2)])
                        .unwrap()
                })
                .collect();
            txn.commit().unwrap();
            let mut txn = db.begin_txn();
            for id in ids {
                assert!(txn.delete(table, id).unwrap());
            }
            txn.commit().unwrap();
        }
        let ms = started.elapsed().as_secs_f64() * 1e3;
        assert_eq!(exec(session, "SELECT * FROM kept"), 0);
        if run > 0 {
            println!(
                "{label}\t{mode}_signed\t{}\t{ms:.3}\t{}\t\t",
                run - 1,
                db.memory_manager().peak_bytes()
            );
        }
    }
}

const A5_QUERIES: &[(&str, &str)] = &[
    ("count_filter", "SELECT COUNT(*) FROM k WHERE g64 % 7 = 3"),
    ("count_payload", "SELECT COUNT(s) FROM k WHERE g64 % 7 = 3"),
    ("count_dense", "SELECT COUNT(*) FROM k"),
    ("sum_dense", "SELECT SUM(v) FROM k"),
    ("sum_filter_25", "SELECT SUM(v) FROM k WHERE g64 % 4 = 1"),
    (
        "minmax",
        "SELECT MIN(v), MAX(v), MIN(g32), MAX(g32), AVG(v) FROM k",
    ),
    ("minmax_str", "SELECT MIN(s), MAX(s) FROM k"),
    (
        "group_i32_1k",
        "SELECT COUNT(*) FROM (SELECT g32, SUM(v) FROM k GROUP BY g32) q",
    ),
    (
        "group_i64_1k",
        "SELECT COUNT(*) FROM (SELECT g64, SUM(v) FROM k GROUP BY g64) q",
    ),
    (
        "group_u64_1k",
        "SELECT COUNT(*) FROM (SELECT u64, SUM(v) FROM k GROUP BY u64) q",
    ),
    (
        "group_i64_400k",
        "SELECT COUNT(*) FROM (SELECT id, SUM(v) FROM k GROUP BY id) q",
    ),
    (
        "group_two_1k",
        "SELECT COUNT(*) FROM (SELECT g32, g64, SUM(v) FROM k GROUP BY g32, g64) q",
    ),
    (
        "group_str_100k",
        "SELECT COUNT(*) FROM (SELECT s, SUM(v) FROM k GROUP BY s) q",
    ),
    (
        "distinct_i64_1k",
        "SELECT COUNT(*) FROM (SELECT DISTINCT g64 FROM k) q",
    ),
    (
        "distinct_i64_400k",
        "SELECT COUNT(*) FROM (SELECT DISTINCT id FROM k) q",
    ),
    (
        "distinct_str_100k",
        "SELECT COUNT(*) FROM (SELECT DISTINCT s FROM k) q",
    ),
    (
        "join_i32",
        "SELECT SUM(k.v) FROM k JOIN dk ON k.g32 = dk.g32",
    ),
    (
        "join_u64",
        "SELECT SUM(k.v) FROM k JOIN dk ON k.u64 = dk.u64",
    ),
    (
        "join_left_i64",
        "SELECT COUNT(dk.g32) FROM k LEFT JOIN dk ON k.id = dk.g64",
    ),
    (
        "join_semi_i64",
        "SELECT COUNT(*) FROM k WHERE g64 IN (SELECT g64 FROM dk WHERE g32 < 500)",
    ),
    (
        "join_filter_wide",
        "SELECT COUNT(*) FROM (SELECT k.s, dk.g32 FROM k JOIN dk ON k.id = dk.g64 WHERE k.v % 4 = 1 ORDER BY k.s) q",
    ),
    (
        "join_large_i64",
        "SELECT COUNT(*) FROM k a JOIN k b ON a.id = b.id",
    ),
    (
        "topk_wide",
        "SELECT id, doc FROM w ORDER BY v DESC, id LIMIT 200",
    ),
    ("sort_wide", "SELECT id, doc FROM w ORDER BY v, id"),
    (
        "sort_presorted",
        "SELECT COUNT(*) FROM (SELECT id, v, s, ROW_NUMBER() OVER (ORDER BY id) AS r FROM k) q WHERE r > 0",
    ),
    (
        "multi_stage",
        "SELECT q.s, q.n, q.total, dk.g64 FROM (SELECT s, g32, COUNT(DISTINCT v) AS n, SUM(v) AS total FROM k GROUP BY s, g32) q JOIN dk ON q.g32 = dk.g32 ORDER BY q.total, q.s",
    ),
    ("index_point", "SELECT SUM(v) FROM k WHERE ix = 77"),
    ("index_range_1pct", "SELECT SUM(v) FROM k WHERE ix < 1000"),
    ("index_range_90pct", "SELECT SUM(v) FROM k WHERE ix < 90000"),
    ("index_open_range", "SELECT SUM(v) FROM k WHERE ix >= 0"),
];

const A5_DML: &[(&str, &str, &str)] = &[
    ("update_1pct", "UPDATE w SET v = v + 1 WHERE g = 7", ""),
    (
        "update_returning",
        "UPDATE w SET v = v + 1 WHERE g = 8 RETURNING id, v",
        "",
    ),
    ("update_none", "UPDATE w SET v = v + 1 WHERE g = -1", ""),
    (
        "delete_1pct",
        "DELETE FROM w WHERE g = 9",
        "INSERT INTO w SELECT id + 1000000, 9, v, doc FROM w WHERE g = 10",
    ),
    ("delete_none", "DELETE FROM w WHERE g = -1", ""),
];

/// `k`: 400,000 rows with one key column per fixed type. `w`: 20,000 rows with a 2,000 byte text.
fn load_a5(session: &mut SqlSession, db: &Database) {
    for sql in [
        "CREATE TABLE k (id BIGINT NOT NULL, g32 INT, g64 BIGINT, u64 BIGINT UNSIGNED, ix BIGINT NOT NULL, v BIGINT NOT NULL, s VARCHAR NOT NULL)",
        "CREATE TABLE dk (g32 INT, g64 BIGINT, u64 BIGINT UNSIGNED)",
        "CREATE TABLE w (id BIGINT NOT NULL, g BIGINT NOT NULL, v BIGINT NOT NULL, doc VARCHAR NOT NULL)",
    ] {
        exec(session, sql);
    }
    let key = |i: i64| {
        let g = (i * 7919) % DIM_ROWS;
        [
            Value::Int32(g as i32),
            Value::Int64(g),
            Value::UInt64(g as u64),
        ]
    };
    let load = |table: &str, rows: i64, row: &dyn Fn(i64) -> Vec<Value>| {
        let tid = db.table_id(table).unwrap();
        for start in (0..rows).step_by(20_000) {
            let mut txn = db.begin_txn();
            for i in start..(start + 20_000).min(rows) {
                txn.insert(tid, row(i)).unwrap();
            }
            txn.commit().unwrap();
        }
    };
    load("k", FACT_ROWS, &|i| {
        let mut row = vec![Value::Int64(i)];
        row.extend(key(i));
        row.push(Value::Int64((i * 31_337) % 100_000));
        row.push(Value::Int64((i * 104_729) % 1_000_003));
        row.push(Value::VarChar(pad((i * 31) % 100_000)));
        row
    });
    load("dk", DIM_ROWS, &|i| key(i).to_vec());
    load("w", 20_000, &|i| {
        vec![
            Value::Int64(i),
            Value::Int64(i % 100),
            Value::Int64((i * 104_729) % 1_000_003),
            Value::VarChar(format!("{i:08}{}", "d".repeat(1_992))),
        ]
    });
    exec(session, "CREATE INDEX k_ix ON k (ix)");
}

/// Project a text column of one full 32 KiB leaf, in microseconds per page. The table has a
/// second text column. One row in eight overflows: in `other`, the column that is not projected;
/// in `own`, the projected one; in `none`, neither.
fn overflow_views(label: &str, runs: usize) {
    use fdb::page::pax_leaf::{OverflowReader, OverflowWriter, PaxLayout, PaxLeafMut, PaxLeafRef};
    use fdb::types::{Lsn, PageId, RowId, TableId, TxnId};
    struct Store(Vec<Vec<u8>>);
    impl OverflowWriter for Store {
        fn write_overflow(&mut self, _: TableId, data: &[u8]) -> fdb::Result<PageId> {
            self.0.push(data.to_vec());
            Ok(PageId(self.0.len() as _))
        }
    }
    impl OverflowReader for Store {
        fn read_overflow(&self, page: PageId, _: usize) -> fdb::Result<Vec<u8>> {
            Ok(self.0[page.0 as usize - 1].clone())
        }
    }
    let column = |name| fdb::ColumnDef::new(name, fdb::DataType::VarChar, true);
    let schema = fdb::TableSchema {
        table_id: TableId(1),
        name: "t".into(),
        version: 1,
        columns: vec![column("tag"), column("doc")],
    };
    let layout = PaxLayout::compute(32_768, &schema, 32).unwrap();
    for (name, own, other) in [("none", 0, 0), ("other", 0, 20_000), ("own", 20_000, 0)] {
        let mut page = fdb::page::PageBuf::new(32_768);
        let mut store = Store(Vec::new());
        page.with_mut(|buf| {
            let mut leaf = PaxLeafMut::init(
                buf,
                PageId(2),
                &schema,
                &layout,
                PageId::NONE,
                PageId::NONE,
                RowId(0),
                RowId(u64::MAX),
                Lsn(1),
            );
            for i in 0..layout.slot_capacity {
                let long = |n: usize| match i % 8 {
                    0 if n > 0 => Value::VarChar("x".repeat(n)),
                    _ => Value::VarChar(format!("tag{i}")),
                };
                let row = [long(own), long(other)];
                leaf.insert_row(&schema, RowId(i as u64 + 1), TxnId(1), &row, &mut store)
                    .unwrap();
            }
        });
        let buffer = page.arrow_buffer();
        for run in 0..runs {
            let started = Instant::now();
            for _ in 0..20_000 {
                let leaf = PaxLeafRef::new(&page).unwrap();
                let batch = leaf.to_arrow_record_batch(&buffer, &schema, Some(&[0]), false, &store);
                std::hint::black_box(batch.unwrap());
            }
            let us = started.elapsed().as_secs_f64() * 1e6 / 20_000.0;
            let slots = layout.slot_capacity;
            println!("{label}\toverflow_{name}_{slots}_slots_us\t{run}\t{us:.3}\t\t\t");
        }
    }
}

/// One grow and shrink of a reservation, in ns, alone and with four threads on one manager.
fn reservations(label: &str, runs: usize) {
    use fdb::exec::spill::memory::{MemoryManager, QueryMemoryAccount};
    const STEPS: u32 = 1_000_000;
    let manager = Arc::new(MemoryManager::new(1 << 30, 0.8));
    let account = Arc::new(QueryMemoryAccount::new());
    for threads in [1u32, 4] {
        for run in 0..runs {
            let started = Instant::now();
            std::thread::scope(|scope| {
                for _ in 0..threads {
                    scope.spawn(|| {
                        let mut memory = manager.reserve("bench", Some(Arc::clone(&account)));
                        for _ in 0..STEPS {
                            memory.try_grow(4_096).unwrap();
                            memory.shrink(4_096);
                        }
                    });
                }
            });
            let ns = started.elapsed().as_secs_f64() * 1e9 / f64::from(STEPS);
            println!("{label}\treservation_{threads}_threads_ns\t{run}\t{ns:.1}\t\t\t");
        }
    }
}

/// Resident scans of 100,000 rows with six fixed-width columns, one nullable: all rows, and half.
fn resident(session: &mut SqlSession, db: &Database, label: &str, mode: &str, runs: usize) {
    exec(
        session,
        "CREATE TABLE f6 (a BIGINT NOT NULL, b BIGINT NOT NULL, c INT NOT NULL, d INT, e DOUBLE NOT NULL, f BIGINT NOT NULL)",
    );
    let tid = db.table_id("f6").unwrap();
    let mut txn = db.begin_txn();
    for i in 0..100_000i64 {
        let d = match i % 5 {
            0 => Value::Null,
            _ => Value::Int32(i as i32),
        };
        let row = vec![
            Value::Int64(i),
            Value::Int64(i * 7_919 % 1_000),
            Value::Int32(i as i32),
            d,
            Value::Float64(i as f64),
            Value::Int64(-i),
        ];
        txn.insert(tid, row).unwrap();
    }
    txn.commit().unwrap();
    for (name, sql) in [
        ("resident_1col", "SELECT MAX(a) FROM f6"),
        (
            "resident_6col",
            "SELECT MAX(a), MAX(b), MAX(c), MAX(d), MAX(e), MAX(f) FROM f6",
        ),
        (
            "resident_group_dense",
            "SELECT COUNT(*) FROM (SELECT b, SUM(a) AS n FROM f6 GROUP BY b) q",
        ),
        (
            "resident_group_sparse",
            "SELECT COUNT(*) FROM (SELECT b * 1000003 AS k, SUM(a) AS n FROM f6 GROUP BY b * 1000003) q",
        ),
        (
            "resident_distinct_dense",
            "SELECT COUNT(*) FROM (SELECT DISTINCT a FROM f6) q",
        ),
        (
            "resident_join_dense",
            "SELECT COUNT(*) FROM f6 x JOIN f6 y ON x.a = y.a",
        ),
        (
            "resident_6col_half",
            "SELECT MAX(a), MAX(b), MAX(c), MAX(d), MAX(e), MAX(f) FROM f6 WHERE b < 500",
        ),
    ] {
        exec(session, sql);
        for run in 0..runs {
            let started = Instant::now();
            for _ in 0..50 {
                exec(session, sql);
            }
            let ms = started.elapsed().as_secs_f64() * 1e3 / 50.0;
            println!("{label}\t{mode}_{name}\t{run}\t{ms:.4}\t\t\t");
        }
    }
}

/// Both access paths over 1,000 and 20,000 rows. `x + 0` hides the key column from the index.
fn tiny(session: &mut SqlSession, db: &Database, label: &str, mode: &str, runs: usize) {
    for (table, rows) in [("t1k", 1_000i64), ("t20k", 20_000)] {
        exec(
            session,
            &format!(
                "CREATE TABLE {table} (x BIGINT NOT NULL, v BIGINT NOT NULL, s VARCHAR NOT NULL)"
            ),
        );
        let tid = db.table_id(table).unwrap();
        let mut txn = db.begin_txn();
        for i in 0..rows {
            let x = i * 7_919 % rows;
            let row = vec![Value::Int64(x), Value::Int64(i), Value::VarChar(pad(i))];
            txn.insert(tid, row).unwrap();
        }
        txn.commit().unwrap();
        exec(session, &format!("CREATE INDEX {table}_x ON {table} (x)"));
        for n in [1i64, 10, 30, 100, 300, 1_000] {
            for (path, col) in [("index", "x"), ("scan", "x + 0")] {
                let sql = format!("SELECT SUM(v) FROM {table} WHERE {col} < {n}");
                exec(session, &sql);
                for run in 0..runs {
                    let started = Instant::now();
                    for _ in 0..20 {
                        exec(session, &sql);
                    }
                    let ms = started.elapsed().as_secs_f64() * 1e3 / 20.0;
                    println!("{label}\t{mode}_{table}_{path}_{n}\t{run}\t{ms:.4}\t\t\t");
                }
            }
        }
    }
}

fn a5(session: &mut SqlSession, label: &str, mode: &str, runs: usize) {
    let wanted = std::env::var("FDB_BENCH_CELL").ok();
    let skip = |name: &str| {
        (wanted.as_deref()).is_some_and(|w| !w.split(',').any(|part| name.contains(part)))
    };
    for &(name, sql) in A5_QUERIES {
        // A refusal is a result to record: one tree may finish where another runs out.
        if skip(name) {
            continue;
        }
        if let Err(error) = session.execute(sql) {
            eprintln!("{label}\t{mode}_{name}\tfailed: {error}");
            continue;
        }
        for run in 0..runs {
            let started = Instant::now();
            exec(session, sql);
            let ms = started.elapsed().as_secs_f64() * 1e3;
            let st = session.last_exec_stats();
            println!(
                "{label}\t{mode}_{name}\t{run}\t{ms:.3}\t{}\t{}\t{}",
                st.peak_memory_bytes, st.bytes_spilled, st.spill_files_created
            );
        }
    }
    for &(name, sql, restore) in A5_DML {
        if skip(name) {
            continue;
        }
        for run in 0..=runs {
            let started = Instant::now();
            exec(session, sql);
            let ms = started.elapsed().as_secs_f64() * 1e3;
            if run > 0 {
                println!("{label}\t{mode}_{name}\t{}\t{ms:.3}\t\t\t", run - 1);
            }
            if !restore.is_empty() {
                exec(session, restore);
            }
        }
    }
}

/// Four writers commit 50-row transactions while one reader repeats a grouped query. Three views
/// are maintained, inside the commit (`sync`), by background workers (`async`), or do not exist
/// (`none`). Prints the milliseconds for all commits, the median and p99 commit in microseconds,
/// the queries the reader finished, and the milliseconds until the views caught up.
fn htap_views(label: &str, mode: &str, limit: usize, root: &std::path::Path, runs: usize) {
    const WRITERS: i64 = 4;
    const COMMITS: i64 = 100;
    const ROWS: i64 = 50;
    for refresh in ["none", "sync", "async"] {
        for run in 0..runs {
            let dir = root.join(format!("{label}_{mode}_htap"));
            let db = open(&dir, limit);
            let mut session = SqlSession::new(Arc::clone(&db));
            exec(
                &mut session,
                "CREATE TABLE src (id BIGINT NOT NULL, grp BIGINT NOT NULL, v BIGINT NOT NULL, s VARCHAR NOT NULL)",
            );
            exec(
                &mut session,
                "CREATE TABLE dim (id BIGINT NOT NULL, name VARCHAR NOT NULL)",
            );
            load_dim(&db);
            let views = [
                (
                    "v_group",
                    "SELECT grp, COUNT(*), SUM(v) FROM src GROUP BY grp",
                ),
                (
                    "v_join",
                    "SELECT s.id, s.v, d.name FROM src s JOIN dim d ON s.grp = d.id",
                ),
                ("v_filter", "SELECT id, v * 2, s FROM src WHERE v % 3 = 0"),
            ];
            if refresh != "none" {
                for (view, sql) in views {
                    let refresh = refresh.to_uppercase();
                    exec(
                        &mut session,
                        &format!("CREATE MATERIALIZED VIEW {view} REFRESH {refresh} AS {sql}"),
                    );
                }
            }
            let tid = db.table_id("src").unwrap();
            let done = std::sync::atomic::AtomicBool::new(false);
            let order = std::sync::atomic::Ordering::Acquire;
            let started = Instant::now();
            let (mut latency, last_ts, elapsed, reads) = std::thread::scope(|scope| {
                let reader = scope.spawn(|| {
                    let mut session = SqlSession::new(Arc::clone(&db));
                    let mut reads = 0;
                    while !done.load(order) {
                        exec(&mut session, "SELECT grp, SUM(v) FROM src GROUP BY grp");
                        reads += 1;
                    }
                    reads
                });
                let writers: Vec<_> = (0..WRITERS)
                    .map(|w| {
                        let db = &db;
                        scope.spawn(move || {
                            let mut latency = Vec::new();
                            let mut last = 0;
                            for commit in 0..COMMITS {
                                let mut txn = db.begin_txn();
                                for j in 0..ROWS {
                                    let i = (w * COMMITS + commit) * ROWS + j;
                                    let row = vec![
                                        Value::Int64(i),
                                        Value::Int64((i * 7919) % DIM_ROWS),
                                        Value::Int64((i * 104_729) % 1_000_003),
                                        Value::VarChar(pad(i)),
                                    ];
                                    txn.insert(tid, row).unwrap();
                                }
                                let started = Instant::now();
                                last = txn.commit().unwrap();
                                latency.push(started.elapsed().as_micros() as u64);
                            }
                            (latency, last)
                        })
                    })
                    .collect();
                let (mut latency, mut last_ts) = (Vec::new(), 0);
                for writer in writers {
                    let (of_writer, last) = writer.join().unwrap();
                    latency.extend(of_writer);
                    last_ts = last_ts.max(last);
                }
                let elapsed = started.elapsed();
                done.store(true, std::sync::atomic::Ordering::Release);
                (latency, last_ts, elapsed, reader.join().unwrap())
            });
            let catch_up = Instant::now();
            if refresh != "none" {
                for (view, sql) in views {
                    if refresh == "async" {
                        let timeout = std::time::Duration::from_secs(60);
                        assert!(
                            db.wait_for_view_commit_ts(view, last_ts, Some(timeout))
                                .unwrap()
                        );
                    }
                    let count = exec(&mut session, sql);
                    assert_eq!(exec(&mut session, &format!("SELECT * FROM {view}")), count);
                }
            }
            latency.sort_unstable();
            println!(
                "{label}\t{mode}_htap_{refresh}\t{run}\t{:.3}\t{}\t{}\t{reads}\t{:.1}",
                elapsed.as_secs_f64() * 1e3,
                latency[latency.len() / 2],
                latency[latency.len() * 99 / 100],
                catch_up.elapsed().as_secs_f64() * 1e3,
            );
            drop(session);
            drop(db);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let label = args.next().unwrap_or_else(|| "tree".into());
    let runs: usize = args.next().and_then(|r| r.parse().ok()).unwrap_or(5);
    let root = std::env::var("FDB_BENCH_DIR").unwrap_or_else(|_| "/tmp/fdb_a1_2_bench".into());
    let only = std::env::var("FDB_BENCH_ONLY").ok();
    if only.as_deref() == Some("a5") {
        for (mode, limit) in [("mem", 1024 * MIB), ("spill", 8 * MIB)] {
            if std::env::var("FDB_BENCH_MODE").is_ok_and(|m| m != mode) {
                continue;
            }
            if std::env::var("FDB_BENCH_CELL").is_ok_and(|w| w == "htap") {
                htap_views(&label, mode, limit, std::path::Path::new(&root), runs);
                continue;
            }
            let dir = std::path::Path::new(&root).join(format!("{label}_{mode}_a5"));
            let db = open(&dir, limit);
            let mut session = SqlSession::new(Arc::clone(&db));
            if std::env::var("FDB_BENCH_CELL").is_ok_and(|w| w == "tiny") {
                overflow_views(&label, runs);
                reservations(&label, runs);
                resident(&mut session, &db, &label, mode, runs);
                tiny(&mut session, &db, &label, mode, runs);
                return;
            }
            load_a5(&mut session, &db);
            a5(&mut session, &label, mode, runs);
            drop(session);
            drop(db);
            let _ = std::fs::remove_dir_all(&dir);
        }
        return;
    }
    for (mode, limit) in [("mem", 1024 * MIB), ("spill", 8 * MIB)] {
        if only.as_deref() != Some("dbsp") {
            let dir = std::path::Path::new(&root).join(format!("{label}_{mode}_sql"));
            let db = open(&dir, limit);
            let mut session = SqlSession::new(Arc::clone(&db));
            exec(
                &mut session,
                "CREATE TABLE fact (id BIGINT NOT NULL, grp BIGINT NOT NULL, v BIGINT NOT NULL, s VARCHAR NOT NULL)",
            );
            exec(
                &mut session,
                "CREATE TABLE dim (id BIGINT NOT NULL, name VARCHAR NOT NULL)",
            );
            load_fact(&db, "fact", 0..FACT_ROWS);
            load_dim(&db);
            for (name, sql) in QUERIES {
                if only.as_deref().is_some_and(|o| o != *name && o != "sql") {
                    continue;
                }
                exec(&mut session, sql);
                for run in 0..runs {
                    let started = Instant::now();
                    exec(&mut session, sql);
                    let ms = started.elapsed().as_secs_f64() * 1e3;
                    let st = session.last_exec_stats();
                    println!(
                        "{label}\t{mode}_{name}\t{run}\t{ms:.1}\t{}\t{}\t{}",
                        st.peak_memory_bytes, st.bytes_spilled, st.spill_files_created
                    );
                }
            }
            if std::env::var_os("FDB_BENCH_VECTOR").is_some()
                && only.as_deref().is_none_or(|o| o == "vector")
            {
                vector_queries(&mut session, &label, mode, runs);
                signed_deltas(&mut session, &db, &label, mode, runs);
            }
            drop(session);
            drop(db);
            let _ = std::fs::remove_dir_all(&dir);
        }
        if only.as_deref().is_none_or(|o| o == "dbsp") {
            for run in 0..runs {
                let dir = std::path::Path::new(&root).join(format!("{label}_{mode}_dbsp"));
                let db = open(&dir, limit);
                let mut session = SqlSession::new(Arc::clone(&db));
                exec(
                    &mut session,
                    "CREATE TABLE src (id BIGINT NOT NULL, grp BIGINT NOT NULL, v BIGINT NOT NULL, s VARCHAR NOT NULL)",
                );
                exec(
                    &mut session,
                    "CREATE TABLE dim (id BIGINT NOT NULL, name VARCHAR NOT NULL)",
                );
                load_dim(&db);
                exec(
                    &mut session,
                    "CREATE MATERIALIZED VIEW v_group AS SELECT grp, COUNT(*), SUM(v) FROM src GROUP BY grp",
                );
                exec(
                    &mut session,
                    "CREATE MATERIALIZED VIEW v_join AS SELECT s.id, s.v, d.name FROM src s JOIN dim d ON s.grp = d.id",
                );
                exec(
                    &mut session,
                    "CREATE MATERIALIZED VIEW v_filter AS SELECT id, v * 2, s FROM src WHERE v % 3 = 0",
                );
                let tid = db.table_id("src").unwrap();
                let mut peak = 0u64;
                let started = Instant::now();
                for commit in 0..40i64 {
                    let mut txn = db.begin_txn();
                    for j in 0..2_500i64 {
                        let i = commit * 2_500 + j;
                        txn.insert(
                            tid,
                            vec![
                                Value::Int64(i),
                                Value::Int64((i * 7919) % DIM_ROWS),
                                Value::Int64((i * 104_729) % 1_000_003),
                                Value::VarChar(pad(i)),
                            ],
                        )
                        .unwrap();
                    }
                    txn.commit().unwrap();
                    peak = peak.max(db.memory_manager().peak_bytes() as u64);
                }
                let ms = started.elapsed().as_secs_f64() * 1e3;
                println!("{label}\t{mode}_dbsp\t{run}\t{ms:.1}\t{peak}\t\t");
                let started = Instant::now();
                let mut rows = 0;
                for view in ["v_group", "v_join", "v_filter"] {
                    rows += exec(&mut session, &format!("SELECT COUNT(*) FROM {view}"));
                }
                let ms = started.elapsed().as_secs_f64() * 1e3;
                let st = session.last_exec_stats();
                assert_eq!(rows, 3);
                println!(
                    "{label}\t{mode}_dbsp_read\t{run}\t{ms:.1}\t{}\t{}\t{}",
                    st.peak_memory_bytes, st.bytes_spilled, st.spill_files_created
                );
                drop(session);
                drop(db);
                let _ = std::fs::remove_dir_all(&dir);
            }
        }
    }
}
