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

use std::sync::Arc;
use std::time::Instant;

use fdb::{Database, DbConfig, ExecutionConfig, SqlResult, SqlSession, Value};

const MIB: usize = 1024 * 1024;
const FACT_ROWS: i64 = 400_000;
const DIM_ROWS: i64 = 1_000;

fn open(dir: &std::path::Path, limit: usize) -> Arc<Database> {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).unwrap();
    let cfg = DbConfig {
        sync_on_commit: false,
        exec: ExecutionConfig {
            memory_limit_bytes: limit,
            worker_threads: 4,
            ..ExecutionConfig::default()
        },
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

fn main() {
    let mut args = std::env::args().skip(1);
    let label = args.next().unwrap_or_else(|| "tree".into());
    let runs: usize = args.next().and_then(|r| r.parse().ok()).unwrap_or(5);
    let root = std::env::var("FDB_BENCH_DIR").unwrap_or_else(|_| "/tmp/fdb_a1_2_bench".into());
    let only = std::env::var("FDB_BENCH_ONLY").ok();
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
