//! `pax-bench`: Reproducible OLTP + Arrow Vectorized Scan + DBSP IVM + HTAP CoW benchmark suite.
//!
//! Compares 16 KB, 32 KB, and 64 KB PAX page sizes across:
//! 1. OLTP batched & point inserts (triggering B+ tree splits)
//! 2. OLTP point reads & partial-column point updates
//! 3. Zero-copy Arrow `RecordBatch` projected filtered aggregation vs full-row scan
//! 4. DBSP Incremental Group-By View ($O(|\Delta|)$) vs Full Table Recomputation ($O(|R|)$)
//! 5. Concurrent HTAP (OLTP writers + wait-free Arrow OLAP scanners reporting CoW hit rate)
//! 6. Crash recovery latency
//!
//! Replaces `fdb_bench_*` under `$TMPDIR`, which has to be on a local disk.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use fdb::{
    ColumnDef, ColumnPredicate, DataType, Database, DbConfig, GroupCommitConfig, RowId, Value,
    ViewRefreshMode, aggregate_f64_batches,
};

mod bench_tmp;

/// Its files take less than 20 MiB at a time.
const DISK: u64 = 64 << 20;
const RAM: u64 = 256 << 20;

fn main() -> fdb::Result<()> {
    let tmp = bench_tmp::local_tmp(DISK, RAM);
    let keep_sample = std::env::args().any(|a| a == "--keep-sample");
    println!("=========================================================================");
    println!("  fdb Benchmark: Arrow-Backed Mutable PAX B+ Tree + MVCC + DBSP Z-Sets");
    println!("=========================================================================\n");

    let num_rows = 20_000usize;

    for &page_size in &[16_384usize, 32_768usize, 65_536usize] {
        let dir = tmp.join(format!("fdb_bench_{page_size}"));
        let _ = std::fs::remove_dir_all(&dir);
        run_suite_for_page_size(&dir, page_size, num_rows)?;
        if !(keep_sample && page_size == 32_768) {
            let _ = std::fs::remove_dir_all(&dir);
        } else {
            println!(
                "  [Sample DB preserved at {} for pax-inspect]\n",
                dir.display()
            );
        }
    }

    run_group_commit_benchmark(&tmp)?;

    Ok(())
}

fn run_group_commit_benchmark(tmp: &Path) -> fdb::Result<()> {
    let workers = 8usize;
    let commits_per_worker = 40usize;
    let total_commits = workers * commits_per_worker;
    println!(
        "--- Durable Group Commit WAL (32 KB pages, {workers} writers x {commits_per_worker} txns, sync_on_commit=true) ---"
    );

    let run_mode = |slug: &str,
                    label: &str,
                    group_commit: GroupCommitConfig|
     -> fdb::Result<(f64, fdb::WalStats)> {
        let dir = tmp.join(format!("fdb_bench_group_commit_{slug}"));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            page_size: 32_768,
            buffer_pool_pages: 256,
            sync_on_commit: true,
            group_commit,
            ..Default::default()
        };
        let db = Arc::new(Database::open(&dir, cfg)?);
        let tid = db.create_table(
            "txns",
            vec![
                ColumnDef::new("worker", DataType::Int32, false),
                ColumnDef::new("seq", DataType::Int64, false),
                ColumnDef::new("payload", DataType::VarChar, false),
            ],
        )?;

        let barrier = Arc::new(Barrier::new(workers + 1));
        let mut handles = Vec::with_capacity(workers);
        for w in 0..workers {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                for i in 0..commits_per_worker {
                    let mut txn = db.begin_txn();
                    txn.insert(
                        tid,
                        vec![
                            Value::Int32(w as i32),
                            Value::Int64(i as i64),
                            Value::VarChar(format!("durable-commit-w{w}-i{i:04}")),
                        ],
                    )
                    .unwrap();
                    txn.commit().unwrap();
                }
            }));
        }
        barrier.wait();
        let t0 = Instant::now();
        for h in handles {
            h.join().unwrap();
        }
        let elapsed = t0.elapsed();
        let wal = db.wal_stats();
        let cps = total_commits as f64 / elapsed.as_secs_f64();
        let avg_batch = if wal.sync_epochs > 0 {
            wal.synced_commits as f64 / wal.sync_epochs as f64
        } else {
            0.0
        };
        println!(
            "  {label:<28}      : {:>7.2} ms  ({:>8.0} commits/s | epochs={}, avg={:.2}, max={})",
            elapsed.as_secs_f64() * 1000.0,
            cps,
            wal.sync_epochs,
            avg_batch,
            wal.max_commits_per_sync
        );
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
        Ok((cps, wal))
    };

    let (serial_cps, _) = run_mode(
        "serial",
        "Serial fdatasync (disabled)",
        GroupCommitConfig {
            enabled: false,
            ..Default::default()
        },
    )?;
    let (grouped_cps, _) = run_mode(
        "grouped",
        "Group Commit (enabled)",
        GroupCommitConfig::default(),
    )?;
    println!(
        "  Group Commit Speedup              : {:.2}x durable commit throughput\n",
        grouped_cps / serial_cps.max(1e-9)
    );
    Ok(())
}

fn run_suite_for_page_size(dir: &PathBuf, page_size: usize, num_rows: usize) -> fdb::Result<()> {
    println!(
        "--- Page Size: {} KB ({num_rows} rows) ---",
        page_size / 1024
    );

    let cfg = DbConfig {
        page_size,
        buffer_pool_pages: 512,
        avg_varlen_budget: 24,
        sync_on_commit: false, // Isolate engine throughput from SSD fsync latency
        ..Default::default()
    };
    let db = Arc::new(Database::open(dir, cfg.clone())?);

    let tid = db.create_table(
        "orders",
        vec![
            ColumnDef::new("account_id", DataType::Int64, false),
            ColumnDef::new("region_id", DataType::Int32, false),
            ColumnDef::new("amount", DataType::Float64, false),
            ColumnDef::new("active", DataType::Bool, false),
            ColumnDef::new("sku", DataType::VarChar, false), // <= 12B inline Arrow ByteView
            ColumnDef::new("note", DataType::VarChar, true), // > 12B in-page Arrow heap ByteView
        ],
    )?;

    // 1. Batched OLTP inserts (100 rows per txn)
    let t0 = Instant::now();
    let mut row_ids = Vec::with_capacity(num_rows);
    for chunk_start in (0..num_rows).step_by(100) {
        let mut txn = db.begin_txn();
        for i in chunk_start..(chunk_start + 100).min(num_rows) {
            let rid = txn.insert(
                tid,
                vec![
                    Value::Int64((i % 200) as i64),
                    Value::Int32((i % 10) as i32),
                    Value::Float64(((i % 500) as f64) * 1.25),
                    Value::Bool(i % 2 == 0),
                    Value::VarChar(format!("SKU-{:06}", i % 10_000)),
                    Value::VarChar(format!("order-payload-description-row-{i:06}")),
                ],
            )?;
            row_ids.push(rid);
        }
        txn.commit()?;
    }
    let ins_dur = t0.elapsed();
    println!(
        "  Insert ({num_rows} rows)              : {:>8.2} ms  ({:>9.0} rows/sec)",
        ins_dur.as_secs_f64() * 1000.0,
        num_rows as f64 / ins_dur.as_secs_f64()
    );

    // 2. Point reads (5,000 random-stride lookups)
    let point_n = 5_000usize;
    let t0 = Instant::now();
    {
        let txn = db.begin_txn();
        let mut sum = 0.0f64;
        for i in 0..point_n {
            let rid = row_ids[(i * 7919) % num_rows];
            if let Some(row) = txn.get_projected(tid, rid, Some(&[2]))?
                && let Value::Float64(v) = row.values[0]
            {
                sum += v;
            }
        }
        std::hint::black_box(sum);
    }
    let get_dur = t0.elapsed();
    println!(
        "  Point Read ({point_n} projected)      : {:>8.2} ms  ({:>9.0} ops/sec)",
        get_dur.as_secs_f64() * 1000.0,
        point_n as f64 / get_dur.as_secs_f64()
    );

    // 3. Point updates (2,000 single-column MVCC updates)
    let upd_n = 2_000usize;
    let t0 = Instant::now();
    for chunk_start in (0..upd_n).step_by(50) {
        let mut txn = db.begin_txn();
        for i in chunk_start..(chunk_start + 50).min(upd_n) {
            let rid = row_ids[(i * 104_729) % num_rows];
            txn.update(tid, rid, &[(2, Value::Float64(999.5))])?;
        }
        txn.commit()?;
    }
    let upd_dur = t0.elapsed();
    println!(
        "  Point Update ({upd_n} MVCC)           : {:>8.2} ms  ({:>9.0} ops/sec)",
        upd_dur.as_secs_f64() * 1000.0,
        upd_n as f64 / upd_dur.as_secs_f64()
    );

    // 4. Zero-copy Arrow projected scan (2 cols: region_id + amount) vs full 6-col scan
    let t0 = Instant::now();
    let proj_summary = {
        let txn = db.begin_txn();
        let batches = txn.scan_all_arrow(tid, Some(&[1, 2]))?;
        let pred = ColumnPredicate::Eq {
            col: 0,
            value: Value::Int32(3),
        };
        aggregate_f64_batches(&batches, 1, Some(&pred))?
    };
    let proj_dur = t0.elapsed();

    let t0 = Instant::now();
    let full_summary = {
        let txn = db.begin_txn();
        let batches = txn.scan_all_arrow(tid, None)?;
        let pred = ColumnPredicate::Eq {
            col: 1,
            value: Value::Int32(3),
        };
        aggregate_f64_batches(&batches, 2, Some(&pred))?
    };
    let full_dur = t0.elapsed();
    assert_eq!(proj_summary.count, full_summary.count);
    println!(
        "  Arrow Scan (2-col proj + filter)  : {:>8.2} ms  (count={}, sum={:.1})",
        proj_dur.as_secs_f64() * 1000.0,
        proj_summary.count,
        proj_summary.sum_f64
    );
    println!(
        "  Arrow Scan (6-col full + filter)  : {:>8.2} ms  ({:.2}x speedup from PAX projection)",
        full_dur.as_secs_f64() * 1000.0,
        full_dur.as_secs_f64() / proj_dur.as_secs_f64().max(1e-9)
    );

    // 5. DBSP Incremental GroupBy View vs Full Recomputation on a 10-row delta
    let view = db.create_materialized_view(
        "sum_by_region",
        "SELECT region_id, COUNT(*), SUM(amount) FROM orders GROUP BY region_id",
        ViewRefreshMode::Sync,
    )?;
    let t0 = Instant::now();
    {
        let mut txn = db.begin_txn();
        for &rid in &row_ids[..10] {
            txn.update(tid, rid, &[(2, Value::Float64(1234.5))])?;
        }
        txn.commit()?;
    }
    let dbsp_dur = t0.elapsed();
    let snap = view.materialize_rows()?;
    println!(
        "  DBSP IVM Step (10-row delta)      : {:>8.3} ms  (groups={}, vs {:.2} ms full scan)",
        dbsp_dur.as_secs_f64() * 1000.0,
        snap.len(),
        proj_dur.as_secs_f64() * 1000.0
    );

    // 6. Concurrent HTAP: 2 OLTP writers + 2 wait-free Arrow OLAP scanners for 200ms
    let stop = Arc::new(AtomicBool::new(false));
    let scans_done = Arc::new(AtomicU64::new(0));
    let writes_done = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let db_c = Arc::clone(&db);
        let stop_c = Arc::clone(&stop);
        let scans_c = Arc::clone(&scans_done);
        handles.push(thread::spawn(move || {
            while !stop_c.load(Ordering::Relaxed) {
                let txn = db_c.begin_txn();
                if let Ok(batches) = txn.scan_all_arrow(tid, Some(&[1, 2])) {
                    let _ = aggregate_f64_batches(&batches, 1, None);
                    scans_c.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for w in 0..2 {
        let db_c = Arc::clone(&db);
        let stop_c = Arc::clone(&stop);
        let writes_c = Arc::clone(&writes_done);
        let rids_clone = row_ids.clone();
        handles.push(thread::spawn(move || {
            let mut k = w * 1000;
            while !stop_c.load(Ordering::Relaxed) {
                let mut txn = db_c.begin_txn();
                let rid = rids_clone[k % rids_clone.len()];
                k += 7;
                if txn.update(tid, rid, &[(2, Value::Float64(42.0))]).is_ok()
                    && txn.commit().is_ok()
                {
                    writes_c.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    thread::sleep(Duration::from_millis(200));
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }

    let st = db.stats();
    let total_muts = st.buffer_pool.inplace_mutations + st.buffer_pool.cow_clones;
    let cow_pct = if total_muts > 0 {
        (st.buffer_pool.cow_clones as f64 / total_muts as f64) * 100.0
    } else {
        0.0
    };
    println!(
        "  HTAP 200ms (2W + 2 Arrow Scans)   : {} OLTP commits, {} full Arrow scans",
        writes_done.load(Ordering::Relaxed),
        scans_done.load(Ordering::Relaxed)
    );
    println!(
        "  Arrow CoW Buffer Pool             : pages={}, snapshots={}, inplace={}, cow={} ({:.2}%)",
        st.total_pages_allocated,
        st.buffer_pool.arrow_snapshots,
        st.buffer_pool.inplace_mutations,
        st.buffer_pool.cow_clones,
        cow_pct
    );
    let total_vis = st.visibility_fast_path_hits + st.visibility_slow_path_scans;
    let fast_pct = if total_vis > 0 {
        (st.visibility_fast_path_hits as f64 / total_vis as f64) * 100.0
    } else {
        0.0
    };
    println!(
        "  MVCC Hint-Bit Fast Path           : {}/{} ({:.2}%) | hinted_pages={} (bg={}, quiet={}, vac={})",
        st.visibility_fast_path_hits,
        total_vis,
        fast_pct,
        st.hint_sweeper.pages_hinted,
        st.hint_sweeper.bg_pages_hinted,
        st.hint_sweeper.quiet_read_pages_hinted,
        st.hint_sweeper.vacuum_pages_hinted
    );

    // 7. Checkpoint + Reopen Crash Recovery Timing
    let ck_t0 = Instant::now();
    db.checkpoint()?;
    let ck_dur = ck_t0.elapsed();
    // Write 100 more rows AFTER checkpoint without checkpointing again to test WAL redo recovery
    {
        let mut txn = db.begin_txn();
        for i in 0..100 {
            txn.insert(
                tid,
                vec![
                    Value::Int64(9999 + i),
                    Value::Int32(9),
                    Value::Float64(77.7),
                    Value::Bool(true),
                    Value::VarChar("POST-CK".into()),
                    Value::VarChar("post-checkpoint-wal-redo-test-row".into()),
                ],
            )?;
        }
        txn.commit()?;
    }
    // The view shares the database's spill directory, which stays locked while either is alive.
    drop(view);
    drop(db);

    let rec_t0 = Instant::now();
    let recovered = Database::open(dir, cfg)?;
    let rec_dur = rec_t0.elapsed();
    let rec_info = recovered.last_recovery().unwrap();
    let txn = recovered.begin_txn();
    let total_after = txn
        .scan_arrow(tid, RowId(0)..RowId(u64::MAX), Some(&[0]), false)?
        .iter()
        .map(|b| b.visible_count())
        .sum::<usize>();
    assert_eq!(total_after, num_rows + 100);
    println!(
        "  Checkpoint / WAL Recovery         : {:>6.2} ms / {:>6.2} ms (replayed {} WAL records)\n",
        ck_dur.as_secs_f64() * 1000.0,
        rec_dur.as_secs_f64() * 1000.0,
        rec_info.replayed_records
    );

    Ok(())
}
