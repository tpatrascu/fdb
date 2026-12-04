//! Review probes for review/0c0aaa4. NOT part of the product test suite.

use std::ops::Range;
use std::sync::Arc;

use fdb::{ColumnDef, DataType, DbConfig, Database, PaxScanConfig, RowId, Value};

fn test_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_probe_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// PROBE 1: a chunked `PaxRangeCursor` buffers leaf snapshots and then resolves overflow
/// chains AFTER dropping `smo_lock.read()`. A concurrent `smo_lock.write()` compaction
/// (vacuum or insert-triggered) frees the dead slots' overflow chains in the meantime.
#[test]
fn probe_overflow_chain_freed_under_chunked_scan() {
    let dir = test_dir("ovf_race");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 512,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        scan: PaxScanConfig {
            cursor_chunk_leaves: 64,
            // Force `next_batch()` to return after extracting only the FIRST buffered leaf,
            // leaving the rest of the chunk's stale snapshots pending.
            target_batch_size: 1,
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "ovf",
            vec![
                ColumnDef::new("v", DataType::Int64, false),
                // > overflow_threshold(8192) == 1024, so every row allocates an overflow chain.
                ColumnDef::new("big", DataType::VarChar, false),
            ],
        )
        .unwrap();

    const N: i64 = 400;
    let rids: Vec<RowId> = {
        let mut txn = db.begin_txn();
        let pad = "o".repeat(1500);
        let rids = (0..N)
            .map(|i| {
                txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        rids
    };

    // Delete half of the rows so vacuum/compaction has dead slots whose overflow chains
    // are reclaimable below the GC horizon.
    {
        let mut txn = db.begin_txn();
        for (i, &rid) in rids.iter().enumerate() {
            if i % 2 == 0 {
                assert!(txn.delete(tid, rid).unwrap());
            }
        }
        txn.commit().unwrap();
    }

    // Advance commit_ts past the delete so the dead versions fall strictly below the
    // GC horizon once the reader's snapshot is taken.
    for _ in 0..3 {
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(-1), Value::VarChar("z".repeat(1500))])
            .unwrap();
        txn.commit().unwrap();
    }

    let reader = db.begin_txn();
    let mut batches = 0usize;
    let mut vacuumed = false;
    let db2 = Arc::clone(&db);
    let res = reader.scan_arrow_streaming(
        tid,
        RowId(0)..RowId(u64::MAX),
        None,
        false,
        false,
        |_b| {
            batches += 1;
            if !vacuumed {
                vacuumed = true;
                // `smo_lock.write()` compaction while the cursor still holds stale
                // per-leaf snapshots whose dead slots point at these chains.
                let stats = db2.vacuum(tid).unwrap();
                println!("PROBE1 vacuum stats = {stats:?}");
            }
            Ok(true)
        },
    );

    println!("PROBE1 batches={batches} result={res:?}");
    assert!(
        res.is_ok(),
        "chunked scan observed a reclaimed overflow page: {res:?}"
    );
    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE 2: zero-column projection (`SELECT COUNT(*)`) through the full coalescing path.
#[test]
fn probe_zero_column_projection_count_star() {
    use fdb::SqlSession;
    let dir = test_dir("count_star");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 256,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE t (a BIGINT NOT NULL, b VARCHAR NOT NULL)")
        .unwrap();
    for i in 0..900 {
        s.execute(&format!("INSERT INTO t VALUES ({i}, 'payload-{i}-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')"))
            .unwrap();
    }
    let r = s.execute("SELECT COUNT(*) FROM t").unwrap();
    println!("PROBE2 count(*) = {r:?}");
    let r2 = s.execute("SELECT COUNT(*) FROM t WHERE a >= 0").unwrap();
    println!("PROBE2b count(*) where = {r2:?}");
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE 3: LIMIT 1 I/O amplification caused by 4096-row coalescing.
#[test]
fn probe_limit_one_reads_many_leaves() {
    use fdb::SqlSession;
    let dir = test_dir("limit_io");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 1024,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    {
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE t (a BIGINT NOT NULL, b VARCHAR NOT NULL)")
            .unwrap();
        for i in 0..4000 {
            s.execute(&format!(
                "INSERT INTO t VALUES ({i}, 'pad-{i}-{}')",
                "x".repeat(200)
            ))
            .unwrap();
        }
    }
    db.checkpoint().unwrap();
    let plan = db
        .split_table_morsels(fdb_table_id(&db), RowId(0)..RowId(u64::MAX), 1)
        .unwrap();
    println!("PROBE3 leaves={} rows_est={}", plan.est_leaf_count, plan.est_row_count);

    let before = db.stats().buffer_pool;
    {
        let mut s = SqlSession::new(Arc::clone(&db));
        let r = s.execute("SELECT a FROM t LIMIT 1").unwrap();
        println!("PROBE3 limit1 -> {r:?}");
    }
    let after = db.stats().buffer_pool;
    println!(
        "PROBE3 arrow_snapshots delta = {} (leaf page fetches for LIMIT 1)",
        after.arrow_snapshots - before.arrow_snapshots
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

fn fdb_table_id(db: &Database) -> fdb::TableId {
    // tables are created with sequential ids starting at 1
    let _ = db;
    fdb::TableId(1)
}

/// PROBE 4: morsel coverage must be gapless & disjoint over a sub-range.
#[test]
fn probe_morsel_subrange_coverage() {
    let dir = test_dir("morsel_cover");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 512,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("a", DataType::Int64, false),
                ColumnDef::new("b", DataType::VarChar, false),
            ],
        )
        .unwrap();
    let rids: Vec<RowId> = {
        let mut txn = db.begin_txn();
        let pad = "p".repeat(900);
        let r = (0..600i64)
            .map(|i| {
                txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        r
    };

    let full = db
        .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
        .unwrap();
    println!(
        "PROBE4 height={} leaves={} rows={}",
        full.tree_height, full.est_leaf_count, full.est_row_count
    );

    for target in [1usize, 2, 3, 4, 7, 16, 1000] {
        let plan = db
            .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), target)
            .unwrap();
        check_cover(&plan.morsels, RowId(0)..RowId(u64::MAX), target);
    }
    for target in [1usize, 3, 5] {
        let sub = rids[101]..rids[455];
        let plan = db.split_table_morsels(tid, sub.clone(), target).unwrap();
        check_cover(&plan.morsels, sub, target);
    }

    // Row-count conservation across morsels under a single snapshot.
    let reader = db.begin_txn();
    let plan = db
        .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 5)
        .unwrap();
    let mut total = 0usize;
    for m in plan.morsels {
        let batches = reader.scan_arrow(tid, m, Some(&[]), false, false).unwrap();
        total += batches.iter().map(|b| b.visible_count()).sum::<usize>();
    }
    println!("PROBE4 morsel row total (0-col projection) = {total} (expect 600)");
    assert_eq!(total, 600, "morsel scans lost rows with a 0-column projection");

    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

fn check_cover(morsels: &[Range<RowId>], range: Range<RowId>, target: usize) {
    assert!(!morsels.is_empty(), "empty morsel plan for target={target}");
    assert!(
        morsels.len() <= target.max(1),
        "target={target} produced {} morsels",
        morsels.len()
    );
    assert_eq!(
        morsels[0].start, range.start,
        "target={target}: first morsel does not start at range.start"
    );
    assert_eq!(
        morsels[morsels.len() - 1].end,
        range.end,
        "target={target}: last morsel does not end at range.end"
    );
    for w in morsels.windows(2) {
        assert!(w[0].start < w[0].end, "target={target}: empty morsel");
        assert_eq!(w[0].end, w[1].start, "target={target}: gap/overlap in morsels");
    }
}

/// PROBE 5: `est_row_count` quality (EWMA `est_rows_per_leaf` fed only from post-split halves).
#[test]
fn probe_est_row_count_bias() {
    let dir = test_dir("est_rows");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 1024,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("a", DataType::Int64, false),
                ColumnDef::new("b", DataType::VarChar, false),
            ],
        )
        .unwrap();
    const N: i64 = 3000;
    {
        let mut txn = db.begin_txn();
        let pad = "p".repeat(200);
        for i in 0..N {
            txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                .unwrap();
        }
        txn.commit().unwrap();
    }

    let p1 = db
        .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
        .unwrap();
    println!(
        "PROBE5 after inserts only: leaves={} est_rows={} actual_rows={} (ratio {:.2})",
        p1.est_leaf_count,
        p1.est_row_count,
        N,
        p1.est_row_count as f64 / N as f64
    );

    // A full scan feeds `observe_leaf_rows` with real per-leaf live counts.
    {
        let txn = db.begin_txn();
        let n: usize = txn
            .scan_all_arrow(tid, Some(&[]))
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(n, N as usize);
    }
    let p2 = db
        .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
        .unwrap();
    println!(
        "PROBE5 after a full scan:  leaves={} est_rows={} actual_rows={} (ratio {:.2})",
        p2.est_leaf_count,
        p2.est_row_count,
        N,
        p2.est_row_count as f64 / N as f64
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE 6: frontier overshoot in `split_table_morsels` when `target_morsels` exceeds the
/// child count of the current internal level.
#[test]
fn probe_morsel_frontier_overshoot() {
    let dir = test_dir("overshoot");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 4096,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("a", DataType::Int64, false),
                ColumnDef::new("b", DataType::VarChar, false),
            ],
        )
        .unwrap();
    // Wide rows -> few rows per leaf -> many leaves -> height 3.
    let pad = "q".repeat(1000);
    let mut i = 0i64;
    loop {
        let mut txn = db.begin_txn();
        for _ in 0..500 {
            txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                .unwrap();
            i += 1;
        }
        txn.commit().unwrap();
        let p = db
            .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
            .unwrap();
        if p.tree_height >= 3 {
            println!("PROBE6 height={} leaves={}", p.tree_height, p.est_leaf_count);
            break;
        }
        assert!(i < 60_000, "never reached height 3");
    }
    db.checkpoint().unwrap();

    for target in [8usize, 64, 512, 4096] {
        let before = db.stats().buffer_pool;
        let p = db
            .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), target)
            .unwrap();
        let after = db.stats().buffer_pool;
        println!(
            "PROBE6 target={target:5} -> morsels={:5} internal_page_fetches={:5}",
            p.morsels.len(),
            (after.hits + after.misses) - (before.hits + before.misses)
        );
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE 7: ROLLBACK of an INSERT carrying an overflow value frees that chain under
/// `smo_lock.write()`, while a chunked cursor still holds the stale leaf snapshot that
/// references it. No vacuum / GC horizon required.
#[test]
fn probe_rollback_frees_overflow_under_chunked_scan() {
    let dir = test_dir("rollback_ovf");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 512,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        scan: PaxScanConfig {
            cursor_chunk_leaves: 64,
            target_batch_size: 1,
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "ovf",
            vec![
                ColumnDef::new("v", DataType::Int64, false),
                ColumnDef::new("big", DataType::VarChar, false),
            ],
        )
        .unwrap();

    // Seed enough committed rows to span several leaves, all with overflow payloads.
    {
        let mut txn = db.begin_txn();
        let pad = "o".repeat(1500);
        for i in 0..200i64 {
            txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                .unwrap();
        }
        txn.commit().unwrap();
    }

    // An UNCOMMITTED insert whose overflow chain is referenced by the tail leaf.
    let mut writer = db.begin_owned_txn();
    writer
        .insert(
            tid,
            vec![Value::Int64(9999), Value::VarChar("w".repeat(4000))],
        )
        .unwrap();

    let mut writer = Some(writer);
    let reader = db.begin_txn();
    let res = reader.scan_arrow_streaming(
        tid,
        RowId(0)..RowId(u64::MAX),
        None,
        false,
        false,
        |_b| {
            if let Some(w) = writer.take() {
                // `undo_row` under `smo_lock.write()` -> clear_slot -> free_pages.
                w.abort().unwrap();
            }
            Ok(true)
        },
    );
    println!("PROBE7 result = {res:?}");
    assert!(
        res.is_ok(),
        "chunked scan read a rolled-back row's reclaimed overflow page: {res:?}"
    );
    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE 8: end-to-end SQL. A plain `SELECT *` concurrent with `ROLLBACK` of an insert
/// carrying an overflow value, using DEFAULT `PaxScanConfig`.
#[test]
fn probe_sql_select_fails_under_concurrent_rollback() {
    use fdb::SqlSession;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let dir = test_dir("sql_rollback");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 256,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default() // DEFAULT scan config
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    {
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE t (v BIGINT NOT NULL, big VARCHAR NOT NULL)")
            .unwrap();
        let pad = "o".repeat(1500);
        s.execute("BEGIN").unwrap();
        for i in 0..1500 {
            s.execute(&format!("INSERT INTO t VALUES ({i}, '{pad}')"))
                .unwrap();
        }
        s.execute("COMMIT").unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicUsize::new(0));
    let selects = Arc::new(AtomicUsize::new(0));
    let first_err = Arc::new(std::sync::Mutex::new(String::new()));

    std::thread::scope(|scope| {
        // Writer: repeated INSERT ... ROLLBACK of overflow rows.
        let dbw = Arc::clone(&db);
        let stopw = Arc::clone(&stop);
        scope.spawn(move || {
            let mut s = SqlSession::new(dbw);
            let pad = "w".repeat(4000);
            while !stopw.load(Ordering::Acquire) {
                s.execute("BEGIN").unwrap();
                s.execute(&format!("INSERT INTO t VALUES (99999, '{pad}')"))
                    .unwrap();
                s.execute("ROLLBACK").unwrap();
            }
        });

        // Reader: plain SELECT *.
        let dbr = Arc::clone(&db);
        let errs = Arc::clone(&errors);
        let sels = Arc::clone(&selects);
        let fe = Arc::clone(&first_err);
        let reader = scope.spawn(move || {
            let mut s = SqlSession::new(dbr);
            for _ in 0..200 {
                match s.execute("SELECT v FROM t") {
                    Ok(_) => {
                        sels.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        errs.fetch_add(1, Ordering::Relaxed);
                        let mut g = fe.lock().unwrap();
                        if g.is_empty() {
                            *g = format!("{e:?}");
                        }
                    }
                }
            }
        });
        reader.join().unwrap();
        stop.store(true, Ordering::Release);
    });

    println!(
        "PROBE8 SELECTs ok={} failed={} first_error={}",
        selects.load(Ordering::Relaxed),
        errors.load(Ordering::Relaxed),
        first_err.lock().unwrap()
    );
    assert_eq!(
        errors.load(Ordering::Relaxed),
        0,
        "plain SELECT failed under concurrent ROLLBACK"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE 9: end-to-end, DEFAULT `PaxScanConfig`: `SELECT *` concurrent with background
/// DELETE + VACUUM on a table whose rows carry overflow payloads.
#[test]
fn probe_sql_select_vs_background_vacuum_default_config() {
    use fdb::SqlSession;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let dir = test_dir("sql_vacuum");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 256,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default() // DEFAULT scan config
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("v", DataType::Int64, false),
                ColumnDef::new("big", DataType::VarChar, false),
            ],
        )
        .unwrap();
    let rids: Vec<RowId> = {
        let mut txn = db.begin_txn();
        let pad = "o".repeat(1500);
        let r = (0..4000i64)
            .map(|i| {
                txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        r
    };

    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicUsize::new(0));
    let ok = Arc::new(AtomicUsize::new(0));
    let first_err = Arc::new(std::sync::Mutex::new(String::new()));

    std::thread::scope(|scope| {
        let dbw = Arc::clone(&db);
        let stopw = Arc::clone(&stop);
        let rids_ref = &rids;
        scope.spawn(move || {
            let _ = rids_ref;
            let pad = "o".repeat(1500);
            while !stopw.load(Ordering::Acquire) {
                // Insert a fresh batch, delete it again, then vacuum: keeps reclaimable
                // overflow chains churning for the whole run.
                let mut fresh = Vec::new();
                {
                    let mut txn = dbw.begin_txn();
                    for k in 0..200i64 {
                        fresh.push(
                            txn.insert(tid, vec![Value::Int64(k), Value::VarChar(pad.clone())])
                                .unwrap(),
                        );
                    }
                    txn.commit().unwrap();
                }
                {
                    let mut txn = dbw.begin_txn();
                    for &r in &fresh {
                        let _ = txn.delete(tid, r);
                    }
                    txn.commit().unwrap();
                }
                let _ = dbw.vacuum(tid);
            }
        });

        let dbr = Arc::clone(&db);
        let errs = Arc::clone(&errors);
        let oks = Arc::clone(&ok);
        let fe = Arc::clone(&first_err);
        let mut readers = Vec::new();
        for _ in 0..6 {
        let dbr = Arc::clone(&dbr);
        let errs = Arc::clone(&errs);
        let oks = Arc::clone(&oks);
        let fe = Arc::clone(&fe);
        readers.push(scope.spawn(move || {
            let mut s = SqlSession::new(dbr);
            for _ in 0..600 {
                match s.execute("SELECT v FROM t") {
                    Ok(_) => {
                        oks.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        errs.fetch_add(1, Ordering::Relaxed);
                        let mut g = fe.lock().unwrap();
                        if g.is_empty() {
                            *g = format!("{e:?}");
                        }
                    }
                }
            }
        }));
        }
        for r in readers { r.join().unwrap(); }
        stop.store(true, Ordering::Release);
    });

    println!(
        "PROBE9 SELECTs ok={} failed={} first_error={}",
        ok.load(Ordering::Relaxed),
        errors.load(Ordering::Relaxed),
        first_err.lock().unwrap()
    );
    assert_eq!(
        errors.load(Ordering::Relaxed),
        0,
        "plain SELECT failed under concurrent DELETE+VACUUM"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE 10: DEFAULT `PaxScanConfig` — `SELECT *` vs. a tight INSERT/ROLLBACK loop of
/// overflow rows (no GC-horizon dependency: `undo_row` frees the chain unconditionally).
#[test]
fn probe_sql_default_config_rollback_race() {
    use fdb::SqlSession;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let dir = test_dir("sql_rb_race");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 512,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("v", DataType::Int64, false),
                ColumnDef::new("big", DataType::VarChar, false),
            ],
        )
        .unwrap();
    {
        let mut txn = db.begin_txn();
        let pad = "o".repeat(1500);
        for i in 0..2000i64 {
            txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                .unwrap();
        }
        txn.commit().unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicUsize::new(0));
    let ok = Arc::new(AtomicUsize::new(0));
    let first_err = Arc::new(std::sync::Mutex::new(String::new()));

    std::thread::scope(|scope| {
        for _ in 0..3 {
            let dbw = Arc::clone(&db);
            let stopw = Arc::clone(&stop);
            scope.spawn(move || {
                let pad = "w".repeat(6000);
                while !stopw.load(Ordering::Acquire) {
                    let mut txn = dbw.begin_txn();
                    let _ = txn.insert(tid, vec![Value::Int64(-1), Value::VarChar(pad.clone())]);
                    let _ = txn.abort();
                }
            });
        }
        let mut readers = Vec::new();
        for _ in 0..4 {
            let dbr = Arc::clone(&db);
            let errs = Arc::clone(&errors);
            let oks = Arc::clone(&ok);
            let fe = Arc::clone(&first_err);
            readers.push(scope.spawn(move || {
                let mut s = SqlSession::new(dbr);
                for _ in 0..1500 {
                    match s.execute("SELECT v FROM t") {
                        Ok(_) => {
                            oks.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => {
                            errs.fetch_add(1, Ordering::Relaxed);
                            let mut g = fe.lock().unwrap();
                            if g.is_empty() {
                                *g = format!("{e:?}");
                            }
                        }
                    }
                }
            }));
        }
        for r in readers {
            r.join().unwrap();
        }
        stop.store(true, Ordering::Release);
    });

    println!(
        "PROBE10 SELECTs ok={} failed={} first_error={}",
        ok.load(Ordering::Relaxed),
        errors.load(Ordering::Relaxed),
        first_err.lock().unwrap()
    );
    assert_eq!(errors.load(Ordering::Relaxed), 0);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE 11: DEFAULT `PaxScanConfig`, table > `target_batch_size` so the SQL executor's
/// per-batch callback runs *while* later leaves of the same chunk are still buffered,
/// concurrent with VACUUM freeing chains of rows deleted before every reader snapshot.
#[test]
fn probe_sql_default_config_vacuum_race_large_table() {
    use fdb::SqlSession;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let dir = test_dir("sql_vac_big");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 2048,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("v", DataType::Int64, false),
                ColumnDef::new("big", DataType::VarChar, false),
            ],
        )
        .unwrap();
    const N: i64 = 30_000;
    let rids: Vec<RowId> = {
        let mut txn = db.begin_txn();
        let pad = "o".repeat(1500);
        let r = (0..N)
            .map(|i| {
                txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        r
    };
    // Delete every other row FIRST, so the dead versions precede every reader snapshot.
    {
        let mut txn = db.begin_txn();
        for (i, &r) in rids.iter().enumerate() {
            if i % 2 == 0 {
                let _ = txn.delete(tid, r);
            }
        }
        txn.commit().unwrap();
    }
    // Advance commit_ts so the deletes fall strictly below any later GC horizon.
    for _ in 0..3 {
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(-7), Value::VarChar("z".repeat(1500))])
            .unwrap();
        txn.commit().unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicUsize::new(0));
    let ok = Arc::new(AtomicUsize::new(0));
    let first_err = Arc::new(std::sync::Mutex::new(String::new()));

    std::thread::scope(|scope| {
        let dbw = Arc::clone(&db);
        let stopw = Arc::clone(&stop);
        scope.spawn(move || {
            while !stopw.load(Ordering::Acquire) {
                let _ = dbw.vacuum(tid);
            }
        });
        let mut readers = Vec::new();
        for _ in 0..3 {
            let dbr = Arc::clone(&db);
            let errs = Arc::clone(&errors);
            let oks = Arc::clone(&ok);
            let fe = Arc::clone(&first_err);
            readers.push(scope.spawn(move || {
                let mut s = SqlSession::new(dbr);
                for _ in 0..60 {
                    match s.execute("SELECT v FROM t") {
                        Ok(_) => {
                            oks.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => {
                            errs.fetch_add(1, Ordering::Relaxed);
                            let mut g = fe.lock().unwrap();
                            if g.is_empty() {
                                *g = format!("{e:?}");
                            }
                        }
                    }
                }
            }));
        }
        for r in readers {
            r.join().unwrap();
        }
        stop.store(true, Ordering::Release);
    });

    println!(
        "PROBE11 SELECTs ok={} failed={} first_error={}",
        ok.load(Ordering::Relaxed),
        errors.load(Ordering::Relaxed),
        first_err.lock().unwrap()
    );
    assert_eq!(errors.load(Ordering::Relaxed), 0);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE 12: DEFAULT `PaxScanConfig` — realistic HTAP: continuous UPDATEs of overflow
/// rows (each fills leaves and triggers the `insert_row_under_smo_write` compaction path,
/// which frees dead versions' overflow chains) concurrent with full-table SELECTs.
#[test]
fn probe_sql_default_config_update_compaction_race() {
    use fdb::SqlSession;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let dir = test_dir("sql_upd_race");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 2048,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("v", DataType::Int64, false),
                ColumnDef::new("big", DataType::VarChar, false),
            ],
        )
        .unwrap();
    const N: i64 = 12_000;
    let rids: Vec<RowId> = {
        let mut txn = db.begin_txn();
        let pad = "o".repeat(1500);
        let r = (0..N)
            .map(|i| {
                txn.insert(tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        r
    };

    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicUsize::new(0));
    let ok = Arc::new(AtomicUsize::new(0));
    let first_err = Arc::new(std::sync::Mutex::new(String::new()));

    std::thread::scope(|scope| {
        for w in 0..2usize {
            let dbw = Arc::clone(&db);
            let stopw = Arc::clone(&stop);
            let rids_ref = &rids;
            scope.spawn(move || {
                let mut round = 0i64;
                while !stopw.load(Ordering::Acquire) {
                    let mut txn = dbw.begin_txn();
                    for k in 0..200usize {
                        let idx = (w * 200 + k + round as usize * 97) % rids_ref.len();
                        let _ = txn.update(
                            tid,
                            rids_ref[idx],
                            &[
                                (0usize, Value::Int64(round)),
                                (
                                    1usize,
                                    Value::VarChar(format!("u{round}-{}", "p".repeat(1500))),
                                ),
                            ],
                        );
                    }
                    let _ = txn.commit();
                    round += 1;
                }
            });
        }
        let mut readers = Vec::new();
        for _ in 0..3 {
            let dbr = Arc::clone(&db);
            let errs = Arc::clone(&errors);
            let oks = Arc::clone(&ok);
            let fe = Arc::clone(&first_err);
            readers.push(scope.spawn(move || {
                let mut s = SqlSession::new(dbr);
                for _ in 0..40 {
                    match s.execute("SELECT v FROM t") {
                        Ok(_) => {
                            oks.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => {
                            errs.fetch_add(1, Ordering::Relaxed);
                            let mut g = fe.lock().unwrap();
                            if g.is_empty() {
                                *g = format!("{e:?}");
                            }
                        }
                    }
                }
            }));
        }
        for r in readers {
            r.join().unwrap();
        }
        stop.store(true, Ordering::Release);
    });

    println!(
        "PROBE12 SELECTs ok={} failed={} first_error={}",
        ok.load(Ordering::Relaxed),
        errors.load(Ordering::Relaxed),
        first_err.lock().unwrap()
    );
    assert_eq!(errors.load(Ordering::Relaxed), 0);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
