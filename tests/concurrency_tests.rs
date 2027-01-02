//! Multi-threaded HTAP stress test:
//! 4 OLTP writer threads (inserts, updates, deletes, splits) +
//! 2 wait-free Arrow OLAP scanner threads +
//! 1 maintenance thread (periodic vacuum & checkpoint) +
//! live DBSP Group-By Materialized View equivalence check at the end!

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use fdb::{
    ColumnDef, DataType, Database, DbConfig, OrdValue, RowId, RowTuple, Value, ViewRefreshMode,
    aggregate_i64_batches,
};

fn test_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn concurrent_htap_oltp_writers_arrow_scans_and_dbsp_view() {
    let dir = test_dir("concurrency_htap");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 128,
        avg_varlen_budget: 24,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());

    let tid = db
        .create_table(
            "orders",
            vec![
                ColumnDef::new("bucket", DataType::Int32, false),
                ColumnDef::new("amount", DataType::Int64, false),
                ColumnDef::new("tag", DataType::VarChar, false),
            ],
        )
        .unwrap();

    // Live DBSP Group-By View maintained across all concurrent threads!
    let view = db
        .create_materialized_view(
            "bucket_totals",
            "SELECT bucket, COUNT(*), SUM(amount) FROM orders GROUP BY bucket",
            ViewRefreshMode::Sync,
        )
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let scans_completed = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();

    // 4 concurrent OLTP writer threads inserting, updating, and deleting their own rows
    for w in 0..4usize {
        let db_c = Arc::clone(&db);
        handles.push(thread::spawn(move || {
            let mut my_rids = Vec::new();
            for i in 0..120i64 {
                let mut txn = db_c.begin_txn();
                let tag = if i % 4 == 0 {
                    format!("worker-{w}-order-payload-{i:04}-{}", "x".repeat(2200))
                } else {
                    format!("worker-{w}-order-payload-{i:04}")
                };
                let rid = txn
                    .insert(
                        tid,
                        vec![
                            Value::Int32((i % 8) as i32),
                            Value::Int64(10 + (w as i64) + i),
                            Value::VarChar(tag),
                        ],
                    )
                    .unwrap();
                // Occasionally update a previous row from this worker
                if let Some(&prev_rid) = my_rids.last()
                    && i % 3 == 0
                {
                    let _ = txn.update(tid, prev_rid, &[(1, Value::Int64(500 + i))]);
                }
                // Occasionally delete an older row
                if my_rids.len() >= 10 && i % 5 == 0 {
                    let old_rid = my_rids.swap_remove(0);
                    let _ = txn.delete(tid, old_rid);
                }
                // Occasionally abort a transaction
                if i % 17 == 0 {
                    txn.abort().unwrap();
                } else {
                    txn.commit().unwrap();
                    my_rids.push(rid);
                }
            }
        }));
    }

    // 2 concurrent wait-free Arrow OLAP scanner threads running continuously while writers mutate!
    for _ in 0..2 {
        let db_c = Arc::clone(&db);
        let stop_c = Arc::clone(&stop);
        let scans_c = Arc::clone(&scans_completed);
        handles.push(thread::spawn(move || {
            while !stop_c.load(Ordering::Relaxed) {
                let txn = db_c.begin_txn();
                let batches = txn.scan_all_arrow(tid, None).unwrap();
                let _agg = aggregate_i64_batches(&batches, 1, None).unwrap();
                scans_c.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    // Wait for writers to finish, then stop scanners
    for h in handles.drain(0..4) {
        h.join().unwrap();
    }
    // Run vacuum + checkpoint while scanners are still active to stress concurrency!
    let _ = db.vacuum(tid).unwrap();
    db.checkpoint().unwrap();

    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }

    assert!(scans_completed.load(Ordering::Relaxed) > 0);

    // Verify Fundamental DBSP Theorem: live concurrent view == exact full snapshot recomputation!
    let mut expected: BTreeMap<RowTuple, (i64, i64)> = BTreeMap::new();
    let snap_txn = db.begin_txn();
    for b in snap_txn.scan_all_arrow(tid, None).unwrap() {
        let batch = fdb::ArrowZSetBatch::from_unweighted(b.into_record_batch());
        let z = batch.to_zset().unwrap();
        for (row, w) in z.iter() {
            let key = vec![row[0].clone()];
            if let Value::Int64(amt) = row[1].0 {
                let entry = expected.entry(key).or_insert((0, 0));
                entry.0 += w;
                entry.1 += amt * w;
            }
        }
    }
    drop(snap_txn);
    let expected_aggs: BTreeMap<RowTuple, (i64, i64)> = expected
        .into_iter()
        .filter(|(_, (cnt, _))| *cnt > 0)
        .collect();
    let actual_aggs: BTreeMap<RowTuple, (i64, i64)> = view
        .materialize_rows()
        .unwrap()
        .into_iter()
        .map(|row| {
            let key = vec![OrdValue(row[0].clone())];
            let Value::Int64(cnt) = row[1] else {
                panic!("expected Int64 count, got {:?}", row[1]);
            };
            let Value::Int64(sum) = row[2] else {
                panic!("expected Int64 sum, got {:?}", row[2]);
            };
            (key, (cnt, sum))
        })
        .collect();

    assert_eq!(
        actual_aggs, expected_aggs,
        "DBSP live view diverged from exact snapshot recomputation under concurrency!"
    );

    // Reopen database after checkpoint and confirm identical row count & sums
    let expected_total_rows: i64 = expected_aggs.values().map(|&(cnt, _)| cnt).sum();
    drop(view);
    drop(db);

    let db2 = Database::open(&dir, cfg).unwrap();
    let txn = db2.begin_txn();
    let batches = txn
        .scan_arrow(tid, RowId(0)..RowId(u64::MAX), Some(&[1]), false)
        .unwrap();
    let agg = aggregate_i64_batches(&batches, 0, None).unwrap();
    assert_eq!(agg.count as i64, expected_total_rows);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_reader_keeps_all_snapshot_rows_during_leaf_splits() {
    let dir = test_dir("scan_splits");
    let db = Database::open(
        &dir,
        DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();
    let tid = db
        .create_table(
            "events",
            vec![ColumnDef::new("value", DataType::Int64, false)],
        )
        .unwrap();
    let mut seed = db.begin_txn();
    for value in 0..180 {
        seed.insert(tid, vec![Value::Int64(value)]).unwrap();
    }
    seed.commit().unwrap();
    let reader = db.begin_txn();
    let start = std::sync::Barrier::new(2);
    thread::scope(|scope| {
        let writer = scope.spawn(|| {
            start.wait();
            for batch in 0..12 {
                let mut txn = db.begin_txn();
                for value in 0..80 {
                    txn.insert(tid, vec![Value::Int64(180 + batch * 80 + value)])
                        .unwrap();
                }
                txn.commit().unwrap();
            }
        });
        start.wait();
        for _ in 0..40 {
            let batches = reader.scan_all_arrow(tid, Some(&[0])).unwrap();
            let summary = aggregate_i64_batches(&batches, 0, None).unwrap();
            assert_eq!(summary.count, 180);
            assert_eq!(summary.sum_i64, (0..180).sum());
        }
        writer.join().unwrap();
    });
    drop(reader);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn concurrent_unique_index_contention_and_indexed_htap() {
    use fdb::{Error, SqlResult, SqlSession};

    let dir = test_dir("unique_contention");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    {
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute(
            "CREATE TABLE accounts (
                id BIGINT PRIMARY KEY,
                owner VARCHAR NOT NULL,
                balance BIGINT NOT NULL
            )",
        )
        .unwrap();
        s.execute("CREATE INDEX idx_accounts_owner ON accounts (owner)")
            .unwrap();
    }

    let key_space = 150i64;
    let total_inserted = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let start = Arc::new(std::sync::Barrier::new(6));

    let mut handles = Vec::new();
    // 4 concurrent writers racing on the exact same 150 primary keys!
    for worker in 0..4usize {
        let db = Arc::clone(&db);
        let total = Arc::clone(&total_inserted);
        let start = Arc::clone(&start);
        handles.push(thread::spawn(move || {
            let mut session = SqlSession::new(db);
            start.wait();
            for step in 0..key_space {
                // Distinct traversal order per worker maximizes key collisions
                let id = (step + (worker as i64) * 37) % key_space;
                let sql = format!(
                    "INSERT INTO accounts VALUES ({id}, 'owner_{}', 100)",
                    id % 10
                );
                match session.execute(&sql) {
                    Ok(_) => {
                        total.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(Error::UniqueViolation { .. } | Error::WriteConflict { .. }) => {}
                    Err(other) => panic!("unexpected error on worker {worker}: {other}"),
                }
            }
        }));
    }

    // 2 concurrent readers running IndexScan queries while writers hammer unique index splits
    for _ in 0..2 {
        let db = Arc::clone(&db);
        let done = Arc::clone(&done);
        let start = Arc::clone(&start);
        handles.push(thread::spawn(move || {
            let mut session = SqlSession::new(db);
            start.wait();
            while !done.load(Ordering::Acquire) {
                let res = session
                    .execute("SELECT id, balance FROM accounts WHERE owner = 'owner_3'")
                    .unwrap();
                if let SqlResult::Query { rows, .. } = res {
                    for row in rows {
                        assert_eq!(row[1], Value::Int64(100));
                    }
                }
            }
        }));
    }

    for h in handles.drain(..4) {
        h.join().unwrap();
    }
    done.store(true, Ordering::Release);
    for h in handles {
        h.join().unwrap();
    }

    // Every single key in 0..key_space must have been inserted EXACTLY ONCE!
    assert_eq!(total_inserted.load(Ordering::Relaxed), key_space as usize);

    {
        let mut s = SqlSession::new(Arc::clone(&db));
        let SqlResult::Query { rows, .. } = s
            .execute("SELECT COUNT(*), COUNT(DISTINCT id) FROM accounts")
            .unwrap()
        else {
            unreachable!();
        };
        assert_eq!(rows[0][0], Value::Int64(key_space));
        assert_eq!(rows[0][1], Value::Int64(key_space));
        s.execute("VACUUM accounts").unwrap();
        s.execute("CHECKPOINT").unwrap();
    }
    drop(db);

    // Reopen and verify every key via IndexScan
    let reopened = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut s = SqlSession::new(reopened);
    for id in 0..key_space {
        let SqlResult::Query { rows, .. } = s
            .execute(&format!("SELECT balance FROM accounts WHERE id = {id}"))
            .unwrap()
        else {
            unreachable!();
        };
        assert_eq!(rows, vec![vec![Value::Int64(100)]]);
    }
    drop(s);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn checkpoint_and_concurrent_commits_survive_reopen() {
    let dir = test_dir("checkpoint_commits");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 4,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let tid = db
        .create_table(
            "events",
            vec![ColumnDef::new("value", DataType::Int64, false)],
        )
        .unwrap();
    let start = std::sync::Barrier::new(2);
    let rids = thread::scope(|scope| {
        let writer = scope.spawn(|| {
            start.wait();
            let mut rids = Vec::new();
            for value in 0..64 {
                let mut txn = db.begin_txn();
                rids.push(txn.insert(tid, vec![Value::Int64(value)]).unwrap());
                txn.commit().unwrap();
            }
            rids
        });
        start.wait();
        for _ in 0..16 {
            db.checkpoint().unwrap();
        }
        writer.join().unwrap()
    });
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    let reader = reopened.begin_txn();
    for (value, rid) in rids.into_iter().enumerate() {
        assert_eq!(
            reader.get(tid, rid).unwrap().unwrap().values,
            vec![Value::Int64(value as i64)]
        );
    }
    drop(reader);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn active_reader_blocks_drop_and_retained_batch_survives_page_reuse() {
    use arrow_array::StringViewArray;

    let dir = test_dir("active_reader_blocks_drop");
    let cfg = DbConfig {
        page_size: 8192,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let schema = vec![ColumnDef::new("memo", DataType::VarChar, false)];
    let old = db.create_table("old", schema.clone()).unwrap();
    let payload = "old owner".repeat(1000);
    let mut writer = db.begin_txn();
    writer
        .insert(old, vec![Value::VarChar(payload.clone())])
        .unwrap();
    writer.commit().unwrap();
    let allocated = db.stats().total_pages_allocated;

    let retained_batch = thread::scope(|scope| {
        let (ready, wait_until_read) = std::sync::mpsc::channel();
        let (finish, wait_until_drop_attempted) = std::sync::mpsc::channel();
        let db = &db;
        let reader = scope.spawn(move || {
            let txn = db.begin_owned_txn();
            let batches = txn.scan_all_arrow(old, None).unwrap();
            ready.send(()).unwrap();
            wait_until_drop_attempted.recv().unwrap();
            // Even though `old` was dropped while `txn` is open, its physical overflow pages are
            // deferred and remain untouched while `txn` is still active.
            let batch = batches[0].filter_visible().unwrap();
            txn.finish_readonly().unwrap();
            batch
        });
        wait_until_read.recv().unwrap();
        // FI-27: read-only snapshot allows deferred DROP TABLE without freeing pages yet.
        db.drop_table("old").unwrap();
        assert!(!db.table_exists("old"));
        assert_eq!(db.stats().size.free_data_bytes, 0);
        finish.send(()).unwrap();
        reader.join().unwrap()
    });

    // Once the pre-drop reader finishes, checkpoint reclaims `old`'s deferred pages so
    // `replacement` reuses them without growing `data.pax`.
    db.checkpoint().unwrap();
    let replacement = db.create_table("replacement", schema).unwrap();
    let new_payload = "new owner".repeat(1000);
    let mut writer = db.begin_txn();
    let rid = writer
        .insert(replacement, vec![Value::VarChar(new_payload.clone())])
        .unwrap();
    writer.commit().unwrap();
    assert_eq!(db.stats().total_pages_allocated, allocated);

    // An active writer on `replacement` still blocks `drop_table` with `TransactionsActive`.
    let mut active_writer = db.begin_owned_txn();
    active_writer
        .insert(replacement, vec![Value::VarChar("writer".into())])
        .unwrap();
    let blocked = db.drop_table("replacement");
    assert!(
        matches!(blocked, Err(fdb::Error::TransactionsActive(action)) if action == "drop table 'replacement'")
    );
    active_writer.abort().unwrap();

    let column = retained_batch
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(column.value(0), payload);
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    let reader = reopened.begin_txn();
    assert!(!reopened.table_exists("old"));
    assert_eq!(
        reader.get(replacement, rid).unwrap().unwrap().values,
        vec![Value::VarChar(new_payload)]
    );
    reader.abort().unwrap();
    reopened.checkpoint().unwrap();
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F1 / T1: indexed key updates running *concurrently* with secondary index vacuum.
///
/// Each writer walks its own row's key through a short cycle, so every value it uses is
/// repeatedly abandoned and revived while the maintenance thread is deciding which entries are
/// dead and pruning them. At the end — and again after checkpoint and reopen — every live row
/// must still have an index candidate, and a UNIQUE index must still reject duplicates.
///
/// This is the scheduler-dependent half of the F1 coverage: it fails reliably on an unfixed
/// debug build but not on an unfixed release build, where a vacuum pass over a handful of
/// entries is far too short to be interrupted. The authoritative deterministic regression is
/// `db::tests::vacuum_cannot_prune_an_index_entry_a_writer_revived`, which drives the exact
/// decision-and-prune window through an internal hook.
#[test]
fn concurrent_indexed_key_updates_and_vacuum_preserve_every_candidate() {
    use fdb::Error;

    let dir = test_dir("indexed_vacuum_race");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let tid = db
        .create_table(
            "items",
            vec![
                ColumnDef::new("uk", DataType::Int64, false),
                ColumnDef::new("tag", DataType::Int64, false),
            ],
        )
        .unwrap();
    // One UNIQUE and one non-unique index: non-unique writers never take `unique_lock`, so
    // they are the case a unique-only exclusion would miss.
    let unique_idx = db.create_index("items_uk", tid, vec![0], true).unwrap();
    let tag_idx = db.create_index("items_tag", tid, vec![1], false).unwrap();

    const WRITERS: i64 = 4;
    const CYCLE: i64 = 3;
    const ROUNDS: usize = 2_000;

    let rows: Vec<RowId> = {
        let mut txn = db.begin_txn();
        let rows = (0..WRITERS)
            .map(|w| {
                txn.insert(tid, vec![Value::Int64(w * CYCLE), Value::Int64(w)])
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        rows
    };

    let stop = Arc::new(AtomicBool::new(false));
    let vacuum_passes = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();

    for (w, &row_id) in rows.iter().enumerate() {
        let db = Arc::clone(&db);
        handles.push(thread::spawn(move || {
            let base = w as i64 * CYCLE;
            for round in 0..ROUNDS {
                // Walk the key around a per-writer cycle: every value is left stale by one
                // update and revived a couple of updates later.
                let uk = base + (round as i64 % CYCLE);
                let tag = w as i64 + (round as i64 % CYCLE) * WRITERS;
                let mut txn = db.begin_txn();
                match txn.update(
                    tid,
                    row_id,
                    &[(0, Value::Int64(uk)), (1, Value::Int64(tag))],
                ) {
                    Ok(_) => {
                        txn.commit().unwrap();
                    }
                    Err(Error::WriteConflict { .. }) | Err(Error::UniqueViolation { .. }) => {
                        txn.abort().unwrap();
                    }
                    Err(other) => panic!("unexpected writer error: {other:?}"),
                }
            }
        }));
    }

    {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let vacuum_passes = Arc::clone(&vacuum_passes);
        handles.push(thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                db.vacuum(tid).unwrap();
                vacuum_passes.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    for handle in handles.drain(..WRITERS as usize) {
        handle.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for handle in handles {
        handle.join().unwrap();
    }
    assert!(
        vacuum_passes.load(Ordering::Relaxed) > 0,
        "the maintenance thread never completed a vacuum pass"
    );

    let check = |db: &Database| {
        let txn = db.begin_txn();
        for &row_id in &rows {
            let row = txn.get(tid, row_id).unwrap().unwrap();
            let uk = row.values[0].clone();
            let tag = row.values[1].clone();
            assert!(
                txn.index_get(unique_idx, std::slice::from_ref(&uk))
                    .unwrap()
                    .contains(&row_id),
                "unique index lost the candidate for live row {row_id:?} key {uk:?}"
            );
            assert!(
                txn.index_get(tag_idx, std::slice::from_ref(&tag))
                    .unwrap()
                    .contains(&row_id),
                "non-unique index lost the candidate for live row {row_id:?} tag {tag:?}"
            );
        }
        drop(txn);

        // Every live unique key must still be rejected as a duplicate.
        let keys: Vec<Value> = {
            let txn = db.begin_txn();
            let keys = rows
                .iter()
                .map(|&row_id| txn.get(tid, row_id).unwrap().unwrap().values[0].clone())
                .collect();
            drop(txn);
            keys
        };
        for key in keys {
            let mut txn = db.begin_txn();
            let duplicate = txn.insert(tid, vec![key.clone(), Value::Int64(-1)]);
            assert!(
                matches!(duplicate, Err(Error::UniqueViolation { .. })),
                "UNIQUE validation accepted a duplicate of live key {key:?}: {duplicate:?}"
            );
            txn.abort().unwrap();
        }
    };

    check(&db);
    db.checkpoint().unwrap();
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    check(&reopened);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn continuous_chunked_scans_and_parallel_morsels_do_not_starve_splits_or_miss_rows() {
    use std::collections::HashSet;
    use std::time::Duration;

    use arrow_array::{Int64Array, UInt64Array};
    use fdb::ExecutionConfig;

    let dir = test_dir("phase1_chunked_scans_splits");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 128,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        exec: ExecutionConfig {
            cursor_chunk_leaves: 2,
            target_batch_size: 256,
            ..ExecutionConfig::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "events",
            vec![
                ColumnDef::new("val", DataType::Int64, false),
                ColumnDef::new("payload", DataType::VarChar, false),
            ],
        )
        .unwrap();

    // Seed 1,000 initial rows spanning multiple 8 KiB leaves.
    const SEED_ROWS: i64 = 1_000;
    {
        let mut txn = db.begin_txn();
        for i in 0..SEED_ROWS {
            txn.insert(
                tid,
                vec![
                    Value::Int64(i),
                    Value::VarChar(format!("seed-payload-{i:04}-{}", "a".repeat(80))),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }
    let expected_sum: i64 = (0..SEED_ROWS).sum();
    let initial_leaves = db
        .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
        .unwrap()
        .est_leaf_count;
    assert!(initial_leaves >= 8);

    // Hold a single Snapshot across heavy concurrent splits and continuously verify both
    // chunked streaming scans and parallel internal-node morsel scans!
    let pinned_reader = Arc::new(db.begin_owned_txn());
    let writers_done = Arc::new(AtomicBool::new(false));
    let stream_scans = Arc::new(AtomicUsize::new(0));
    let morsel_scans = Arc::new(AtomicUsize::new(0));
    let start = Arc::new(std::sync::Barrier::new(5));

    thread::scope(|scope| {
        // 2 heavy OLTP writer threads continuously inserting wide rows to force dozens of splits.
        let mut writer_handles = Vec::new();
        for w in 0..2usize {
            let db = Arc::clone(&db);
            let start = Arc::clone(&start);
            writer_handles.push(scope.spawn(move || {
                start.wait();
                let pad = "w".repeat(180);
                for batch in 0..30i64 {
                    let mut txn = db.begin_txn();
                    for j in 0..40i64 {
                        let v = 10_000 + (w as i64) * 10_000 + batch * 40 + j;
                        txn.insert(tid, vec![Value::Int64(v), Value::VarChar(pad.clone())])
                            .unwrap();
                    }
                    txn.commit().unwrap();
                }
            }));
        }

        // 2 continuous streaming scan threads with deliberate per-batch callback delay:
        // if `smo_lock.read()` were held across the scan or callback, writers would starve!
        for _ in 0..2 {
            let reader = Arc::clone(&pinned_reader);
            let done = Arc::clone(&writers_done);
            let scans = Arc::clone(&stream_scans);
            let start = Arc::clone(&start);
            scope.spawn(move || {
                start.wait();
                while !done.load(Ordering::Acquire) || scans.load(Ordering::Relaxed) < 4 {
                    let mut count = 0i64;
                    let mut sum = 0i64;
                    let mut seen_rids = HashSet::with_capacity(SEED_ROWS as usize);
                    reader
                        .scan_arrow_streaming(
                            tid,
                            RowId(0)..RowId(u64::MAX),
                            Some(&[0]),
                            true,
                            |batch| {
                                // Simulate downstream work while `smo_lock` is released.
                                thread::sleep(Duration::from_micros(200));
                                let rb = batch.batch();
                                let rids =
                                    rb.column(0).as_any().downcast_ref::<UInt64Array>().unwrap();
                                let vals =
                                    rb.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                                for i in 0..rb.num_rows() {
                                    assert!(
                                        seen_rids.insert(rids.value(i)),
                                        "duplicate RowId {} across chunked cursor splits",
                                        rids.value(i)
                                    );
                                    count += 1;
                                    sum += vals.value(i);
                                }
                                Ok(true)
                            },
                        )
                        .unwrap();
                    assert_eq!(
                        count, SEED_ROWS,
                        "missing/extra rows across concurrent splits"
                    );
                    assert_eq!(sum, expected_sum, "sum mismatch across concurrent splits");
                    scans.fetch_add(1, Ordering::Relaxed);
                }
            });
        }

        // 1 parallel morsel coordinator thread splitting the table into 4 disjoint morsels
        // and scanning all 4 morsels in parallel under the same snapshot while splits happen.
        {
            let db = Arc::clone(&db);
            let reader = Arc::clone(&pinned_reader);
            let done = Arc::clone(&writers_done);
            let scans = Arc::clone(&morsel_scans);
            let start = Arc::clone(&start);
            scope.spawn(move || {
                start.wait();
                while !done.load(Ordering::Acquire) || scans.load(Ordering::Relaxed) < 4 {
                    let plan = db
                        .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 4)
                        .unwrap();
                    assert!(!plan.morsels.is_empty());
                    let per_morsel: Vec<(Vec<u64>, i64)> = thread::scope(|inner| {
                        let workers: Vec<_> = plan
                            .morsels
                            .into_iter()
                            .map(|morsel| {
                                let reader = Arc::clone(&reader);
                                inner.spawn(move || {
                                    let batches =
                                        reader.scan_arrow(tid, morsel, Some(&[0]), true).unwrap();
                                    let mut rids = Vec::new();
                                    let mut sum = 0i64;
                                    for b in batches {
                                        let rb = b.batch();
                                        let rid_arr = rb
                                            .column(0)
                                            .as_any()
                                            .downcast_ref::<UInt64Array>()
                                            .unwrap();
                                        let val_arr = rb
                                            .column(1)
                                            .as_any()
                                            .downcast_ref::<Int64Array>()
                                            .unwrap();
                                        for i in 0..rb.num_rows() {
                                            rids.push(rid_arr.value(i));
                                            sum += val_arr.value(i);
                                        }
                                    }
                                    (rids, sum)
                                })
                            })
                            .collect();
                        workers.into_iter().map(|h| h.join().unwrap()).collect()
                    });

                    let mut seen = HashSet::with_capacity(SEED_ROWS as usize);
                    let mut total_sum = 0i64;
                    for (rids, sum) in per_morsel {
                        for rid in rids {
                            assert!(
                                seen.insert(rid),
                                "duplicate RowId {rid} across parallel morsels"
                            );
                        }
                        total_sum += sum;
                    }
                    assert_eq!(seen.len() as i64, SEED_ROWS);
                    assert_eq!(total_sum, expected_sum);
                    scans.fetch_add(1, Ordering::Relaxed);
                }
            });
        }

        for h in writer_handles {
            h.join().unwrap();
        }
        writers_done.store(true, Ordering::Release);
    });

    let final_leaves = db
        .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
        .unwrap()
        .est_leaf_count;
    assert!(
        final_leaves > initial_leaves + 20,
        "writers must complete many leaf splits without starvation (initial={initial_leaves}, final={final_leaves})"
    );
    assert!(stream_scans.load(Ordering::Relaxed) >= 4);
    assert!(morsel_scans.load(Ordering::Relaxed) >= 4);

    Arc::try_unwrap(pinned_reader)
        .ok()
        .unwrap()
        .finish_readonly()
        .unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_bulk_scans_preserve_oltp_buffer_pool_hit_rate() {
    let dir = test_dir("phase1_bulk_scan_hit_rate");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        avg_varlen_budget: 64,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let hot_tid = db
        .create_table(
            "hot_oltp",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("pad", DataType::VarChar, false),
            ],
        )
        .unwrap();
    let cold_tid = db
        .create_table(
            "cold_olap",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("pad", DataType::VarChar, false),
            ],
        )
        .unwrap();

    // Populate hot OLTP table (~12 leaves, well within 87.5% of the 64-page pool).
    let hot_rids: Vec<RowId> = {
        let mut txn = db.begin_txn();
        let pad = "h".repeat(800);
        let rids = (0..70i64)
            .map(|i| {
                txn.insert(hot_tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        rids
    };

    // Populate cold OLAP table (~180+ leaves, ~3x the entire 64-page buffer pool).
    // Keep string length <= overflow_threshold(8192) so rows fill leaf pages directly.
    {
        let mut txn = db.begin_txn();
        let pad = "c".repeat(900);
        for i in 0..1200i64 {
            txn.insert(cold_tid, vec![Value::Int64(i), Value::VarChar(pad.clone())])
                .unwrap();
        }
        txn.commit().unwrap();
    }
    db.checkpoint().unwrap();
    let cold_leaves = db
        .split_table_morsels(cold_tid, RowId(0)..RowId(u64::MAX), 1)
        .unwrap()
        .est_leaf_count;
    assert!(
        cold_leaves >= 150,
        "expected >= 150 cold leaves, got {cold_leaves}"
    );

    // Warm the entire hot OLTP working set.
    {
        let txn = db.begin_txn();
        for &rid in &hot_rids {
            assert!(txn.get(hot_tid, rid).unwrap().is_some());
        }
    }

    // Run 3 full-table cold OLAP scans concurrently with continuous OLTP point reads.
    let stop = Arc::new(AtomicBool::new(false));
    let oltp_reads = Arc::new(AtomicUsize::new(0));
    thread::scope(|scope| {
        let db_oltp = Arc::clone(&db);
        let stop_c = Arc::clone(&stop);
        let reads_c = Arc::clone(&oltp_reads);
        let hot_rids_ref = &hot_rids;
        let oltp = scope.spawn(move || {
            let mut idx = 0usize;
            while !stop_c.load(Ordering::Acquire) {
                let txn = db_oltp.begin_txn();
                for _ in 0..16 {
                    let rid = hot_rids_ref[idx % hot_rids_ref.len()];
                    assert!(txn.get(hot_tid, rid).unwrap().is_some());
                    idx += 1;
                    reads_c.fetch_add(1, Ordering::Relaxed);
                }
            }
        });

        for _ in 0..3 {
            let txn = db.begin_txn();
            let batches = txn.scan_all_arrow(cold_tid, Some(&[0])).unwrap();
            let rows: usize = batches.iter().map(|b| b.visible_count()).sum();
            assert_eq!(rows, 1200);
        }
        stop.store(true, Ordering::Release);
        oltp.join().unwrap();
    });
    assert!(oltp_reads.load(Ordering::Relaxed) > 0);

    // Immediately sweep the hot OLTP table after the cold bulk scans and assert >= 95% hit rate.
    let before = db.stats().buffer_pool;
    {
        let txn = db.begin_txn();
        for &rid in &hot_rids {
            assert!(txn.get(hot_tid, rid).unwrap().is_some());
        }
    }
    let after = db.stats().buffer_pool;
    let delta_hits = after.hits - before.hits;
    let delta_misses = after.misses - before.misses;
    let total = delta_hits + delta_misses;
    assert!(total > 0);
    let hit_rate = (delta_hits as f64) / (total as f64);
    assert!(
        hit_rate >= 0.95,
        "BulkScan thrashed hot OLTP cache: hits={delta_hits}, misses={delta_misses}, hit_rate={hit_rate:.3}"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// V5 (V3 leaf predicates): parallel SQL scans whose single column predicate
/// is bound inside the leaf cursor run while a writer splits leaves, rewrites
/// overflow payloads and deletes rows. Every result must be one committed
/// snapshot. The matching rows conserve their count and sum, and each payload
/// encodes the id and value of the same row version.
#[test]
fn leaf_predicate_sql_scans_see_one_snapshot_during_splits_and_payload_rewrites() {
    use fdb::{ExecutionConfig, SqlResult, SqlSession};
    let dir = test_dir("leaf_predicate_splits");
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                page_size: 8192,
                buffer_pool_pages: 96,
                sync_on_commit: false,
                exec: ExecutionConfig {
                    worker_threads: 4,
                    cursor_chunk_leaves: 2,
                    target_batch_size: 64,
                    ..ExecutionConfig::default()
                },
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("grp", DataType::Int64, false),
                ColumnDef::new("v", DataType::Int64, false),
                ColumnDef::new("payload", DataType::VarChar, false),
            ],
        )
        .unwrap();
    // Inline, short out-of-line and overflow-sized payloads.
    let payload = |id: i64, v: i64, len: usize| format!("{id}:{v}:{}", "x".repeat(len));
    let width = |id: i64, round: i64| [8, 300, 9_000][((id + round) % 3) as usize];
    const MATCHING: i64 = 120;
    let mut rids = Vec::new();
    {
        let mut txn = db.begin_txn();
        for id in 0..2 * MATCHING {
            let grp = id % 2;
            rids.push(
                txn.insert(
                    tid,
                    vec![
                        Value::Int64(id),
                        Value::Int64(grp),
                        Value::Int64(id),
                        Value::VarChar(payload(id, id, width(id, 0))),
                    ],
                )
                .unwrap(),
            );
        }
        txn.commit().unwrap();
    }
    let expected_sum: i64 = (0..2 * MATCHING).filter(|id| id % 2 == 1).sum();
    let leaves = || {
        db.split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
            .unwrap()
            .est_leaf_count
    };
    let leaves_before = leaves();
    let check = |rows: Vec<Vec<Value>>| {
        assert_eq!(rows.len() as i64, MATCHING, "matching row count changed");
        let mut sum = 0;
        for r in rows {
            let (Value::Int64(id), Value::Int64(v), Value::VarChar(p)) = (&r[0], &r[1], &r[2])
            else {
                panic!("unexpected row {r:?}")
            };
            assert_eq!(id % 2, 1, "predicate admitted id {id}");
            let prefix = format!("{id}:{v}:");
            assert!(
                p.starts_with(&prefix),
                "payload of {id} is from another version"
            );
            assert!(p[prefix.len()..].bytes().all(|b| b == b'x'));
            sum += v;
        }
        assert_eq!(sum, expected_sum, "sum not conserved");
    };
    let stop = AtomicBool::new(false);
    let scans = AtomicUsize::new(0);
    thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut seed = 0xC0FFEEu64;
            let mut rand = |n: u64| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed % n
            };
            let mut values: Vec<i64> = (0..2 * MATCHING).collect();
            let mut next = 2 * MATCHING;
            let mut extra = Vec::new();
            for round in 1..=60i64 {
                let mut txn = db.begin_txn();
                // Move value between two matching rows and resize both payloads.
                let a = 2 * rand(MATCHING as u64) as usize + 1;
                let b = 2 * rand(MATCHING as u64) as usize + 1;
                if a != b {
                    let k = rand(1_000) as i64 - 500;
                    for (i, delta) in [(a, k), (b, -k)] {
                        values[i] += delta;
                        let p = payload(i as i64, values[i], width(i as i64, round));
                        assert!(
                            txn.update(
                                tid,
                                rids[i],
                                &[(2, Value::Int64(values[i])), (3, Value::VarChar(p))]
                            )
                            .unwrap()
                        );
                    }
                }
                // Grow non-matching rows in place to split leaves mid-table.
                for _ in 0..4 {
                    let i = 2 * rand(MATCHING as u64) as usize;
                    let p = payload(i as i64, values[i], 9_000);
                    txn.update(tid, rids[i], &[(3, Value::VarChar(p))]).unwrap();
                }
                // Append and retract non-matching rows.
                for _ in 0..6 {
                    let id = next;
                    next += 1;
                    let row = vec![
                        Value::Int64(id),
                        Value::Int64(0),
                        Value::Int64(id),
                        Value::VarChar(payload(id, id, width(id, round))),
                    ];
                    extra.push(txn.insert(tid, row).unwrap());
                }
                if extra.len() > 12 {
                    let rid = extra.swap_remove(rand(extra.len() as u64) as usize);
                    assert!(txn.delete(tid, rid).unwrap());
                }
                txn.commit().unwrap();
            }
            stop.store(true, Ordering::Release);
        });
        for _ in 0..2 {
            scope.spawn(|| {
                let mut s = SqlSession::new(Arc::clone(&db));
                loop {
                    let done = stop.load(Ordering::Acquire);
                    match s
                        .execute("SELECT id, v, payload FROM t WHERE grp = 1")
                        .unwrap()
                    {
                        SqlResult::Query { rows, .. } => check(rows),
                        other => panic!("expected rows, got {other:?}"),
                    }
                    scans.fetch_add(1, Ordering::Relaxed);
                    if done {
                        break;
                    }
                }
            });
        }
        writer.join().unwrap();
    });
    assert!(scans.load(Ordering::Relaxed) >= 2);
    let leaves_after = leaves();
    eprintln!(
        "leaf predicate splits: {leaves_before} -> {leaves_after} leaves, {} scans",
        scans.load(Ordering::Relaxed)
    );
    assert!(
        leaves_after > leaves_before,
        "the writer never split a leaf"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

fn view_zset(view: &fdb::MaterializedView) -> fdb::ZSet<RowTuple> {
    use fdb::dbsp::AbelianGroup;
    let cancel = AtomicBool::new(false);
    let snap = view.snapshot_output().unwrap();
    let mut iter = snap.scan_all(&cancel).unwrap();
    let mut out = fdb::ZSet::new();
    while let Some((eb, _)) = iter.next_batch().unwrap() {
        let az = fdb::ArrowZSetBatch::new(eb.batch, eb.weights.unwrap()).unwrap();
        out.add_assign(&az.to_zset().unwrap());
    }
    out
}

fn sql_oracle_zset(db: &Arc<Database>, sql: &str) -> fdb::ZSet<RowTuple> {
    let mut session = fdb::SqlSession::new(Arc::clone(db));
    let fdb::SqlResult::Query { rows, .. } = session.execute(sql).unwrap() else {
        panic!("oracle query returned no rows");
    };
    let mut out = fdb::ZSet::new();
    for row in rows {
        out.insert(row.into_iter().map(OrdValue).collect::<RowTuple>(), 1);
    }
    out
}

/// A4 off-gate seeding: views created over 50k rows while an OLTP writer commits inserts and
/// deletes throughout must equal the SQL oracle afterwards. Seeding no longer holds
/// `commit_ddl_gate` across the snapshot scan, so the writer's commits land during seeding and
/// must be caught up exactly once (Sync: CDC replay; Async: the worker from `seed_ts + 1`).
#[test]
fn off_gate_view_seeding_under_concurrent_oltp_matches_sql_oracle() {
    let dir = test_dir("a4_off_gate_seeding");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let t = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("k", DataType::Int64, false),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        )
        .unwrap();
    let d = db
        .create_table(
            "d",
            vec![
                ColumnDef::new("k", DataType::Int64, false),
                ColumnDef::new("label", DataType::Int64, false),
            ],
        )
        .unwrap();
    for chunk in 0..10i64 {
        let mut txn = db.begin_txn();
        for i in 0..5_000i64 {
            let n = chunk * 5_000 + i;
            txn.insert(t, vec![Value::Int64(n % 97), Value::Int64(n)])
                .unwrap();
        }
        txn.commit().unwrap();
    }
    let mut txn = db.begin_txn();
    for k in 0..97i64 {
        txn.insert(d, vec![Value::Int64(k), Value::Int64(k * 10)])
            .unwrap();
    }
    txn.commit().unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let commits = Arc::new(AtomicUsize::new(0));
    let writer = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let commits = Arc::clone(&commits);
        thread::spawn(move || {
            let mut session = fdb::SqlSession::new(Arc::clone(&db));
            let mut i = 0i64;
            while !stop.load(Ordering::Acquire) {
                let n = 1_000_000 + i;
                // A transaction that began before the first view armed delta recording fails
                // closed with `CdcConsumerRaced`; the documented response is to retry.
                loop {
                    let res = if i % 5 == 4 {
                        session
                            .execute(&format!("DELETE FROM t WHERE v = {}", (i * 7919) % 50_000))
                            .map(|_| ())
                    } else {
                        let mut txn = db.begin_txn();
                        txn.insert(t, vec![Value::Int64(n % 97), Value::Int64(n)])
                            .unwrap();
                        txn.insert(t, vec![Value::Int64((n + 1) % 97), Value::Int64(-n)])
                            .unwrap();
                        txn.commit().map(|_| ())
                    };
                    match res {
                        Ok(()) => break,
                        Err(fdb::Error::CdcConsumerRaced { .. }) => continue,
                        Err(e) => panic!("writer commit failed: {e:?}"),
                    }
                }
                commits.fetch_add(1, Ordering::Relaxed);
                i += 1;
            }
        })
    };
    while commits.load(Ordering::Relaxed) < 20 {
        thread::yield_now();
    }

    let group_sql = "SELECT k, COUNT(*), SUM(v) FROM t GROUP BY k";
    let join_sql = "SELECT t.k, t.v, d.label FROM t JOIN d ON t.k = d.k";
    let before = commits.load(Ordering::Relaxed);
    let sync_group = db
        .create_materialized_view("sync_group", group_sql, ViewRefreshMode::Sync)
        .unwrap();
    let sync_join = db
        .create_materialized_view("sync_join", join_sql, ViewRefreshMode::Sync)
        .unwrap();
    let async_group = db
        .create_materialized_view("async_group", group_sql, ViewRefreshMode::Async)
        .unwrap();
    let during = commits.load(Ordering::Relaxed) - before;
    for _ in 0..50 {
        if commits.load(Ordering::Relaxed) - before > during + 50 {
            break;
        }
        thread::sleep(std::time::Duration::from_millis(5));
    }
    stop.store(true, Ordering::Release);
    writer.join().unwrap();
    assert!(
        during > 0,
        "no OLTP commit completed while three views were seeded"
    );

    let last = db.latest_commit_ts();
    assert!(
        db.wait_for_view_commit_ts(
            "async_group",
            last,
            Some(std::time::Duration::from_secs(60))
        )
        .unwrap()
    );
    let group_oracle = sql_oracle_zset(&db, group_sql);
    assert_eq!(view_zset(&sync_group), group_oracle, "sync GROUP BY");
    assert_eq!(view_zset(&async_group), group_oracle, "async GROUP BY");
    assert_eq!(
        view_zset(&sync_join),
        sql_oracle_zset(&db, join_sql),
        "sync JOIN"
    );
    drop((sync_group, sync_join, async_group));
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scoped_snapshot_freezes_width_and_does_not_hold_commit_gates_during_delivery() {
    let dir = test_dir("scoped_snapshot_off_gate");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let t = db
        .create_table("x", vec![ColumnDef::new("x", DataType::Int64, false)])
        .unwrap();
    let mut tx = db.begin_txn();
    tx.insert(t, vec![Value::Int64(8)]).unwrap();
    tx.commit().unwrap();
    let (_, snap) = db
        .create_cdc_slot_with_snapshot("s", fdb::CdcSubscription::tables([t]))
        .unwrap();
    db.alter_table_add_column(t, ColumnDef::new("y", DataType::Int64, true))
        .unwrap();
    let (send, recv) = std::sync::mpsc::channel();
    let (resume, wait) = std::sync::mpsc::channel();
    let h = thread::spawn(move || {
        snap.scan(|_, b| {
            assert_eq!(b.num_columns(), 1);
            assert_eq!(b.num_rows(), 1);
            send.send(()).unwrap();
            wait.recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
            Ok(())
        })
        .unwrap()
        .complete()
        .unwrap()
    });
    recv.recv_timeout(std::time::Duration::from_secs(10))
        .unwrap();
    let mut tx = db.begin_txn();
    tx.insert(t, vec![Value::Int64(9), Value::Int64(10)])
        .unwrap();
    let last = tx.commit().unwrap();
    db.vacuum(t).unwrap();
    resume.send(()).unwrap();
    h.join().unwrap();
    let mut r = db.open_cdc_slot("s").unwrap();
    let Some(fdb::CdcReadEvent::Batch(ddl)) = r.next_event().unwrap() else {
        panic!()
    };
    assert!(matches!(ddl.entries[0], fdb::CdcEntry::Ddl(_)));
    let Some(fdb::CdcReadEvent::Batch(b)) = r.next_event().unwrap() else {
        panic!()
    };
    assert_eq!(b.commit_ts, last);
    assert!(matches!(&b.entries[0],fdb::CdcEntry::ZSetDelta{delta,..} if delta.num_columns()==2));
    drop(db);
    assert!(r.next_event_blocking(None).unwrap().is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

/// Two overlapping scoped replicas bootstrap and tail under concurrent writers while segments
/// rotate, acknowledgements reclaim them, checkpoints truncate the WAL and a third slot is
/// dropped and recreated under the same name. Both replicas must end equal to filtered SQL.
#[test]
fn scoped_replicas_stay_exact_under_rotation_gc_checkpoints_and_slot_churn() {
    use fdb::dbsp::AbelianGroup;
    use fdb::{CdcEntry, CdcReadEvent, CdcSubscription, CdcTableSubscription, Error};
    const WRITERS: i64 = 3;
    const COMMITS: i64 = 120;
    let dir = test_dir("scoped_churn");
    let cfg = DbConfig::default();
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    db.update_cdc_config(|cdc| cdc.segment_size_bytes = 4096)
        .unwrap();
    let t = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("tenant", DataType::Int64, false),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        )
        .unwrap();
    let scope = move |predicate: &str| {
        CdcSubscription::Tables(vec![CdcTableSubscription {
            table_id: t,
            predicate: Some(predicate.into()),
        }])
    };
    let add = |replica: &mut fdb::ZSet<RowTuple>, delta: fdb::ExecBatch| {
        let batch = fdb::ArrowZSetBatch::new(delta.batch, delta.weights.unwrap()).unwrap();
        replica.add_assign(&batch.to_zset().unwrap());
    };
    // Keeps recording armed before the first writer begins.
    let anchor = db
        .create_cdc_slot("anchor", 1, CdcSubscription::AllTables)
        .unwrap();
    let done = AtomicBool::new(false);
    thread::scope(|s| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let db = &db;
                s.spawn(move || {
                    let mut rows = Vec::new();
                    for i in 0..COMMITS {
                        let mut tx = db.begin_txn();
                        for k in 0..4 {
                            let row = vec![Value::Int64((i + k) % 3), Value::Int64(w * 1000 + i)];
                            rows.push(tx.insert(t, row).unwrap());
                        }
                        let moved = rows[(i as usize * 7) % rows.len()];
                        tx.update(t, moved, &[(0, Value::Int64((i + w) % 3))])
                            .unwrap();
                        if i % 3 == 0 {
                            let gone = rows.swap_remove((i as usize * 5) % rows.len());
                            tx.delete(t, gone).unwrap();
                        }
                        tx.commit().unwrap();
                    }
                })
            })
            .collect();
        let replicas: Vec<_> = ["tenant = 0", "tenant <> 1"]
            .into_iter()
            .map(|predicate| {
                let (db, done) = (&db, &done);
                s.spawn(move || {
                    let mut replica = fdb::ZSet::new();
                    let (_, snap) = db
                        .create_cdc_slot_with_snapshot(predicate, scope(predicate))
                        .unwrap();
                    snap.scan(|_, b| {
                        add(&mut replica, b);
                        Ok(())
                    })
                    .unwrap()
                    .complete()
                    .unwrap();
                    let mut events = 0;
                    let mut reader = db.open_cdc_slot(predicate).unwrap();
                    loop {
                        let finished = done.load(Ordering::Acquire);
                        let wait = std::time::Duration::from_millis(20);
                        let Some(event) = reader.next_event_blocking(Some(wait)).unwrap() else {
                            if finished && reader.position() == db.latest_commit_ts() {
                                return replica;
                            }
                            continue;
                        };
                        if let CdcReadEvent::Batch(batch) = event {
                            for entry in batch.entries {
                                let CdcEntry::ZSetDelta { delta, .. } = entry else {
                                    panic!("the slot starts after the DDL")
                                };
                                add(&mut replica, delta);
                            }
                        }
                        reader.ack(reader.position()).unwrap();
                        events += 1;
                        if events % 25 == 0 {
                            reader = db.open_cdc_slot(predicate).unwrap();
                        }
                    }
                })
            })
            .collect();
        let churn = s.spawn(|| {
            let mut last = 0;
            while !done.load(Ordering::Acquire) {
                let (slot, snap) = db
                    .create_cdc_slot_with_snapshot("churn", scope("false"))
                    .unwrap();
                assert!(slot.generation > last);
                last = slot.generation;
                snap.scan(|_, _| panic!("no row qualifies"))
                    .unwrap()
                    .complete()
                    .unwrap();
                let mut stale = db.open_cdc_slot("churn").unwrap();
                let _ = stale.next_event().unwrap();
                db.drop_cdc_slot("churn", slot.generation).unwrap();
                assert!(matches!(
                    stale.ack(stale.position()),
                    Err(Error::CdcStaleGeneration(_))
                ));
                db.checkpoint().unwrap();
                db.vacuum(t).unwrap();
            }
            last
        });
        for w in writers {
            w.join().unwrap();
        }
        done.store(true, Ordering::Release);
        assert!(churn.join().unwrap() > 0);
        for (predicate, replica) in ["tenant = 0", "tenant <> 1"].iter().zip(replicas) {
            let oracle = sql_oracle_zset(&db, &format!("SELECT * FROM t WHERE {predicate}"));
            assert_eq!(replica.join().unwrap(), oracle, "{predicate}");
        }
    });
    // Only the idle anchor held the history back.
    let before = db.cdc_stats();
    assert_eq!(before.segments_gc_deleted, 0);
    assert!(before.segments > 4);
    db.drop_cdc_slot("anchor", anchor.generation).unwrap();
    let after = db.cdc_stats();
    assert_eq!(after.segments, 1, "{after:?}");
    assert_eq!(after.min_pinned_commit_ts, Some(db.latest_commit_ts()));
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// All three checkpoint triggers, view DDL, dependents, a lagging async view and vacuum next to
/// writers, with small segments. Afterwards the views are right, live and after a reopen that
/// does not read a base table.
#[test]
fn view_checkpoints_race_commits_ddl_and_vacuum() {
    const COMMITS: i64 = 150;
    let dir = test_dir("view_checkpoint_races");
    let mut cfg = DbConfig::default();
    cfg.exec.view_checkpoint_delta_bytes = 16 * 1024;
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    db.update_cdc_config(|cdc| cdc.segment_size_bytes = 8192)
        .unwrap();
    let t = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("k", DataType::Int64, false),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        )
        .unwrap();
    let views = [
        (
            "sums",
            "SELECT k, SUM(v) AS s, COUNT(*) AS n FROM t GROUP BY k",
            ViewRefreshMode::Sync,
        ),
        (
            "child",
            "SELECT x.k, x.s, y.v FROM sums x JOIN t y ON x.k = y.k",
            ViewRefreshMode::Sync,
        ),
        (
            "lazy",
            "SELECT k, MIN(v) AS lo FROM t GROUP BY k",
            ViewRefreshMode::Async,
        ),
    ];
    for (name, sql, mode) in views {
        db.create_materialized_view(name, sql, mode).unwrap();
    }
    let done = AtomicBool::new(false);
    thread::scope(|s| {
        let writers: Vec<_> = (0..3i64)
            .map(|w| {
                let db = &db;
                s.spawn(move || {
                    let mut rows = Vec::new();
                    for i in 0..COMMITS {
                        let mut tx = db.begin_txn();
                        let row = vec![Value::Int64(i % 11), Value::Int64(w * 1000 + i)];
                        rows.push(tx.insert(t, row).unwrap());
                        if i % 3 == 1 {
                            let moved = rows[(i as usize * 7) % rows.len()];
                            tx.update(t, moved, &[(0, Value::Int64((i + w) % 11))])
                                .unwrap();
                        }
                        if i % 4 == 3 {
                            let gone = rows.swap_remove((i as usize * 5) % rows.len());
                            tx.delete(t, gone).unwrap();
                        }
                        tx.commit().unwrap();
                    }
                })
            })
            .collect();
        s.spawn(|| {
            while !done.load(Ordering::Acquire) {
                db.checkpoint().unwrap();
                db.vacuum(t).unwrap();
            }
        });
        s.spawn(|| {
            let mut last = [0; 3];
            while !done.load(Ordering::Acquire) {
                for ((name, ..), last) in views.iter().zip(&mut last) {
                    let cut = db.checkpoint_view(name).unwrap();
                    assert!(cut >= *last, "{name} went back from {last} to {cut}");
                    *last = cut;
                }
            }
        });
        s.spawn(|| {
            for round in 0.. {
                if done.load(Ordering::Acquire) {
                    break;
                }
                let mode = [ViewRefreshMode::Sync, ViewRefreshMode::Async][round % 2];
                db.create_materialized_view(
                    "temp",
                    "SELECT s, COUNT(*) AS c FROM sums GROUP BY s",
                    mode,
                )
                .unwrap();
                // A checkpoint of the view may find it gone. Nothing else may go wrong.
                let _ = db.checkpoint_view("temp");
                assert!(db.drop_view("temp").unwrap());
            }
        });
        for w in writers {
            w.join().unwrap();
        }
        done.store(true, Ordering::Release);
    });
    let check = |db: &Arc<Database>, when: &str| {
        let head = db.latest_commit_ts();
        for (name, sql, _) in views {
            assert!(db.wait_for_view_commit_ts(name, head, None).unwrap());
            let view = db.get_view(name).unwrap();
            assert_eq!(view_zset(&view), sql_oracle_zset(db, sql), "{name} {when}");
        }
    };
    check(&db, "live");
    assert_eq!(db.stats().view_checkpoints.failures, 0);
    drop(Arc::into_inner(db).unwrap());
    for when in ["after a reopen", "after another"] {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let recovery = db.stats().view_recovery;
        assert_eq!((recovery.restored, recovery.base_scans), (3, 0));
        assert_eq!(db.list_views().len(), 3);
        check(&db, when);
        let mut tx = db.begin_txn();
        tx.insert(t, vec![Value::Int64(3), Value::Int64(-5)])
            .unwrap();
        tx.commit().unwrap();
        check(&db, when);
        drop(Arc::into_inner(db).unwrap());
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn durable_view_bootstrap_allows_commits_and_drop_wakes_waiters() {
    use std::time::Duration;
    let dir = test_dir("view_enroll");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let t = db
        .create_table("t", vec![ColumnDef::new("x", DataType::Int64, false)])
        .unwrap();
    let mut tx = db.begin_txn();
    tx.insert(t, vec![Value::Int64(1)]).unwrap();
    tx.commit().unwrap();
    db.create_materialized_view("v", "SELECT x FROM t", ViewRefreshMode::Sync)
        .unwrap();
    let (slot, snap) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    let mut ts = 0;
    snap.scan(|b| {
        assert_eq!(b.num_rows(), 1);
        let db = db.clone();
        ts = thread::spawn(move || {
            assert!(db.drop_view("v").is_err());
            let mut tx = db.begin_txn();
            tx.insert(t, vec![Value::Int64(2)]).unwrap();
            let ts = tx.commit().unwrap();
            assert_eq!(db.checkpoint_view("v").unwrap(), ts);
            ts
        })
        .join()
        .unwrap();
        Ok(())
    })
    .unwrap()
    .complete()
    .unwrap();
    let mut r = db.open_cdc_slot("s").unwrap();
    assert!(matches!(r.next_event().unwrap(),Some(fdb::CdcReadEvent::Batch(b)) if b.commit_ts==ts));
    r.ack(ts).unwrap();
    let waiter = thread::spawn(move || r.next_event_blocking(Some(Duration::from_secs(3))));
    db.drop_cdc_slot("s", slot.generation).unwrap();
    let (new, snap) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    assert!(new.generation > slot.generation);
    assert!(matches!(
        waiter.join().unwrap(),
        Err(fdb::Error::CdcStaleGeneration(_))
    ));
    snap.scan(|_| Ok(())).unwrap().complete().unwrap();
    let mut reader = db.open_cdc_slot("s").unwrap();
    let waiter = thread::spawn(move || reader.next_event_blocking(None));
    drop(db);
    assert!(waiter.join().unwrap().unwrap().is_none());
}

/// A reader blocked without a timeout learns at once that its slot was dropped, although the
/// output goes on for another slot, and that the database was closed.
#[test]
fn dropping_one_of_two_view_slots_wakes_its_blocked_reader() {
    use std::time::{Duration, Instant};
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let dir = test_dir(&format!("view_sibling_{mode:?}"));
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let t = db
            .create_table("t", vec![ColumnDef::new("x", DataType::Int64, false)])
            .unwrap();
        db.create_materialized_view("v", "SELECT x FROM t", mode)
            .unwrap();
        let slot = |name| {
            let (slot, snapshot) = db.create_view_cdc_slot_with_snapshot(name, "v").unwrap();
            snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
            slot
        };
        let gone = slot("gone");
        slot("stays");
        let block = |name: &str| {
            let mut r = db.open_cdc_slot(name).unwrap();
            thread::spawn(move || {
                loop {
                    match r.next_event_blocking(None) {
                        Ok(Some(_)) => {}
                        end => return (end.map(|e| e.is_none()), Instant::now()),
                    }
                }
            })
        };
        let first = block("gone");
        let second = block("stays");
        thread::sleep(Duration::from_millis(200));
        let start = Instant::now();
        db.drop_cdc_slot("gone", gone.generation).unwrap();
        let (end, at) = first.join().unwrap();
        assert!(matches!(end, Err(fdb::Error::CdcStaleGeneration(_))));
        assert!(at - start < Duration::from_millis(500));
        let mut txn = db.begin_txn();
        txn.insert(t, vec![Value::Int64(1)]).unwrap();
        let ts = txn.commit().unwrap();
        let mut r = db.open_cdc_slot("stays").unwrap();
        while r.position() < ts {
            r.next_event_blocking(Some(Duration::from_secs(5)))
                .unwrap()
                .unwrap();
        }
        assert!(!second.is_finished());
        drop(r);
        let start = Instant::now();
        drop(db);
        let (end, at) = second.join().unwrap();
        assert!(end.unwrap());
        assert!(at - start < Duration::from_secs(2));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Writers, checkpoints, consumers and slots that come and go, all at once. Every consumer ends
/// with the state of the view.
#[test]
fn view_slots_stay_exact_under_concurrent_commits_checkpoints_and_enrollment() {
    use std::time::Duration;
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let dir = test_dir(&format!("view_slot_storm_{mode:?}"));
        let cfg = DbConfig {
            sync_on_commit: false,
            ..Default::default()
        };
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        db.update_cdc_config(|cdc| {
            cdc.segment_size_bytes = 4096;
            cdc.view_max_retention_bytes = 64 << 20;
        })
        .unwrap();
        let columns = ["k", "v"].map(|c| ColumnDef::new(c, DataType::Int64, false));
        let t = db.create_table("t", columns.to_vec()).unwrap();
        db.create_materialized_view("v", "SELECT k, SUM(v) AS s FROM t GROUP BY k", mode)
            .unwrap();
        let done = Arc::new(AtomicBool::new(false));
        let writers: Vec<_> = (0..3)
            .map(|w| {
                let db = db.clone();
                thread::spawn(move || {
                    let mut ids = Vec::new();
                    for i in 0..250i64 {
                        let mut txn = db.begin_txn();
                        if i % 3 == 2 {
                            txn.delete(t, ids.pop().unwrap()).unwrap();
                        } else {
                            let row = vec![Value::Int64(w), Value::Int64(i + 1)];
                            ids.push(txn.insert(t, row).unwrap());
                        }
                        txn.commit().unwrap();
                    }
                })
            })
            .collect();
        let checkpoints = {
            let (db, done) = (db.clone(), done.clone());
            thread::spawn(move || {
                while !done.load(Ordering::Acquire) {
                    db.checkpoint().unwrap();
                    thread::sleep(Duration::from_millis(5));
                }
            })
        };
        let consumers: Vec<_> = (0..3)
            .map(|c| {
                let (db, done) = (db.clone(), done.clone());
                thread::spawn(move || {
                    let name = format!("c{c}");
                    let mut rounds = 0;
                    loop {
                        let last = done.load(Ordering::Acquire);
                        let head = db.latest_commit_ts();
                        let (slot, snapshot) =
                            db.create_view_cdc_slot_with_snapshot(&name, "v").unwrap();
                        let mut state = BTreeMap::new();
                        let apply = |state: &mut BTreeMap<RowTuple, i64>, b: &fdb::ExecBatch| {
                            let mut rows = Vec::new();
                            fdb::sql::types::append_record_batch_rows(&b.batch, &mut rows).unwrap();
                            for (row, w) in rows.iter().zip(b.weights_slice().unwrap()) {
                                let row = fdb::values_to_tuple(row);
                                *state.entry(row).or_default() += w;
                            }
                        };
                        snapshot
                            .scan(|b| {
                                apply(&mut state, &b);
                                Ok(())
                            })
                            .unwrap()
                            .complete()
                            .unwrap();
                        let mut r = db.open_cdc_slot(&name).unwrap();
                        let through = if last { head } else { r.position() + 40 };
                        while r.position() < through && (last || !done.load(Ordering::Acquire)) {
                            let event = r.next_event_blocking(Some(Duration::from_millis(50)));
                            let Some(fdb::CdcReadEvent::Batch(b)) = event.unwrap() else {
                                continue;
                            };
                            let fdb::CdcEntry::ViewZSetDelta { delta, .. } = &b.entries[0] else {
                                panic!()
                            };
                            let stop = AtomicBool::new(false);
                            let mut scan = delta.scan_all(&stop).unwrap();
                            while let Some(b) = scan.next_payload_batch().unwrap() {
                                apply(&mut state, &b);
                            }
                            r.ack(b.commit_ts).unwrap();
                        }
                        // Whatever the cut, a sum has one row per group and no leftovers.
                        state.retain(|_, w| *w != 0);
                        assert!(
                            state.len() <= 3 && state.values().all(|w| *w == 1),
                            "{state:?}"
                        );
                        db.drop_cdc_slot(&name, slot.generation).unwrap();
                        rounds += 1;
                        if last {
                            return (state, rounds);
                        }
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        done.store(true, Ordering::Release);
        checkpoints.join().unwrap();
        let mut want = BTreeMap::new();
        for w in 0..3 {
            // 250 steps push two and pop the newer, and end with one push.
            let sum: i64 = (0..250).step_by(3).map(|i| i + 1).sum();
            want.insert(
                fdb::values_to_tuple(&[Value::Int64(w), Value::Int64(sum)]),
                1,
            );
        }
        for c in consumers {
            let (state, rounds) = c.join().unwrap();
            assert_eq!(state, want, "{mode:?}");
            assert!(rounds > 1);
        }
        assert!(db.view_cdc_stats("v").unwrap().is_none());
        drop(Arc::into_inner(db).unwrap());
        Database::open(&dir, cfg).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Phase 6D concurrency stress: concurrent writers on watched and unwatched tables racing
/// `DROP MATERIALIZED VIEW`, `CREATE MATERIALIZED VIEW`, `set_cdc_config`,
/// `set_table_cdc_retention`, `create_cdc_slot`, `drop_cdc_slot`, `checkpoint_view`,
/// `Database::checkpoint`, and compaction — zero deadlocks, zero panics, and exact post-restart
/// verification.
#[test]
fn phase6d_selective_cdc_config_drop_and_compaction_concurrency() {
    let dir = test_dir("phase6d_concurrency");
    let cfg = DbConfig {
        page_size: 16_384,
        sync_on_commit: false,
        group_commit: fdb::GroupCommitConfig {
            enabled: true,
            max_delay_us: 100,
            max_batch_size: 8,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let t_watched = db
        .create_table(
            "watched",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("payload", DataType::VarChar, false),
            ],
        )
        .unwrap();
    let t_unwatched = db
        .create_table(
            "unwatched",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("payload", DataType::VarChar, false),
            ],
        )
        .unwrap();
    db.update_cdc_config(|c| {
        c.segment_size_bytes = 2048;
        c.max_retention_bytes = 4 * 1024 * 1024;
    })
    .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(std::sync::Barrier::new(5));

    // Writer 1: watched table (tolerates `CdcConsumerRaced` when views/slots come and go).
    let db1 = Arc::clone(&db);
    let b1 = Arc::clone(&barrier);
    let s1 = Arc::clone(&stop);
    let w_watched = thread::spawn(move || {
        b1.wait();
        let mut i = 0i64;
        while !s1.load(Ordering::Acquire) {
            let mut tx = db1.begin_txn();
            tx.insert(
                t_watched,
                vec![Value::Int64(i), Value::VarChar("w".repeat(120))],
            )
            .unwrap();
            match tx.commit() {
                Ok(_) | Err(fdb::Error::CdcConsumerRaced { .. }) => {}
                Err(e) => panic!("watched writer failed: {e:?}"),
            }
            i += 1;
        }
    });

    // Writer 2: unwatched table (should rarely/never race unless `AllTables` flips).
    let db2 = Arc::clone(&db);
    let b2 = Arc::clone(&barrier);
    let s2 = Arc::clone(&stop);
    let w_unwatched = thread::spawn(move || {
        b2.wait();
        let mut i = 0i64;
        while !s2.load(Ordering::Acquire) {
            let mut tx = db2.begin_txn();
            tx.insert(
                t_unwatched,
                vec![Value::Int64(i), Value::VarChar("u".repeat(120))],
            )
            .unwrap();
            match tx.commit() {
                Ok(_) | Err(fdb::Error::CdcConsumerRaced { .. }) => {}
                Err(e) => panic!("unwatched writer failed: {e:?}"),
            }
            i += 1;
        }
    });

    // Thread 3: repeatedly creates, checkpoints, and drops Sync/Async views on `t_watched`.
    let db3 = Arc::clone(&db);
    let b3 = Arc::clone(&barrier);
    let view_churn = thread::spawn(move || {
        b3.wait();
        for round in 0..10 {
            let mode = if round % 2 == 0 {
                fdb::ViewRefreshMode::Sync
            } else {
                fdb::ViewRefreshMode::Async
            };
            let _ = db3.create_materialized_view("churn_v", "SELECT id FROM watched", mode);
            let _ = db3.checkpoint_view("churn_v");
            let _ = db3.drop_view("churn_v");
        }
    });

    // Thread 4: toggles per-table retention, explicit capture, slots, and checkpoints.
    let db4 = Arc::clone(&db);
    let b4 = Arc::clone(&barrier);
    let cfg_churn = thread::spawn(move || {
        b4.wait();
        for round in 0..10 {
            let secs = if round % 2 == 0 { Some(3600) } else { None };
            let _ = db4.set_table_cdc_retention(
                t_watched,
                secs.map(|s| fdb::CdcRetentionOverride {
                    min_retention_secs: None,
                    max_retention_secs: Some(s),
                    max_retention_bytes: Some(16_384),
                }),
            );
            if let Ok((slot, snap)) = db4.create_cdc_slot_with_snapshot(
                "churn_slot",
                fdb::CdcSubscription::tables([t_watched]),
            ) {
                let _ = snap.scan(|_, _| Ok(())).and_then(|d| d.complete());
                let _ = db4.drop_cdc_slot("churn_slot", slot.generation);
            }
            let _ = db4.checkpoint();
        }
    });

    barrier.wait();
    view_churn.join().unwrap();
    cfg_churn.join().unwrap();
    stop.store(true, Ordering::Release);
    w_watched.join().unwrap();
    w_unwatched.join().unwrap();

    // Return to clean Auto state, verify scope settles to None, checkpoint & reopen cleanly.
    let _ = db.drop_view("churn_v");
    db.update_cdc_config(|c| c.capture = fdb::CdcCaptureMode::Auto)
        .unwrap();
    assert_eq!(db.cdc_recording_scope(), fdb::CdcRecordingScope::None);
    db.checkpoint().unwrap();
    drop(Arc::into_inner(db).unwrap());

    let reopened = Database::open(&dir, cfg).unwrap();
    assert!(!reopened.cdc_stats().degraded);
    assert_eq!(reopened.cdc_recording_scope(), fdb::CdcRecordingScope::None);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn private_temp_trees_and_recursive_scans_share_a_database_with_writers() {
    use fdb::{SqlResult, SqlSession};
    let dir = test_dir("session_trees");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let tid = db
        .create_table("events", vec![ColumnDef::new("x", DataType::Int64, false)])
        .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(3));
    thread::scope(|scope| {
        for start in [1i64, 1001] {
            let db = db.clone();
            let barrier = barrier.clone();
            scope.spawn(move||{
                let mut s=SqlSession::new(db.clone());
                s.execute("CREATE TEMP TABLE frontier (v BIGINT PRIMARY KEY)").unwrap();
                barrier.wait();
                for offset in 0..10 {
                    let v=start+offset;
                    s.execute("TRUNCATE frontier").unwrap();
                    s.execute_params("INSERT INTO frontier VALUES ($1)",&[Value::Int64(v)]).unwrap();
                    let SqlResult::Query{rows,..}=s.execute("WITH RECURSIVE p(v) AS (
                        SELECT v FROM frontier UNION ALL SELECT v+1 FROM p WHERE v<(SELECT MAX(v) FROM frontier)+20
                    ) SELECT MAX(v),(SELECT COUNT(*) FROM events) FROM p").unwrap() else {panic!()};
                    assert_eq!(rows[0][0],Value::Int64(v+20));
                }
            });
        }
        barrier.wait();
        for n in 0..32 {
            let mut tx = db.begin_txn();
            tx.insert(tid, vec![Value::Int64(n)]).unwrap();
            tx.commit().unwrap();
        }
    });
    assert_eq!(db.spill_manager().active_file_count(), 0);
    assert_eq!(db.memory_manager().used_bytes(), 0);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A view whose query fails now and then is created again and again while writers commit in
/// groups. No commit may fail, and a read gives whole commits or the reason.
#[test]
fn failing_in_memory_views_never_fail_concurrent_commits() {
    use fdb::{Error, EvictionReason};
    const BATCH: i64 = 20;
    let dir = test_dir("failing_views");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let columns = ["d", "n"].map(|c| ColumnDef::new(c, DataType::Int64, false));
    let tid = db.create_table("t", columns.to_vec()).unwrap();
    let create = |name: &str, sql: &str| {
        db.create_in_memory_view(name, sql, ViewRefreshMode::Sync, None)
            .map(|_| ())
    };
    let kept = [
        ("linear", "SELECT n FROM t WHERE d > 0"),
        ("counted", "SELECT d, COUNT(*) AS c FROM t GROUP BY d"),
    ];
    for (name, sql) in kept {
        create(name, sql).unwrap();
    }
    let bad = "SELECT n, 10 / d AS q FROM t";
    create("bad", bad).unwrap();
    let commit = |rows: &[[i64; 2]], delete: Option<RowId>| loop {
        let mut tx = db.begin_txn();
        let mut last = None;
        for row in rows {
            last = Some(tx.insert(tid, row.map(Value::Int64).to_vec()).unwrap());
        }
        if let Some(id) = delete {
            tx.delete(tid, id).unwrap();
        }
        match tx.commit() {
            Ok(_) => return last,
            // A view was created between begin and commit.
            Err(Error::CdcConsumerRaced { .. }) => {}
            Err(err) => panic!("commit: {err:?}"),
        }
    };
    let is_zero = |text: &str| text == "SQL execution error: division by zero";

    let stop = AtomicBool::new(false);
    let failed_reads = AtomicUsize::new(0);
    let mut rounds = 0;
    thread::scope(|scope| {
        let writers: Vec<_> = (1..=4)
            .map(|w| {
                let commit = &commit;
                scope.spawn(move || {
                    for i in 0..400 {
                        let rows: Vec<_> = (0..BATCH).map(|n| [w, i * BATCH + n]).collect();
                        commit(&rows, None);
                        if i % 8 == w {
                            // Gone again at once, so that the view can be created again.
                            let zero = commit(&[[0, -1]], None);
                            commit(&[], zero);
                        }
                    }
                })
            })
            .collect();
        scope.spawn(|| {
            while !stop.load(Ordering::Acquire) {
                let Some(view) = db.get_view("bad") else {
                    continue;
                };
                match view.materialize_rows() {
                    Ok(rows) => assert_eq!(rows.len() as i64 % BATCH, 0),
                    Err(Error::ViewEvicted { cause, reason, .. }) => {
                        assert!(
                            matches!(&reason, EvictionReason::Failed(text) if is_zero(text))
                                && cause == "bad",
                            "{cause}: {reason:?}"
                        );
                        failed_reads.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(err) => panic!("read: {err:?}"),
                }
            }
        });
        while !writers.iter().all(|w| w.is_finished()) {
            if db.view_memory_stats("bad").unwrap().evicted_at.is_none() {
                thread::yield_now();
                continue;
            }
            rounds += 1;
            if db.get_view("top").is_some() {
                db.drop_view("top").unwrap();
            }
            db.drop_view("bad").unwrap();
            while let Err(err) = create("bad", bad) {
                assert!(is_zero(&err.to_string()), "create: {err:?}");
            }
            // Alone the view takes the fast path, and with another one on top the exact path.
            if rounds % 2 == 1 {
                match create("top", "SELECT q, COUNT(*) AS c FROM bad GROUP BY q") {
                    Ok(()) | Err(Error::ViewEvicted { .. }) => {}
                    Err(err) => panic!("create: {err:?}"),
                }
            }
        }
        for w in writers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::Release);
    });
    assert!(rounds > 5, "{rounds}");
    assert!(failed_reads.load(Ordering::Relaxed) > 0);
    let stats = db.stats().in_memory_views;
    assert!(stats.evicted_failed >= rounds, "{stats:?}");
    assert_eq!(stats.evicted_out_of_memory, 0);
    let mut session = fdb::SqlSession::new(Arc::clone(&db));
    let mut rows = |sql: &str| match session.execute(sql).unwrap() {
        fdb::SqlResult::Query { rows, .. } => {
            let mut rows: Vec<_> = rows.iter().map(|r| format!("{r:?}")).collect();
            rows.sort();
            rows
        }
        other => panic!("{other:?}"),
    };
    for (name, sql) in kept {
        assert_eq!(rows(&format!("SELECT * FROM {name}")), rows(sql), "{name}");
    }
    assert_eq!(rows("SELECT n FROM t").len() as i64, 4 * 400 * BATCH);
    drop(session);
    drop(Arc::into_inner(db).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Commits of writers are quick, too slow for some views, fail, or both of the latter, while the
/// views are dropped and created again. A commit fails only for its own error, and a view that is
/// still there afterwards follows the next commit. A view that is too slow to catch up is refused.
/// `FDB_STEP_SEED` selects the seed.
#[test]
fn time_limits_race_drops_and_failing_commits() {
    use fdb::{Error, EvictionReason, SqlResult, SqlSession};
    const WRITERS: i64 = 4;
    const ROUNDS: usize = 24;
    const MIN_EVICTED: u64 = 4;
    // Takes a few milliseconds.
    const LARGE: i64 = if cfg!(debug_assertions) {
        10_000
    } else {
        60_000
    };
    let seed: u64 = std::env::var("FDB_STEP_SEED").map_or(0xF4, |seed| seed.parse().unwrap());
    println!("seed {seed}");
    let dir = test_dir("step_limits");
    let mut cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    // Room for creating a view while there are large rows.
    cfg.exec.in_memory_view_budget_bytes = 4 << 30;
    cfg.exec.in_memory_view_default_limit_bytes = 512 << 20;
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let columns = ["id", "d", "n"].map(|c| ColumnDef::new(c, DataType::Int64, false));
    let tid = db.create_table("t", columns.to_vec()).unwrap();
    let series = "FROM t, generate_series(1, t.n) AS x(i)";
    // The first takes the fast path as long as the second is not there.
    let limited = [
        ("linear", format!("SELECT t.id {series} WHERE x.i = 2")),
        (
            "counted",
            format!("SELECT t.d, COUNT(*) AS c {series} GROUP BY t.d"),
        ),
        ("generous", "SELECT id, n FROM t WHERE d > 0".to_string()),
    ];
    let create = |session: &mut SqlSession, view: usize| {
        let (name, query) = &limited[view];
        let limit = if view == 2 { 600_000 } else { 1 };
        session.execute(&format!(
            "CREATE MATERIALIZED VIEW {name} IN MEMORY (limit_step_ms = {limit}) AS {query}"
        ))
    };
    let mut session = SqlSession::new(Arc::clone(&db));
    for view in 0..limited.len() {
        create(&mut session, view).unwrap();
    }
    // Views in memory never fail a commit, so a durable one does. It reads another view, so its turn
    // comes after the others.
    let quotient = "SELECT id, 10 / d AS q FROM t";
    for (name, query) in [
        ("base", "SELECT id, d FROM t"),
        ("durable", "SELECT id, 10 / d AS q FROM base"),
    ] {
        session
            .execute(&format!("CREATE MATERIALIZED VIEW {name} AS {query}"))
            .unwrap();
    }

    let slow = AtomicUsize::new(0);
    let failed = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    /// Also if the test fails. Otherwise it would wait for the writers forever.
    struct StopAtEnd<'a>(&'a AtomicBool);
    impl Drop for StopAtEnd<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let mut exists = [true; 2];
    let mut refused = 0;
    // Returns the new row. `None` if the commit failed, as it had to.
    let commit = |id: i64, d: i64, n: i64, delete: Option<RowId>| loop {
        let mut tx = db.begin_txn();
        let row = tx
            .insert(tid, [id, d, n].map(Value::Int64).to_vec())
            .unwrap();
        if let Some(row) = delete {
            tx.delete(tid, row).unwrap();
        }
        match tx.commit() {
            Ok(_) => {
                assert_ne!(d, 0, "a commit that had to fail");
                return Some(row);
            }
            // A view was created between begin and commit.
            Err(Error::CdcConsumerRaced { .. }) => {}
            Err(Error::SqlExec(text)) if d == 0 && text == "division by zero" => {
                failed.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            Err(err) => panic!("commit: {err:?}"),
        }
    };
    thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let (commit, slow, stop) = (&commit, &slow, &stop);
                scope.spawn(move || {
                    let mut random = (seed ^ writer as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
                    let mut large = None;
                    let mut id = writer;
                    while !stop.load(Ordering::Acquire) {
                        random ^= random << 13;
                        random ^= random >> 7;
                        random ^= random << 17;
                        let n = if random.is_multiple_of(10) {
                            slow.fetch_add(1, Ordering::Relaxed);
                            LARGE
                        } else {
                            3
                        };
                        let d = i64::from(!(random >> 8).is_multiple_of(4));
                        // Large rows go soon, so that the views can be created again.
                        let row = commit(id, d, n, large);
                        id += WRITERS;
                        // Creating a view repeats the work of the commits that come meanwhile.
                        thread::sleep(std::time::Duration::from_millis(1));
                        if row.is_some() {
                            large = row.filter(|_| n > 3);
                        }
                    }
                    commit(id, 1, 3, large);
                })
            })
            .collect();
        let stop_at_end = StopAtEnd(&stop);
        // A view can only be evicted if its creation was not refused, and a busy computer refuses
        // most. So go on until enough were evicted. It took at most 26 rounds in 82 runs.
        for round in 0..10 * ROUNDS {
            let evicted = db.stats().in_memory_views.evicted_too_slow;
            if round >= ROUNDS && evicted >= MIN_EVICTED {
                break;
            }
            let view = round % 2;
            let name = limited[view].0;
            // Also while it is in use.
            if db.get_view(name).is_some() {
                db.drop_view(name).unwrap();
            }
            // The end of the creation has the same limit, because commits wait for it.
            exists[view] = match create(&mut session, view) {
                Ok(_) => true,
                Err(Error::ViewTooSlow { .. }) => false,
                Err(err) => panic!("{name}: {err:?}"),
            };
            refused += usize::from(!exists[view]);
            // Time for commits that find the new view.
            thread::sleep(std::time::Duration::from_millis(round as u64 * 7 % 40));
        }
        drop(stop_at_end);
        for writer in writers {
            writer.join().unwrap();
        }
    });
    let evicted = db.stats().in_memory_views;
    println!("{slow:?} slow and {failed:?} failed commits, {refused} views refused, {evicted:?}");
    assert!(evicted.evicted_too_slow >= MIN_EVICTED && failed.load(Ordering::Relaxed) > 0);
    assert_eq!(evicted.evictions, evicted.evicted_too_slow, "{evicted:?}");

    let mut rows = |sql: &str| match session.execute(sql) {
        Ok(SqlResult::Query { rows, .. }) => {
            let mut rows: Vec<_> = rows.iter().map(|r| format!("{r:?}")).collect();
            rows.sort();
            Ok(rows)
        }
        Ok(other) => panic!("{other:?}"),
        Err(err) => Err(err),
    };
    // Neither a stopped step nor a failed commit may stop a view that is still there.
    for next in 0..3 {
        commit(1_000_000 + next, 1, 3, None).unwrap();
        for (view, (name, query)) in limited.iter().enumerate() {
            if exists.get(view) == Some(&false) {
                assert!(db.get_view(name).is_none(), "{name} was refused");
                continue;
            }
            match rows(&format!("SELECT * FROM {name}")) {
                Ok(found) => assert_eq!(found, rows(query).unwrap(), "{name}"),
                Err(Error::ViewEvicted { reason, .. }) => {
                    assert!(
                        matches!(reason, EvictionReason::TooSlow { .. }) && *name != "generous"
                    );
                }
                Err(err) => panic!("{name}: {err:?}"),
            }
        }
        assert_eq!(
            rows("SELECT * FROM durable").unwrap(),
            rows(quotient).unwrap()
        );
    }
    drop(session);
    drop(Arc::into_inner(db).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two users with a small pool each, whose views come and go while others commit. One of them often
/// fills its pool. No commit may fail, no view of the other user is lost, and no claim is left.
#[test]
fn views_that_share_a_pool_come_and_go_under_concurrent_commits() {
    use fdb::{Error, SqlSession};
    const POOL: usize = 2 << 20;
    const TEXTS: &str = "SELECT id, s FROM t WHERE id % 8 <> ";
    const COUNTS: &str = "SELECT g, COUNT(*) AS c, SUM(id) AS n FROM t GROUP BY g";
    let dir = test_dir("view_pools");
    let mut cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    // Room for exactly these two.
    cfg.exec.in_memory_view_budget_bytes = 2 * POOL;
    cfg.exec.in_memory_view_user_budget_bytes = POOL;
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let host = |sql: &str| {
        let result = SqlSession::new(Arc::clone(&db)).execute(sql);
        result.unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    host("CREATE TABLE t (id BIGINT PRIMARY KEY, g BIGINT NOT NULL, s VARCHAR NOT NULL)");
    for user in ["greedy", "modest"] {
        host(&format!("CREATE USER {user}"));
        host(&format!("GRANT CREATE VIEW ON DATABASE TO {user}"));
        host(&format!("GRANT SELECT ON t TO {user}"));
    }
    let run = |user: &str, sql: &str| {
        let mut session = SqlSession::new(Arc::clone(&db));
        session.set_user(Some(user)).unwrap();
        session.execute(sql).map(drop)
    };
    let create = |user: &str, name: &str, mode: &str, query: &str| {
        let sql = format!("CREATE MATERIALIZED VIEW {name} {mode} IN MEMORY AS {query}");
        run(user, &sql)
    };
    create("modest", "kept", "", COUNTS).unwrap();
    let tid = db.table_id("t").unwrap();
    let evictions = AtomicUsize::new(0);
    /// One writer less, also after a panic, so that the others end.
    struct Done<'a>(&'a AtomicUsize);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Release);
        }
    }
    let writers = AtomicUsize::new(3);
    let writing = || writers.load(Ordering::Acquire) > 0;
    thread::scope(|scope| {
        for w in 0..3i64 {
            let (db, writers) = (&db, &writers);
            scope.spawn(move || {
                let _done = Done(writers);
                let mut own: std::collections::VecDeque<RowId> = Default::default();
                for i in 0..400 {
                    // The change of a policy between begin and commit asks for a retry.
                    let added = loop {
                        let mut tx = db.begin_txn();
                        let mut added = Vec::new();
                        for n in 0..20 {
                            let id = (i * 20 + n) * 3 + w;
                            let text = Value::VarChar(format!("{id:0100}"));
                            let row = vec![Value::Int64(id), Value::Int64(id % 9), text];
                            added.push(tx.insert(tid, row).unwrap());
                        }
                        for row in own.iter().take(own.len().saturating_sub(1200)) {
                            tx.delete(tid, *row).unwrap();
                        }
                        match tx.commit() {
                            Ok(_) => break added,
                            Err(Error::CdcConsumerRaced { .. }) => {}
                            Err(err) => panic!("commit: {err}"),
                        }
                    };
                    own.drain(..own.len().saturating_sub(1200));
                    own.extend(added);
                }
            });
        }
        // Three views with most of the rows are more than the pool can hold.
        for (worker, mode) in ["", "", "REFRESH ASYNC"].into_iter().enumerate() {
            let (db, create, run, writing, evictions) = (&db, &create, &run, &writing, &evictions);
            scope.spawn(move || {
                let name = format!("texts{worker}");
                while writing() {
                    match create("greedy", &name, mode, &format!("{TEXTS}{worker}")) {
                        Ok(()) => {}
                        Err(Error::ViewMemoryExceeded { .. }) => continue,
                        Err(err) => panic!("create: {err:?}"),
                    }
                    for _ in 0..20 {
                        match db.get_view(&name).unwrap().materialize_rows() {
                            Ok(_) => thread::yield_now(),
                            Err(Error::ViewEvicted { .. }) => {
                                evictions.fetch_add(1, Ordering::Relaxed);
                                break;
                            }
                            Err(err) => panic!("read: {err:?}"),
                        }
                    }
                    run("greedy", &format!("DROP MATERIALIZED VIEW {name}")).unwrap();
                }
            });
        }
        scope.spawn(|| {
            while writing() {
                create("modest", "brief", "", COUNTS).unwrap();
                db.get_view("brief").unwrap().materialize_rows().unwrap();
                run("modest", "DROP MATERIALIZED VIEW brief").unwrap();
            }
        });
    });
    println!(
        "{} evictions, {:?}",
        evictions.into_inner(),
        db.stats().in_memory_views
    );
    let rows = |sql: &str| {
        let fdb::SqlResult::Query { mut rows, .. } = host(sql) else {
            panic!()
        };
        rows.sort_by_key(|row| format!("{row:?}"));
        rows
    };
    assert_eq!(rows("SELECT * FROM kept"), rows(COUNTS));
    assert!(db.stats().in_memory_views.claimed_bytes > 0);
    assert_eq!(db.stats().in_memory_views.user_pools, 1);
    run("modest", "DROP MATERIALIZED VIEW kept").unwrap();
    let stats = db.stats().in_memory_views;
    assert_eq!((stats.claimed_bytes, stats.user_pools), (0, 0));
    drop(Arc::into_inner(db).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two views that fill up, are evicted, dropped and created again, under concurrent commits,
/// checkpoints and reads. No commit may fail, and a read gives whole commits or an error.
#[test]
fn in_memory_views_come_and_go_under_concurrent_commits_and_reads() {
    use fdb::Error;
    const BATCH: i64 = 200;
    let dir = test_dir("in_memory_views");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let columns = ["batch", "n"].map(|c| ColumnDef::new(c, DataType::Int64, false));
    let tid = db.create_table("t", columns.to_vec()).unwrap();
    let copy = "SELECT batch, n FROM t";
    let sums = "SELECT batch, COUNT(*) AS c FROM copy GROUP BY batch";
    let create = || {
        db.create_in_memory_view("copy", copy, ViewRefreshMode::Sync, Some(1 << 20))?;
        db.create_in_memory_view("sums", sums, ViewRefreshMode::Sync, Some(1 << 20))
    };
    create().unwrap();
    db.create_in_memory_view("late", copy, ViewRefreshMode::Async, Some(1 << 20))
        .unwrap();

    let stop = AtomicBool::new(false);
    let reads = AtomicUsize::new(0);
    let evicted_reads = AtomicUsize::new(0);
    thread::scope(|scope| {
        for reader in 0..2 {
            let (db, stop, reads, evicted_reads) = (&db, &stop, &reads, &evicted_reads);
            scope.spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    for name in ["copy", "sums", "late"] {
                        let Some(view) = db.get_view(name) else {
                            continue;
                        };
                        match view.materialize_rows() {
                            Ok(rows) if name == "sums" => {
                                assert!(rows.iter().all(|r| r[1] == Value::Int64(BATCH)));
                            }
                            Ok(rows) => assert_eq!(rows.len() as i64 % BATCH, 0, "{name}"),
                            Err(Error::ViewEvicted { .. }) => {
                                evicted_reads.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(err) => panic!("reader {reader}, {name}: {err}"),
                        }
                        reads.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
        let writers: Vec<_> = (0..3i64)
            .map(|w| {
                let db = &db;
                scope.spawn(move || {
                    for i in 0..150 {
                        // The change of a policy between begin and commit asks for a retry.
                        loop {
                            let mut tx = db.begin_txn();
                            for n in 0..BATCH {
                                let row = vec![Value::Int64(w * 1000 + i), Value::Int64(n)];
                                tx.insert(tid, row).unwrap();
                            }
                            match tx.commit() {
                                Ok(_) => break,
                                Err(Error::CdcConsumerRaced { .. }) => {}
                                Err(err) => panic!("commit: {err}"),
                            }
                        }
                    }
                })
            })
            .collect();
        while !writers.iter().all(|w| w.is_finished()) {
            db.checkpoint().unwrap();
            if db.view_memory_stats("copy").unwrap().evicted_at.is_some() {
                assert!(db.drop_view("sums").unwrap());
                assert!(db.drop_view("copy").unwrap());
                match create() {
                    Ok(_) => {}
                    // The table has outgrown the limit for good.
                    Err(Error::ViewMemoryExceeded { .. } | Error::ViewEvicted { .. }) => break,
                    Err(err) => panic!("create: {err}"),
                }
            }
        }
        for w in writers {
            w.join().unwrap();
        }
        stop.store(true, Ordering::Release);
    });
    assert!(reads.load(Ordering::Relaxed) > 0);
    assert!(evicted_reads.load(Ordering::Relaxed) > 0);
    assert!(db.stats().in_memory_views.evictions >= 2);
    for name in ["sums", "copy", "late"] {
        db.drop_view(name).unwrap();
    }
    assert_eq!(db.stats().in_memory_views.claimed_bytes, 0);
    assert_eq!(db.cdc_recording_scope(), fdb::CdcRecordingScope::None);
    drop(Arc::into_inner(db).unwrap());

    let db = Database::open(&dir, DbConfig::default()).unwrap();
    assert!(db.list_views().is_empty());
    let mut session = fdb::SqlSession::new(Arc::new(db));
    let fdb::SqlResult::Query { rows, .. } = session.execute("SELECT COUNT(*) FROM t").unwrap()
    else {
        panic!()
    };
    assert_eq!(rows[0][0], Value::Int64(3 * 150 * BATCH));
    drop(session);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Tables, ordinary views and materialized views race for one name while readers expand a view
/// over it. Each name has at most one owner, and a read gives whole commits or an error.
#[test]
fn ordinary_view_ddl_races_other_ddl_reads_and_commits() {
    use fdb::{Error, SqlResult, SqlSession};
    let dir = test_dir("ordinary_view_ddl");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    SqlSession::new(db.clone())
        .execute_batch(
            "CREATE TABLE t (batch BIGINT, n BIGINT);
             CREATE VIEW stable AS SELECT batch, COUNT(*) AS c FROM t GROUP BY batch;",
        )
        .unwrap();
    const ROUNDS: usize = 600;
    /// Batches of 20 rows in the table, before each new one replaces the oldest.
    const KEPT: i64 = 200;
    /// How often dropping the table may be refused before the other threads let it through.
    const REFUSED: usize = 5;
    let [stop, quiet] = [const { AtomicBool::new(false) }; 2];
    let [created, reads] = [const { AtomicUsize::new(0) }; 2];
    thread::scope(|scope| {
        let ddl: Vec<_> = [
            (
                "CREATE VIEW name AS SELECT batch, n FROM t",
                "DROP VIEW name",
            ),
            (
                "CREATE VIEW name AS SELECT n, batch FROM t",
                "DROP VIEW name",
            ),
            (
                "CREATE TABLE name (batch BIGINT, n BIGINT)",
                "DROP TABLE name",
            ),
            (
                "CREATE MATERIALIZED VIEW name IN MEMORY AS SELECT batch, n FROM t",
                "DROP MATERIALIZED VIEW name",
            ),
        ]
        .into_iter()
        .map(|(create, drop)| {
            let (db, created, quiet) = (&db, &created, &quiet);
            scope.spawn(move || {
                let mut s = SqlSession::new(db.clone());
                for _ in 0..ROUNDS {
                    match s.execute(create) {
                        Ok(_) => {
                            created.fetch_add(1, Ordering::Relaxed);
                            let owners = query(&mut s, "SHOW TABLES")
                                .iter()
                                .filter(|r| r[0] == Value::VarChar("name".into()))
                                .count();
                            assert!(owners <= 1, "{owners} relations share a name");
                            let mut refused = 0;
                            loop {
                                match s.execute(drop) {
                                    // `upper` depends on it.
                                    Err(Error::SqlExec(_) | Error::StatementInvalidated(_)) => {
                                        thread::yield_now()
                                    }
                                    // On a busy machine, some snapshot is open almost always.
                                    Err(Error::TransactionsActive(_)) => {
                                        refused += 1;
                                        if refused == REFUSED {
                                            quiet.store(true, Ordering::Release);
                                        }
                                        thread::yield_now();
                                    }
                                    // The other thread with this kind of view was faster.
                                    Ok(_) | Err(Error::SqlPlan(_)) => break,
                                    Err(e) => panic!("{drop}: {e:?}"),
                                }
                            }
                            if refused >= REFUSED {
                                quiet.store(false, Ordering::Release);
                            }
                        }
                        Err(
                            Error::SqlPlan(_)
                            | Error::SqlExec(_)
                            | Error::StatementInvalidated(_)
                            | Error::TableAlreadyExists(_),
                        ) => thread::yield_now(),
                        Err(e) => panic!("{create}: {e:?}"),
                    }
                }
            })
        })
        .collect();
        // A second level, whose source comes and goes.
        let (db, stop, reads) = (&db, &stop, &reads);
        // Whether to go on, after waiting for a refused `DROP TABLE`.
        let go_on = || {
            while quiet.load(Ordering::Acquire) && !stop.load(Ordering::Acquire) {
                thread::sleep(std::time::Duration::from_millis(1));
            }
            !stop.load(Ordering::Acquire)
        };
        scope.spawn(move || {
            let mut s = SqlSession::new(db.clone());
            while go_on() {
                match s.execute("CREATE VIEW upper AS SELECT n, batch FROM name") {
                    Ok(_) => {
                        s.execute("SELECT n, batch FROM upper").unwrap();
                        s.execute("DROP VIEW upper").unwrap();
                    }
                    // The last one is a table dropped between looking up its ID and its schema.
                    Err(
                        Error::SqlPlan(_)
                        | Error::SqlExec(_)
                        | Error::StatementInvalidated(_)
                        | Error::TableNotFound(_)
                        | Error::TableIdNotFound(_),
                    ) => thread::yield_now(),
                    Err(e) => panic!("create upper: {e:?}"),
                }
            }
        });
        for _ in 0..2 {
            scope.spawn(move || {
                let mut s = SqlSession::new(db.clone());
                while go_on() {
                    for row in query(&mut s, "SELECT c FROM stable") {
                        assert_eq!(row[0], Value::Int64(20));
                    }
                    match s.execute("SELECT COUNT(*) AS c FROM upper GROUP BY batch") {
                        Ok(SqlResult::Query { rows, .. }) => {
                            assert!(rows.iter().all(|r| r[0] == Value::Int64(20)));
                            reads.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok(other) => panic!("{other:?}"),
                        Err(
                            Error::SqlPlan(_)
                            | Error::SqlExec(_)
                            | Error::StatementInvalidated(_)
                            | Error::TableNotFound(_)
                            | Error::TableIdNotFound(_),
                        ) => {}
                        Err(e) => panic!("read upper: {e:?}"),
                    }
                }
            });
        }
        scope.spawn(move || {
            let mut s = SqlSession::new(db.clone());
            let (mut oldest, mut batch) = (0, 0);
            while go_on() {
                // Without a limit, a slow run fills the table, which slows it down further.
                let full = batch - oldest == KEPT;
                let sql = if full {
                    format!("DELETE FROM t WHERE batch = {oldest}")
                } else {
                    let rows: Vec<_> = (0..20).map(|n| format!("({batch}, {n})")).collect();
                    format!("INSERT INTO t VALUES {}", rows.join(","))
                };
                match s.execute(&sql) {
                    Ok(_) if full => oldest += 1,
                    Ok(_) => batch += 1,
                    Err(
                        Error::CdcConsumerRaced { .. }
                        | Error::SqlExec(_)
                        | Error::StatementInvalidated(_),
                    ) => {}
                    Err(e) => panic!("{sql}: {e:?}"),
                }
                if batch % 16 == 0 {
                    db.checkpoint().unwrap();
                }
                thread::sleep(std::time::Duration::from_millis(1));
            }
        });
        let results: Vec<_> = ddl.into_iter().map(|h| h.join()).collect();
        stop.store(true, Ordering::Release);
        for r in results {
            r.unwrap();
        }
    });
    assert!(created.load(Ordering::Relaxed) > 0);
    assert!(reads.load(Ordering::Relaxed) > 0);
    let mut s = SqlSession::new(db.clone());
    let live = query(&mut s, "SHOW TABLES");
    let rows = query(&mut s, "SELECT * FROM stable ORDER BY batch");
    drop(s);
    drop(Arc::into_inner(db).unwrap());
    let mut s = SqlSession::new(Arc::new(Database::open(&dir, cfg).unwrap()));
    let durable = |rows: Vec<Vec<Value>>| -> Vec<_> {
        rows.into_iter()
            .filter(|r| r[1] != Value::VarChar("IN MEMORY MATERIALIZED VIEW".into()))
            .collect()
    };
    assert_eq!(durable(query(&mut s, "SHOW TABLES")), durable(live));
    assert_eq!(query(&mut s, "SELECT * FROM stable ORDER BY batch"), rows);
    drop(s);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Triggers come and go under prepared writes to their view. Each statement takes one route for
/// all its rows, or fails before it changes anything.
#[test]
fn trigger_ddl_never_splits_a_running_view_write() {
    use fdb::{Error, SqlSession};
    let dir = test_dir("trigger_ddl_race");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    const ROWS: i64 = 40;
    const WRITERS: i64 = 3;
    const ROUNDS: i64 = 400;
    SqlSession::new(db.clone())
        .execute_batch(&format!(
            "CREATE TABLE t (w BIGINT, x BIGINT);
             CREATE INDEX t_w ON t (w);
             CREATE TABLE log (x BIGINT);
             CREATE INDEX log_x ON log (x);
             INSERT INTO t SELECT n % {WRITERS}, -1
                 FROM generate_series(0, {}) AS g(n);
             CREATE VIEW low AS SELECT w, x FROM t;
             CREATE VIEW v AS SELECT * FROM low;",
            ROWS * WRITERS - 1
        ))
        .unwrap();
    let stop = AtomicBool::new(false);
    let [automatic, triggered, stale] = [const { AtomicUsize::new(0) }; 3];
    thread::scope(|scope| {
        let (db, stop) = (&db, &stop);
        let (automatic, triggered, stale) = (&automatic, &triggered, &stale);
        for view in ["v", "low"] {
            scope.spawn(move || {
                let mut s = SqlSession::new(db.clone());
                let create = format!(
                    "CREATE TRIGGER g INSTEAD OF UPDATE ON {view} FOR EACH ROW BEGIN
                     INSERT INTO log VALUES (NEW.x); END"
                );
                while !stop.load(Ordering::Acquire) {
                    s.execute(&create).unwrap();
                    thread::sleep(std::time::Duration::from_micros(300));
                    s.execute(&format!("DROP TRIGGER g ON {view}")).unwrap();
                    thread::sleep(std::time::Duration::from_micros(300));
                }
            });
        }
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                scope.spawn(move || {
                    let mut s = SqlSession::new(db.clone());
                    let sql = "UPDATE v SET x = $1 WHERE w = $2";
                    let mut stmt = None;
                    for round in 0..ROUNDS {
                        let x = round * WRITERS + w;
                        if stmt.is_none() {
                            stmt = match s.prepare(sql) {
                                Ok(stmt) => Some(stmt),
                                // The trigger below stands alone right now.
                                Err(Error::SqlPlan(_)) => continue,
                                Err(e) => panic!("prepare: {e:?}"),
                            };
                        }
                        let args = [Value::Int64(x), Value::Int64(w)];
                        let done = match s.execute_prepared(stmt.as_ref().unwrap(), &args) {
                            Ok(_) => true,
                            Err(Error::StatementInvalidated(_)) => {
                                stale.fetch_add(1, Ordering::Relaxed);
                                stmt = None;
                                false
                            }
                            Err(e) => panic!("update: {e:?}"),
                        };
                        let count = |s: &mut SqlSession, table: &str| {
                            let sql = format!("SELECT COUNT(*) FROM {table} WHERE x = {x}");
                            match query(s, &sql)[0][0] {
                                Value::Int64(n) => n,
                                ref v => panic!("{v:?}"),
                            }
                        };
                        match (done, count(&mut s, "t"), count(&mut s, "log")) {
                            (true, ROWS, 0) => automatic.fetch_add(1, Ordering::Relaxed),
                            (true, 0, ROWS) => triggered.fetch_add(1, Ordering::Relaxed),
                            (false, 0, 0) => 0,
                            split => panic!("round {round} of writer {w}: {split:?}"),
                        };
                    }
                })
            })
            .collect();
        let results: Vec<_> = writers.into_iter().map(|h| h.join()).collect();
        stop.store(true, Ordering::Release);
        for r in results {
            r.unwrap();
        }
    });
    for (what, n) in [
        ("automatic", automatic),
        ("triggered", triggered),
        ("stale", stale),
    ] {
        assert!(n.into_inner() > 0, "no {what} write");
    }
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

fn query(s: &mut fdb::SqlSession, sql: &str) -> Vec<Vec<Value>> {
    match s.execute(sql) {
        Ok(fdb::SqlResult::Query { rows, .. }) => rows,
        other => panic!("{sql}: {other:?}"),
    }
}

/// Several threads fight for the same streams while other transactions, a checkpointer and a CDC
/// consumer get in their way. Every number must be applied exactly once.
#[test]
fn racing_handles_apply_every_batch_once() {
    use fdb::exec::batch::rows_to_record_batch;
    use fdb::{CdcSubscription, Error, ExecBatch, IngestDelta, PushOutcome};
    const STREAMS: i64 = 2;
    const THREADS: usize = 6;
    const BATCHES: u64 = 300;

    let dir = test_dir("racing_ingest_streams");
    let config = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, config.clone()).unwrap());
    let id = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("stream", DataType::Int64, false),
                ColumnDef::new("seq", DataType::Int64, false),
            ],
        )
        .unwrap();
    db.create_index("t_unique", id, vec![0, 1], true).unwrap();
    let schema = db.table_schema(id).unwrap().to_arrow_schema(None, false);
    let target = db.ingest_target("t").unwrap();

    let stop = AtomicBool::new(false);
    let (fenced, duplicates) = (AtomicUsize::new(0), AtomicUsize::new(0));
    thread::scope(|scope| {
        let (db, schema, target, stop) = (&db, &schema, &target, &stop);
        let (fenced, duplicates) = (&fenced, &duplicates);
        // A slot that comes and goes makes transactions fail with `CdcConsumerRaced`.
        scope.spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let from = db.latest_commit_ts() + 1;
                let slot = match db.create_cdc_slot("s", from, CdcSubscription::AllTables) {
                    Ok(slot) => slot,
                    // A commit was faster.
                    Err(Error::CdcSlotExpired { .. }) => continue,
                    Err(e) => panic!("create slot: {e:?}"),
                };
                thread::sleep(std::time::Duration::from_millis(2));
                db.drop_cdc_slot("s", slot.generation).unwrap();
                db.list_ingest_streams().unwrap();
                db.checkpoint().unwrap();
            }
        });
        // Holds keys that the streams are about to insert, and rolls back.
        scope.spawn(move || {
            let mut n = 0;
            while !stop.load(Ordering::Acquire) {
                n += 1;
                let streams = db.list_ingest_streams().unwrap();
                let next = streams.first().map_or(1, |s| s.position.last_seq + 2) as i64;
                let mut txn = db.begin_txn();
                match txn.insert(id, vec![Value::Int64(n % STREAMS), Value::Int64(next)]) {
                    Ok(_) => thread::sleep(std::time::Duration::from_millis(1)),
                    Err(Error::UniqueViolation { .. } | Error::WriteConflict { .. }) => {}
                    Err(e) => panic!("insert: {e:?}"),
                }
                txn.abort().unwrap();
            }
        });
        let pushers: Vec<_> = (0..THREADS)
            .map(|thread| {
                scope.spawn(move || {
                    let number = thread as i64 % STREAMS;
                    let name = format!("stream-{number}");
                    'open: loop {
                        let mut stream = db.open_ingest_stream(&name).unwrap();
                        // Take turns, but do not wait for each other.
                        for step in 0.. {
                            let last = match stream.position() {
                                Ok(position) => position.last_seq,
                                Err(Error::IngestStreamFenced(_)) => {
                                    fenced.fetch_add(1, Ordering::Relaxed);
                                    // Give the new owner time for some batches.
                                    thread::sleep(std::time::Duration::from_millis(3));
                                    continue 'open;
                                }
                                Err(e) => panic!("position: {e:?}"),
                            };
                            if last == BATCHES {
                                return;
                            }
                            // Now and then, send the last batch again.
                            let seq = if step % 7 == 3 { last.max(1) } else { last + 1 };
                            let row = vec![Value::Int64(number), Value::Int64(seq as i64)];
                            let delta = [IngestDelta {
                                target: target.clone(),
                                rows: ExecBatch::new(rows_to_record_batch(schema, &[row]).unwrap()),
                            }];
                            match stream.push(seq, &delta) {
                                Ok(PushOutcome::Applied { .. }) => {}
                                Ok(PushOutcome::AlreadyApplied { .. }) => {
                                    duplicates.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(
                                    Error::IngestStreamFenced(_)
                                    | Error::WriteConflict { .. }
                                    | Error::CdcConsumerRaced { .. },
                                ) => {}
                                Err(e) => panic!("push: {e:?}"),
                            }
                        }
                    }
                })
            })
            .collect();
        let results: Vec<_> = pushers.into_iter().map(|h| h.join()).collect();
        stop.store(true, Ordering::Release);
        for result in results {
            result.unwrap();
        }
    });
    assert!(fenced.into_inner() > 0, "no handle was fenced");
    assert!(duplicates.into_inner() > 0, "no batch was repeated");

    let check = |db: &Arc<Database>| {
        let mut s = fdb::SqlSession::new(Arc::clone(db));
        let counts = query(
            &mut s,
            "SELECT stream, COUNT(*), MIN(seq), MAX(seq) FROM t GROUP BY stream ORDER BY stream",
        );
        let expected: Vec<Vec<Value>> = (0..STREAMS)
            .map(|n| {
                let all = BATCHES as i64;
                [n, all, 1, all].map(Value::Int64).to_vec()
            })
            .collect();
        assert_eq!(counts, expected);
        for stream in db.list_ingest_streams().unwrap() {
            assert_eq!(stream.position.last_seq, BATCHES);
        }
    };
    check(&db);
    drop(db);
    check(&Arc::new(Database::open(&dir, config).unwrap()));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Applications edit a synchronous and a lagging view of one table while SQL changes the same
/// rows. Each client checks after every step that it shows no edit twice. In the end, all clients
/// show what the views contain.
#[test]
fn clients_of_views_converge_while_others_write() {
    use support::view_client::ViewClient;
    use support::{PRODUCTS, Rng, random_change};
    const STEPS: usize = 600;

    let dir = test_dir("view_clients");
    let config = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let mut sql = fdb::SqlSession::new(Arc::clone(&db));
    sql.execute_batch(PRODUCTS).unwrap();
    sql.execute_batch(
        "INSERT INTO products SELECT n, 'start', n, n, TRUE FROM generate_series(3, 40) AS g(n);
         CREATE MATERIALIZED VIEW current REFRESH SYNC AS
             SELECT id, name, price FROM products WHERE listed;
         CREATE MATERIALIZED VIEW lagging REFRESH ASYNC AS
             SELECT id, name, price FROM products WHERE listed",
    )
    .unwrap();

    let stop = AtomicBool::new(false);
    let shapes = [
        ("current", false),
        ("current", true),
        ("lagging", false),
        ("lagging", true),
    ];
    let mut clients: Vec<_> = thread::scope(|scope| {
        let (db, stop) = (&db, &stop);
        scope.spawn(move || {
            let mut rng = Rng(71);
            let mut sql = fdb::SqlSession::new(Arc::clone(db));
            for step in 0.. {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                let change = match rng.below(3) {
                    0 => "listed = NOT listed, name = name || '!'".into(),
                    _ => format!("name = 'table-{step}', cost = cost + 1"),
                };
                let id = rng.below(40);
                match sql.execute(&format!("UPDATE products SET {change} WHERE id = {id}")) {
                    Ok(_) | Err(fdb::Error::WriteConflict { .. }) => {}
                    Err(e) => panic!("update: {e:?}"),
                }
                thread::sleep(std::time::Duration::from_micros(300));
            }
        });
        scope.spawn(move || {
            let table = db.table_id("products").unwrap();
            while !stop.load(Ordering::Acquire) {
                db.vacuum(table).unwrap();
                db.checkpoint().unwrap();
                thread::sleep(std::time::Duration::from_millis(5));
            }
        });
        let running = Arc::new(());
        let workers: Vec<_> = (shapes.into_iter().enumerate())
            .map(|(i, (view, durable))| {
                let running = Arc::clone(&running);
                scope.spawn(move || {
                    let mut rng = Rng(72 + i as u64);
                    let mut client = ViewClient::new(db, &format!("client-{i}"), view, durable);
                    for step in 0..STEPS {
                        match rng.below(20) {
                            0..=6 => client.edit(random_change(&mut rng, i, step)),
                            7..=12 => _ = client.push(),
                            13..=17 => client.receive(),
                            18 => client.push_without_answer(),
                            _ => client.reconnect(),
                        }
                        client.check();
                    }
                    // The others may need much longer, and a feed that nobody reads expires.
                    let others = Arc::downgrade(&running);
                    drop(running);
                    while others.strong_count() > 0 {
                        client.receive();
                        client.check();
                        thread::sleep(std::time::Duration::from_micros(100));
                    }
                    client
                })
            })
            .collect();
        drop(running);
        let results: Vec<_> = workers.into_iter().map(|h| h.join()).collect();
        stop.store(true, Ordering::Release);
        results.into_iter().map(|r| r.unwrap()).collect()
    });

    for client in &mut clients {
        client.settle();
        client.check();
    }
    let last = db.latest_commit_ts();
    let rows = query(
        &mut sql,
        "SELECT id, name, price FROM products WHERE listed",
    );
    let expected = fdb::ZSet::from_pairs(rows.iter().map(|row| (fdb::values_to_tuple(row), 1)));
    for client in &mut clients {
        client.catch_up(last);
        assert_eq!(client.displayed(), expected);
    }
    let conflicts: usize = clients.iter().map(|client| client.conflicts).sum();
    println!("{conflicts} conflicts");
    assert!(conflicts > 0);
    drop((clients, sql, db));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Two copies in a row follow a source that several threads write. Every commit keeps the sum over
/// two tables, so a reader notices a commit that is applied in part, twice or out of order.
#[test]
fn copies_follow_a_busy_source_while_they_are_read_and_maintained() {
    use fdb::{DatabaseSource, Error, ReplicationScope, SqlSession, SubscriptionOptions};
    const ACCOUNTS: u64 = 60;
    const SUM: &str = "SELECT (SELECT SUM(n) FROM x) + (SELECT SUM(n) FROM y)";
    let dirs = ["source", "middle", "last"].map(|name| test_dir(&format!("follow_{name}")));
    let config = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let open = |dir| Arc::new(Database::open(dir, config.clone()).unwrap());
    let [source, middle, last] = dirs.each_ref().map(open);
    SqlSession::new(Arc::clone(&source))
        .execute_batch(&format!(
            "CREATE TABLE x (id BIGINT PRIMARY KEY, n BIGINT NOT NULL);
             CREATE TABLE y (id BIGINT NOT NULL, n BIGINT NOT NULL);
             INSERT INTO x SELECT i, 100 FROM generate_series(1, {ACCOUNTS}) AS g(i);
             INSERT INTO y SELECT i, 100 FROM generate_series(1, {ACCOUNTS}) AS g(i);"
        ))
        .unwrap();
    let total = Value::Int64(200 * ACCOUNTS as i64);
    let from = |db: &Arc<Database>| Box::new(DatabaseSource::new(Arc::clone(db)));
    let all = || SubscriptionOptions::new(ReplicationScope::AllTables);
    let near = middle.create_subscription("sub", from(&source), all());
    let near = near.unwrap().spawn().unwrap();
    let far = last.create_subscription("sub", from(&middle), all());
    let far = far.unwrap().spawn().unwrap();
    SqlSession::new(Arc::clone(&middle))
        .execute("CREATE MATERIALIZED VIEW per_id REFRESH SYNC AS SELECT id, SUM(n) AS n FROM y GROUP BY id")
        .unwrap();

    let stop = AtomicBool::new(false);
    let reads = AtomicUsize::new(0);
    thread::scope(|scope| {
        let (stop, reads, total) = (&stop, &reads, &total);
        for db in [&middle, &last] {
            scope.spawn(move || {
                let mut session = SqlSession::new(Arc::clone(db));
                while !stop.load(Ordering::Acquire) {
                    assert_eq!(query(&mut session, SUM), [[total.clone()]]);
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            });
            scope.spawn(move || {
                let tables = ["x", "y"].map(|name| db.table_id(name).unwrap());
                while !stop.load(Ordering::Acquire) {
                    for table in tables {
                        db.vacuum(table).unwrap();
                    }
                    db.checkpoint().unwrap();
                    db.list_subscriptions().unwrap();
                    thread::sleep(std::time::Duration::from_millis(100));
                }
            });
        }
        scope.spawn(|| {
            while !stop.load(Ordering::Acquire) {
                source.checkpoint().unwrap();
                thread::sleep(std::time::Duration::from_millis(100));
            }
        });
        // One worker is replaced now and then.
        let restarts = scope.spawn(|| {
            let mut near = Some(near);
            while !stop.load(Ordering::Acquire) {
                thread::sleep(std::time::Duration::from_millis(200));
                near.take().unwrap().stop().unwrap();
                let sub = middle.attach_subscription("sub", from(&source)).unwrap();
                near = Some(sub.spawn().unwrap());
            }
            near.unwrap()
        });
        let writers: Vec<_> = (0..3u64)
            .map(|writer| {
                let source = &source;
                scope.spawn(move || {
                    let mut session = SqlSession::new(Arc::clone(source));
                    let mut state = 0x9e37_79b9 * (writer + 1);
                    let mut below = |n: u64| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        state % n
                    };
                    let mut commits = 0;
                    while commits < 200 {
                        let (from, to) = (below(ACCOUNTS) + 1, below(ACCOUNTS) + 1);
                        // The second table has no key and several rows with the same ID.
                        let second = match commits % 5 {
                            0 => format!("INSERT INTO y VALUES ({to}, 1)"),
                            _ => format!("UPDATE y SET n = n + 1 WHERE id = {to}"),
                        };
                        let mut transfer = || {
                            session.execute("BEGIN")?;
                            let added = match session.execute(&second)? {
                                fdb::SqlResult::Mutation { rows_affected, .. } => rows_affected,
                                other => panic!("{other:?}"),
                            };
                            session.execute(&format!(
                                "UPDATE x SET n = n - {added} WHERE id = {from}"
                            ))?;
                            session.execute("COMMIT")
                        };
                        match transfer() {
                            Ok(_) => commits += 1,
                            Err(Error::WriteConflict { .. } | Error::CdcConsumerRaced { .. }) => {
                                let _ = session.execute("ROLLBACK");
                            }
                            Err(e) => panic!("transfer: {e:?}"),
                        }
                    }
                })
            })
            .collect();
        let results: Vec<_> = writers.into_iter().map(|h| h.join()).collect();
        // How long this takes depends on the load, but it must not stall.
        let arrive = |copy: &Database, commit_ts| {
            let second = Some(std::time::Duration::from_secs(1));
            let (mut position, mut stalled) = (0, 0);
            while !copy.wait_for_source_commit("sub", commit_ts, second)? {
                let status = copy.list_subscriptions()?.remove(0);
                stalled = if status.position > position {
                    0
                } else {
                    stalled + 1
                };
                position = status.position;
                if stalled == 60 {
                    return Err(Error::SqlExec(format!(
                        "no progress to {commit_ts}: {status:?}"
                    )));
                }
            }
            Ok(())
        };
        let began = std::time::Instant::now();
        let arrived = arrive(&middle, source.latest_commit_ts())
            .and_then(|()| arrive(&last, middle.latest_commit_ts()));
        println!("caught up in {:?}", began.elapsed());
        stop.store(true, Ordering::Release);
        let near = restarts.join().unwrap();
        for result in results {
            result.unwrap();
        }
        arrived.unwrap();
        near.stop().unwrap();
        far.stop().unwrap();
    });
    assert!(reads.into_inner() > 0);
    for sql in [
        "SELECT id, n FROM x ORDER BY id",
        "SELECT id, n FROM y ORDER BY id, n",
    ] {
        let [expected, near, far] =
            [&source, &middle, &last].map(|db| query(&mut SqlSession::new(Arc::clone(db)), sql));
        assert_eq!(expected, near, "{sql}");
        assert_eq!(expected, far, "{sql}");
    }
    let mut session = SqlSession::new(Arc::clone(&middle));
    let view = query(&mut session, "SELECT id, n FROM per_id ORDER BY id");
    let table = query(
        &mut session,
        "SELECT id, SUM(n) FROM y GROUP BY id ORDER BY id",
    );
    assert_eq!(view, table);
    drop(session);
    drop((last, middle, source));
    for dir in dirs {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// The schema of the source changes while others write to it, and while the copy is read, vacuumed
/// and checkpointed. Dropping a table there has to find a moment between two queries.
#[test]
fn copies_follow_changes_of_the_schema_while_they_are_read_and_maintained() {
    use fdb::{DatabaseSource, Error, ReplicationScope, SqlSession, SubscriptionOptions};
    const ROUNDS: usize = 25;
    let dirs = ["source", "copy"].map(|name| test_dir(&format!("follow_ddl_{name}")));
    let config = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let open = |dir| Arc::new(Database::open(dir, config.clone()).unwrap());
    let [source, copy] = dirs.each_ref().map(open);
    SqlSession::new(Arc::clone(&source))
        .execute_batch(
            "CREATE TABLE x (id BIGINT PRIMARY KEY, n BIGINT NOT NULL);
             INSERT INTO x SELECT i, 100 FROM generate_series(1, 20) AS g(i)",
        )
        .unwrap();
    let worker = copy
        .create_subscription(
            "sub",
            Box::new(DatabaseSource::new(Arc::clone(&source))),
            SubscriptionOptions::new(ReplicationScope::AllTables),
        )
        .unwrap()
        .spawn()
        .unwrap();
    let stop = AtomicBool::new(false);
    let pause = |ms| thread::sleep(std::time::Duration::from_millis(ms));
    thread::scope(|scope| {
        let (stop, source, copy) = (&stop, &source, &copy);
        for _ in 0..2 {
            scope.spawn(move || {
                let mut session = SqlSession::new(Arc::clone(copy));
                while !stop.load(Ordering::Acquire) {
                    let sum = query(&mut session, "SELECT SUM(n) FROM x");
                    assert_eq!(sum, [[Value::Int64(2000)]]);
                    for name in copy.list_tables() {
                        // The table may be gone or have another name by now.
                        let _ = session.execute(&format!("SELECT * FROM {name}"));
                    }
                    pause(2);
                }
            });
        }
        for db in [source, copy] {
            scope.spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    db.vacuum(db.table_id("x").unwrap()).unwrap();
                    db.checkpoint().unwrap();
                    pause(50);
                }
            });
        }
        scope.spawn(move || {
            let mut session = SqlSession::new(Arc::clone(source));
            let mut n = 0;
            while !stop.load(Ordering::Acquire) {
                n += 1;
                let (from, to) = (n % 20 + 1, n * 7 % 20 + 1);
                let sql = format!(
                    "UPDATE x SET n = n + CASE WHEN id = {to} THEN 1 ELSE 0 END
                         - CASE WHEN id = {from} THEN 1 ELSE 0 END WHERE id IN ({from}, {to})"
                );
                session.execute(&sql).unwrap();
                pause(1);
            }
        });
        let changes = scope.spawn(move || {
            let mut session = SqlSession::new(Arc::clone(source));
            let mut run = |sql: &str| loop {
                match session.execute(sql) {
                    Ok(_) => return,
                    Err(Error::TransactionsActive(_) | Error::CdcConsumerRaced { .. }) => {
                        thread::yield_now()
                    }
                    Err(e) => panic!("{sql}: {e:?}"),
                }
            };
            for round in 0..ROUNDS {
                // A renamed table keeps the name of its key, so each needs another one.
                run(&format!(
                    "CREATE TABLE t (id BIGINT, n BIGINT, CONSTRAINT k{round} PRIMARY KEY (id))"
                ));
                run("INSERT INTO t SELECT i, i FROM generate_series(1, 50) AS g(i)");
                run("ALTER TABLE t ADD COLUMN c BIGINT NOT NULL DEFAULT 3");
                run("UPDATE t SET c = n WHERE id > 25");
                run(&format!("ALTER TABLE t RENAME TO t{round}"));
                if round >= 3 {
                    run(&format!("DROP TABLE t{}", round - 3));
                }
            }
        });
        let changed = changes.join();
        let latest = source.latest_commit_ts();
        let minute = Some(std::time::Duration::from_secs(60));
        let arrived = copy.wait_for_source_commit("sub", latest, minute);
        stop.store(true, Ordering::Release);
        changed.unwrap();
        assert!(arrived.unwrap(), "{:?}", copy.list_subscriptions());
    });
    let latest = source.latest_commit_ts();
    let minute = Some(std::time::Duration::from_secs(60));
    assert!(copy.wait_for_source_commit("sub", latest, minute).unwrap());
    worker.stop().unwrap();
    assert_eq!(source.list_tables(), copy.list_tables());
    assert_eq!(copy.list_tables().len(), 4);
    for name in source.list_tables() {
        let [left, right] = [&source, &copy].map(|db| {
            let mut session = SqlSession::new(Arc::clone(db));
            query(&mut session, &format!("SELECT * FROM {name} ORDER BY id"))
        });
        assert_eq!(left, right, "{name}");
    }
    drop((source, copy));
    for dir in dirs {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// One thread grants and revokes while others create views, read, stream, follow changes and
/// write. Nobody sees a row of a view after a change of rights has returned that hides it.
#[test]
fn no_reader_sees_a_row_after_its_right_was_revoked() {
    use fdb::exec::batch::rows_to_record_batch;
    use fdb::{CdcEntry, CdcReadEvent, CdcSubscription, Error, ExecBatch, IngestDelta};
    use fdb::{SqlResult, SqlSession};
    use std::sync::atomic::AtomicU64;
    use std::time::{Duration, Instant};

    /// What `app` may read: nothing, or the rows of one space. Each differs from the one before.
    const SPACES: [Option<i64>; 3] = [Some(1), None, Some(2)];
    const CHANGES: usize = 159;
    /// How often each case should occur. On a busy machine, this takes more changes. If it takes too
    /// long, once is enough: a wrong row fails the test anyway.
    const ENOUGH: usize = 11;
    /// Changes that have begun and that have returned. The number of the last one says what is
    /// allowed as long as no other one has begun.
    struct Phase {
        begun: AtomicU64,
        returned: AtomicU64,
    }
    impl Phase {
        /// `see` returns the spaces of the rows it saw. `None` if it failed.
        fn check(&self, what: &str, see: impl FnOnce() -> Option<Vec<i64>>) -> bool {
            let before = self.returned.load(Ordering::SeqCst);
            let seen = see();
            // Anything between these two changes may have been in effect.
            let after = self.begun.load(Ordering::SeqCst);
            let Some(seen) = seen else { return false };
            let allowed: Vec<_> = (before..=after)
                .filter_map(|n| SPACES[n as usize % SPACES.len()])
                .collect();
            assert!(
                seen.iter().all(|space| allowed.contains(space)),
                "{what} saw {seen:?} between the changes {before} and {after}"
            );
            !seen.is_empty()
        }
    }
    fn spaces(rows: &[Vec<Value>]) -> Vec<i64> {
        let space = |row: &Vec<Value>| match row[0] {
            Value::Int64(space) => space,
            ref other => panic!("{other:?}"),
        };
        rows.iter().map(space).collect()
    }
    /// The errors of losing against a change of rights or another thread that drops the view.
    fn is_race(error: &Error) -> bool {
        matches!(
            error,
            Error::RightsChanged(_)
                | Error::TableNotFound(_)
                | Error::TableIdNotFound(_)
                | Error::StatementInvalidated(_)
                | Error::SqlPlan(_)
                | Error::SqlExec(_)
                | Error::AccessDenied { .. }
                | Error::TransactionsActive(_)
                | Error::CdcInvalidSubscription(_)
                | Error::CdcStaleGeneration(_)
                | Error::CdcSlotNotFound(_)
                | Error::CdcConsumerRaced { .. }
                | Error::IngestTargetInvalid(_)
                | Error::IngestConflict { .. }
        )
    }
    #[track_caller]
    fn or_race<T>(result: fdb::Result<T>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(error) if is_race(&error) => None,
            Err(error) => panic!("{error:?}"),
        }
    }

    let dir = test_dir("rights_race");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let as_app = |db: &Arc<Database>| {
        let mut session = SqlSession::new(Arc::clone(db));
        session.set_user(Some("app")).unwrap();
        session
    };
    SqlSession::new(Arc::clone(&db))
        .execute_batch(
            "CREATE TABLE t (space BIGINT NOT NULL, id BIGINT PRIMARY KEY, n BIGINT NOT NULL);
             CREATE USER app; GRANT CREATE VIEW ON DATABASE TO app;
             GRANT SELECT, INSERT ON t TO app WHERE space = 1;
             INSERT INTO t VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0);",
        )
        .unwrap();
    as_app(&db)
        .execute("CREATE VIEW plain AS SELECT space, id, n FROM t")
        .unwrap();
    let phase = Phase {
        begun: AtomicU64::new(0),
        returned: AtomicU64::new(0),
    };
    let stop = AtomicBool::new(false);
    let counts = [const { AtomicUsize::new(0) }; 7];
    let [created, reads, streams, changes, slots, builds, writes] = &counts;
    let count = |counter: &AtomicUsize, seen: bool| {
        counter.fetch_add(usize::from(seen), Ordering::Relaxed);
    };
    let changes = thread::scope(|scope| {
        let (db, phase, stop, as_app) = (&db, &phase, &stop, &as_app);
        let counts = &counts;
        let changer = scope.spawn(move || {
            let enough = || counts.iter().all(|c| c.load(Ordering::Relaxed) >= ENOUGH);
            let deadline = Instant::now() + Duration::from_secs(120);
            for i in 1.. {
                let change = match SPACES[i % SPACES.len()] {
                    None => "REVOKE SELECT, INSERT ON t FROM app".to_string(),
                    Some(space) => {
                        format!("GRANT SELECT, INSERT ON t TO app WHERE space = {space}")
                    }
                };
                phase.begun.store(i as u64, Ordering::SeqCst);
                db.change_rights(&[change.as_str()]).unwrap();
                phase.returned.store(i as u64, Ordering::SeqCst);
                // Every view with other rights is gone or unreadable.
                let pause = Duration::from_millis([0, 10, 10, 60][i % 4]);
                // On a busy machine, a slot needs longer to be created and read.
                thread::sleep(pause * if i > CHANGES { 5 } else { 1 });
                // The last change lets `app` read something.
                let last = i >= CHANGES && SPACES[i % SPACES.len()].is_some();
                if last && (enough() || Instant::now() > deadline) {
                    return i;
                }
            }
            unreachable!()
        });
        // Views of the user, and one of the host above them.
        for (name, mode) in [
            ("m", ""),
            ("lazy", " REFRESH ASYNC"),
            ("memory", " IN MEMORY"),
        ] {
            scope.spawn(move || {
                let mut app = as_app(db);
                let mut host = SqlSession::new(Arc::clone(db));
                let sql = format!("CREATE MATERIALIZED VIEW {name}{mode} AS SELECT * FROM t");
                let above = format!(
                    "CREATE MATERIALIZED VIEW {name}_above{mode} AS SELECT space, id FROM {name}"
                );
                while !stop.load(Ordering::Acquire) {
                    count(created, or_race(app.execute(&sql)).is_some());
                    count(builds, or_race(host.execute(&above)).is_some());
                    thread::sleep(Duration::from_millis(1));
                }
            });
        }
        for user in [true, false] {
            scope.spawn(move || {
                let mut session = match user {
                    true => as_app(db),
                    false => SqlSession::new(Arc::clone(db)),
                };
                while !stop.load(Ordering::Acquire) {
                    for name in ["m", "lazy", "memory", "plain", "t", "m_above", "lazy_above"] {
                        // The host reads all of the table.
                        if name == "t" && !user {
                            continue;
                        }
                        let sql = format!("SELECT space FROM {name}");
                        let seen = phase.check(name, || match or_race(session.execute(&sql))? {
                            SqlResult::Query { rows, .. } => Some(spaces(&rows)),
                            other => panic!("{other:?}"),
                        });
                        count(reads, seen);
                    }
                }
            });
        }
        // A stream sees what was allowed when it began, but nothing once a change has returned.
        scope.spawn(move || {
            let session = as_app(db);
            while !stop.load(Ordering::Acquire) {
                for name in ["m", "plain", "t"] {
                    let start = phase.returned.load(Ordering::SeqCst);
                    let sql = format!("SELECT space FROM {name}");
                    let Some(mut stream) = or_race(session.execute_stream(&sql)) else {
                        continue;
                    };
                    let begun = phase.begun.load(Ordering::SeqCst);
                    if start % 2 == 0 {
                        thread::sleep(Duration::from_millis(2));
                    }
                    let returned = phase.returned.load(Ordering::SeqCst);
                    if let Some(Ok(_)) = stream.next() {
                        assert!(returned <= begun, "a stream of {name} outlived a change");
                        count(streams, true);
                    }
                }
            }
        });
        // Changes of a view, by subscription and by slot.
        let see = |batch: fdb::CdcBatch| {
            let mut rows = Vec::new();
            for entry in batch.entries {
                if let CdcEntry::ViewZSetDelta { delta, .. } = entry {
                    let cancelled = AtomicBool::new(false);
                    let mut scan = delta.scan_all(&cancelled).unwrap();
                    while let Some(batch) = scan.next_payload_batch().unwrap() {
                        batch.append_rows(&mut rows).unwrap();
                    }
                }
            }
            spaces(&rows)
        };
        scope.spawn(move || {
            while !stop.load(Ordering::Acquire) {
                for name in ["m", "lazy", "memory"] {
                    let Some(mut reader) = or_race(db.open_view_cdc_reader(name)) else {
                        continue;
                    };
                    for _ in 0..20 {
                        let mut ended = false;
                        let seen = phase.check(name, || {
                            let wait = Some(Duration::from_millis(5));
                            let read = or_race(reader.next_batch_blocking(wait));
                            ended = read.is_none();
                            Some(see(read??))
                        });
                        count(changes, seen);
                        if ended {
                            break;
                        }
                    }
                }
            }
        });
        scope.spawn(move || {
            let mut number = 0;
            while !stop.load(Ordering::Acquire) {
                for name in ["m", "lazy"] {
                    number += 1;
                    let slot = format!("slot_{number}");
                    let created = or_race(db.create_view_cdc_slot_with_snapshot(&slot, name));
                    let Some((created, snapshot)) = created else {
                        continue;
                    };
                    let seen = phase.check(name, || {
                        let mut rows = Vec::new();
                        or_race(snapshot.scan(|batch| batch.append_rows(&mut rows)))?;
                        Some(spaces(&rows))
                    });
                    count(slots, seen);
                    let generation = created.generation;
                    if or_race(db.complete_cdc_bootstrap(&slot, generation)).is_none() {
                        continue;
                    }
                    let Some(mut reader) = or_race(db.open_cdc_slot(&slot)) else {
                        continue;
                    };
                    for _ in 0..10 {
                        let mut ended = false;
                        phase.check(name, || {
                            let wait = Some(Duration::from_millis(5));
                            let read = or_race(reader.next_event_blocking(wait));
                            ended = read.is_none();
                            match read?? {
                                CdcReadEvent::Batch(batch) => Some(see(batch)),
                                CdcReadEvent::Progress { .. } => None,
                            }
                        });
                        if ended {
                            break;
                        }
                    }
                    if number % 3 != 0 {
                        or_race(db.drop_cdc_slot(&slot, generation));
                    }
                }
            }
        });
        // The host changes rows of both spaces. The user writes through a view.
        scope.spawn(move || {
            let mut host = SqlSession::new(Arc::clone(db));
            let mut id = 100;
            while !stop.load(Ordering::Acquire) {
                id += 1;
                let space = 1 + id % 2;
                let old = id - 50;
                for sql in [
                    format!("INSERT INTO t VALUES ({space}, {id}, 0)"),
                    format!("DELETE FROM t WHERE id = {old}"),
                ] {
                    or_race(host.execute(&sql));
                }
                if id % 64 == 0 {
                    db.checkpoint().unwrap();
                }
                thread::sleep(Duration::from_millis(1));
            }
        });
        scope.spawn(move || {
            let mut app = as_app(db);
            let mut id = 1_000_000;
            while !stop.load(Ordering::Acquire) {
                id += 1;
                let space = 1 + id % 2;
                let seen = phase.check("a write", || {
                    let target = or_race(app.ingest_target("plain"))?;
                    let row = vec![Value::Int64(space), Value::Int64(id), Value::Int64(0)];
                    let rows = rows_to_record_batch(target.schema(), &[row]).unwrap();
                    let weights = arrow_array::Int64Array::from(vec![1]);
                    let rows = ExecBatch::with_weights(rows, weights).unwrap();
                    or_race(app.apply_zset(&[IngestDelta { target, rows }]))?;
                    Some(vec![space])
                });
                count(writes, seen);
            }
        });
        let changed = changer.join();
        stop.store(true, Ordering::Release);
        changed.unwrap()
    });
    let counts = counts.each_ref().map(|c| c.load(Ordering::Relaxed));
    println!("{changes} changes of rights");
    println!("created, reads, streams, changes, slots, above, writes: {counts:?}");
    assert!(counts.iter().all(|&count| count > 0), "{counts:?}");

    // What is left has the rights of now, and so it has after a restart.
    let mut host = SqlSession::new(Arc::clone(&db));
    let allowed = SPACES[changes % SPACES.len()].unwrap();
    let truth = format!("SELECT id FROM t WHERE space = {allowed} ORDER BY id");
    let truth = query(&mut host, &truth);
    let check = |db: &Arc<Database>| {
        let mut host = SqlSession::new(Arc::clone(db));
        for name in db.list_views() {
            let now = db.latest_commit_ts();
            assert!(db.wait_for_view_commit_ts(&name, now, None).unwrap());
            let sql = format!("SELECT id FROM {name} ORDER BY id");
            assert_eq!(query(&mut host, &sql), truth, "{name}");
        }
        assert_eq!(query(&mut host, "SELECT id FROM plain ORDER BY id"), truth);
        let views = db.list_views();
        for slot in db.list_cdc_slots() {
            let CdcSubscription::View { view_id, .. } = slot.subscription else {
                panic!("{slot:?}")
            };
            let mut views = views.iter().map(|name| db.get_view(name).unwrap());
            assert!(views.any(|view| view.view_id() == view_id), "{slot:?}");
        }
    };
    check(&db);
    drop(host);
    drop(Arc::into_inner(db).unwrap());
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    check(&db);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The right of a user changes while subscriptions are created and followed with it. No event
/// arrives after a change has returned that hides one of its rows.
#[test]
fn no_subscription_delivers_a_row_after_its_right_was_revoked() {
    use fdb::ingest::FrameEntry;
    use fdb::{DatabaseSource, Error, ReplicationScope, ReplicationSource};
    use fdb::{ExecBatch, SnapshotEvent, SourceEvent, SqlSession};
    use std::sync::atomic::AtomicU64;
    use std::time::{Duration, Instant};

    /// The space that `app` reads after each change. Each differs from the one before.
    const SPACES: [Option<i64>; 4] = [Some(1), None, Some(2), Some(1 << 40)];
    const CHANGES: u64 = 240;
    /// How often each case should occur. On a busy machine, this takes more changes. If it takes too
    /// long, once is enough: a wrong row fails the test anyway.
    const ENOUGH: usize = 11;

    fn spaces(rows: &ExecBatch) -> Vec<i64> {
        let mut values = Vec::new();
        rows.append_rows(&mut values).unwrap();
        let space = |row: &Vec<Value>| match row[0] {
            Value::Int64(space) => space,
            ref other => panic!("{other:?}"),
        };
        values.iter().map(space).collect()
    }
    let dir = test_dir("subscription_rights_race");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let grant = |space: i64| {
        let to = format!("TO app WHERE space = {space}");
        [
            format!("GRANT SELECT ON t {to}"),
            format!("GRANT SELECT ON v {to}"),
        ]
    };
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE t (space BIGINT NOT NULL, id BIGINT PRIMARY KEY);
         INSERT INTO t VALUES (1, 1), (2, 2), (3, 3);
         CREATE MATERIALIZED VIEW v AS SELECT space, id FROM t;
         CREATE USER app;",
    )
    .unwrap();
    host.execute_batch(&grant(1).join(";")).unwrap();
    drop(host);
    let (begun, returned) = (AtomicU64::new(0), AtomicU64::new(0));
    let stop = AtomicBool::new(false);
    let counts = [const { AtomicUsize::new(0) }; 4];
    let [copied, changed_rows, refused, ended] = &counts;
    thread::scope(|scope| {
        let (db, stop, begun, returned) = (&db, &stop, &begun, &returned);
        let counts = &counts;
        let changer = scope.spawn(move || {
            let enough = || counts.iter().all(|c| c.load(Ordering::Relaxed) >= ENOUGH);
            let deadline = Instant::now() + Duration::from_secs(120);
            for i in 1.. {
                if i > CHANGES && (enough() || Instant::now() > deadline) {
                    break;
                }
                let change = match SPACES[i as usize % SPACES.len()] {
                    None => ["t", "v"].map(|name| format!("REVOKE ALL ON {name} FROM app")),
                    Some(space) => grant(space),
                };
                begun.store(i, Ordering::SeqCst);
                db.change_rights(&change.each_ref().map(String::as_str))
                    .unwrap();
                returned.store(i, Ordering::SeqCst);
                let pause = Duration::from_millis([0, 3, 10, 30][i as usize % 4]);
                // On a busy machine, subscriptions need longer to get to the changed rows.
                thread::sleep(pause * if i > CHANGES { 10 } else { 1 });
            }
        });
        scope.spawn(move || {
            let mut host = SqlSession::new(Arc::clone(db));
            let mut id = 100;
            while !stop.load(Ordering::Acquire) {
                id += 1;
                for sql in [
                    format!("INSERT INTO t VALUES ({}, {id})", 1 + id % 2),
                    format!("DELETE FROM t WHERE id = {}", id - 50),
                ] {
                    host.execute(&sql).unwrap();
                }
            }
        });
        for (number, relation) in ["t", "v", "t", "v"].into_iter().enumerate() {
            scope.spawn(move || {
                // `before` is the last change that had returned when the event was asked for.
                let check = |before: u64, seen: &[i64], counter: &AtomicUsize| {
                    let after = begun.load(Ordering::SeqCst);
                    let allowed: Vec<_> = (before..=after)
                        .filter_map(|i| SPACES[i as usize % SPACES.len()])
                        .collect();
                    assert!(
                        seen.iter().all(|space| allowed.contains(space)),
                        "{relation} sent {seen:?} between the changes {before} and {after}"
                    );
                    counter.fetch_add(seen.len(), Ordering::Relaxed);
                };
                // Whether to go on. The only errors are those of losing the right.
                let or_ended = |result: fdb::Result<()>| match result {
                    Ok(()) => true,
                    Err(Error::RightsChanged(_)) => {
                        ended.fetch_add(1, Ordering::Relaxed);
                        false
                    }
                    Err(Error::TableNotFound(_)) => {
                        refused.fetch_add(1, Ordering::Relaxed);
                        thread::sleep(Duration::from_millis(1));
                        false
                    }
                    Err(error) => panic!("{relation}: {error:?}"),
                };
                let name = relation.to_string();
                let replicated = match relation {
                    "t" => ReplicationScope::Tables(vec![(name, None)]),
                    _ => ReplicationScope::View {
                        name,
                        predicate: None,
                        key: Vec::new(),
                    },
                };
                let slot = format!("slot_{number}");
                let follow = |source: &mut DatabaseSource| -> fdb::Result<()> {
                    let mut before = returned.load(Ordering::SeqCst);
                    source.snapshot(&slot, &replicated, &mut |event| {
                        if let SnapshotEvent::Rows { rows, .. } = event {
                            check(before, &spaces(&rows), copied);
                        }
                        before = returned.load(Ordering::SeqCst);
                        Ok(())
                    })?;
                    let generation = source.slot_state(&slot)?.unwrap().generation;
                    source.complete_snapshot(&slot, generation)?;
                    source.resume(&slot, generation)?;
                    while !stop.load(Ordering::Acquire) {
                        let before = returned.load(Ordering::SeqCst);
                        let event = source.next(Duration::from_millis(5))?;
                        let Some(SourceEvent::CommitPart(part)) = event else {
                            continue;
                        };
                        for entry in part.entries {
                            let (FrameEntry::Table { delta, .. } | FrameEntry::View { delta, .. }) =
                                entry
                            else {
                                panic!("{entry:?}")
                            };
                            check(before, &spaces(&delta), changed_rows);
                        }
                    }
                    Ok(())
                };
                while !stop.load(Ordering::Acquire) {
                    let mut source = DatabaseSource::with_user(Arc::clone(db), "app").unwrap();
                    or_ended(follow(&mut source));
                    if let Some(state) = source.slot_state(&slot).unwrap() {
                        source.drop_slot(&slot, state.generation).unwrap();
                    }
                }
            });
        }
        let changed = changer.join();
        stop.store(true, Ordering::Release);
        changed.unwrap();
    });
    let counts = counts.each_ref().map(|c| c.load(Ordering::Relaxed));
    println!("copied, changed, refused, ended: {counts:?}");
    assert!(counts.iter().all(|&count| count > 0), "{counts:?}");
    assert!(db.list_cdc_slots().is_empty());
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The first materialized views of a database share the creation of their directory.
#[test]
fn the_first_views_can_be_created_at_the_same_time() {
    for round in 0..20 {
        let dir = test_dir("first_views");
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        fdb::SqlSession::new(Arc::clone(&db))
            .execute("CREATE TABLE t (a BIGINT)")
            .unwrap();
        let start = std::sync::Barrier::new(4);
        thread::scope(|scope| {
            for i in 0..4 {
                let (db, start) = (&db, &start);
                scope.spawn(move || {
                    let mut session = fdb::SqlSession::new(Arc::clone(db));
                    start.wait();
                    let sql = format!("CREATE MATERIALIZED VIEW m{i} AS SELECT a FROM t");
                    let created = session.execute(&sql);
                    created.unwrap_or_else(|e| panic!("round {round}: {e}"));
                });
            }
        });
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Sessions commit to the same views and are cancelled at random moments, while the database
/// writes checkpoints of those views. A cancelled commit has changed nothing, gives up no view, and
/// leaves no view stopped. `FDB_CANCEL_SEED` selects the seed.
#[test]
fn cancelled_commits_race_others_and_checkpoints() {
    use fdb::{CancelToken, Error, SqlResult, SqlSession};
    use std::time::Duration;
    const WRITERS: i64 = 4;
    const ROUNDS: i64 = 60;
    let seed: u64 = std::env::var("FDB_CANCEL_SEED").map_or(0xF5, |seed| seed.parse().unwrap());
    println!("seed {seed}");
    let dir = test_dir("cancelled_commits");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (id BIGINT PRIMARY KEY, w BIGINT, n BIGINT)")
        .unwrap();
    let joined = "SELECT t.id, x.i FROM t, generate_series(1, t.n) AS x(i)";
    let counted = "SELECT t.w, COUNT(*) AS c FROM t, generate_series(1, t.n) AS x(i) GROUP BY t.w";
    let views = [
        ("durable", "", joined),
        ("durable_counted", "", counted),
        ("memory", "IN MEMORY", joined),
        ("limited", "IN MEMORY (limit_step_ms = 600000)", counted),
    ];
    for (name, storage, query) in views {
        let sql = format!("CREATE MATERIALIZED VIEW {name} {storage} AS {query}");
        session.execute(&sql).unwrap();
    }
    let (cancelled, committed) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let done = AtomicUsize::new(0);
    let kept: Vec<i64> = thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let (db, cancelled, committed, done) = (&db, &cancelled, &committed, &done);
                scope.spawn(move || {
                    let mut random = (seed ^ writer as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
                    let mut session = SqlSession::new(Arc::clone(db));
                    let mut kept = Vec::new();
                    // Settles where about half of the commits are cancelled, however fast they are.
                    let mut longest = 20_000;
                    for round in 0..ROUNDS {
                        random ^= random << 13;
                        random ^= random >> 7;
                        random ^= random << 17;
                        let id = round * WRITERS + writer;
                        let token = CancelToken::new();
                        session.set_cancel_token(Some(token.clone()));
                        let delay = Duration::from_micros(random % longest);
                        let cancel = scope.spawn(move || {
                            thread::sleep(delay);
                            token.cancel();
                        });
                        let sql = format!("INSERT INTO t VALUES ({id}, {writer}, 400)");
                        match session.execute(&sql) {
                            Ok(_) => {
                                committed.fetch_add(1, Ordering::Relaxed);
                                kept.push(id);
                                longest = (longest * 2 / 3).max(100);
                            }
                            Err(Error::Cancelled) => {
                                cancelled.fetch_add(1, Ordering::Relaxed);
                                longest = longest * 3 / 2;
                            }
                            Err(err) => panic!("{err:?}"),
                        }
                        cancel.join().unwrap();
                    }
                    done.fetch_add(1, Ordering::Release);
                    kept
                })
            })
            .collect();
        while done.load(Ordering::Acquire) < WRITERS as usize
            && !writers.iter().any(|w| w.is_finished())
        {
            db.checkpoint().unwrap();
        }
        writers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    });
    println!("{cancelled:?} cancelled, {committed:?} committed");
    assert!(cancelled.into_inner() > 10 && committed.into_inner() > 10);
    assert_eq!(db.stats().in_memory_views.evictions, 0);

    // One more commit to each view.
    session
        .execute("INSERT INTO t VALUES (1000000, 0, 3)")
        .unwrap();
    let rows = |session: &mut SqlSession, sql: &str| match session.execute(sql).unwrap() {
        SqlResult::Query { rows, .. } => {
            let mut rows: Vec<_> = rows.iter().map(|r| format!("{r:?}")).collect();
            rows.sort();
            rows
        }
        other => panic!("{other:?}"),
    };
    let count = |session: &mut SqlSession| rows(session, "SELECT id FROM t").len();
    assert_eq!(count(&mut session), kept.len() + 1);
    for (name, _, query) in views {
        let found = rows(&mut session, &format!("SELECT * FROM {name}"));
        assert!(found == rows(&mut session, query), "{name}");
    }
    drop(session);
    let cfg = db.config().clone();
    drop(Arc::into_inner(db).unwrap());
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut session = SqlSession::new(Arc::clone(&db));
    assert_eq!(count(&mut session), kept.len() + 1);
    for (name, _, query) in &views[..2] {
        let found = rows(&mut session, &format!("SELECT * FROM {name}"));
        assert!(found == rows(&mut session, query), "{name} reopened");
    }
    drop((session, db));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The right of one user changes while it opens and follows the views of another user. It gets no
/// row after a change has returned that hides it, and the other user misses nothing.
#[test]
fn no_view_reader_gets_a_row_after_its_right_was_revoked() {
    use fdb::{Error, SqlSession, ViewReader, ViewRows};
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;
    use std::time::{Duration, Instant};

    /// How often each case has to occur. On a busy machine, this takes more changes.
    const ENOUGH: usize = 30;
    const MIN_CHANGES: u64 = 300;

    /// The IDs of the rows, or `None` if the right was gone.
    fn read(mut rows: ViewRows, sum: &mut BTreeMap<i64, i64>) -> Option<usize> {
        let mut count = 0;
        loop {
            match rows.next_batch() {
                Ok(None) => return Some(count),
                Ok(Some(batch)) => {
                    let mut values = Vec::new();
                    batch.append_rows(&mut values).unwrap();
                    for (i, row) in values.iter().enumerate() {
                        let Value::Int64(id) = row[0] else {
                            panic!("{row:?}")
                        };
                        let weight = batch.weights.as_ref().map_or(1, |w| w.value(i));
                        *sum.entry(id).or_default() += weight;
                    }
                    count += values.len();
                }
                Err(Error::RightsChanged(_)) => return None,
                Err(error) => panic!("{error:?}"),
            }
        }
    }

    let dir = test_dir("reader_race");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT NOT NULL);
         INSERT INTO t VALUES (1, 1), (2, 2);
         CREATE USER app; CREATE USER twin; GRANT CREATE VIEW ON DATABASE TO app;
         GRANT SELECT ON t TO app WHERE space = 1; GRANT SELECT ON t TO twin WHERE space = 1",
    )
    .unwrap();
    let session = |user: &str| {
        let mut session = SqlSession::new(Arc::clone(&db));
        session.set_user(Some(user)).unwrap();
        session
    };
    let views = [
        ("m", ""),
        ("lazy", " REFRESH ASYNC"),
        ("memory", " IN MEMORY"),
    ];
    for (name, mode) in views {
        let sql = format!("CREATE MATERIALIZED VIEW {name}{mode} AS SELECT id FROM t");
        session("app").execute(&sql).unwrap();
    }
    // Changes that have begun and that have returned. The right is there after an even number.
    let (begun, returned) = (AtomicU64::new(0), AtomicU64::new(0));
    let (stop, quiet) = (AtomicBool::new(false), AtomicBool::new(false));
    let counts = [const { AtomicUsize::new(0) }; 5];
    let [snapshots, changes, refused, ended_rows, ended] = &counts;
    let add = |counter: &AtomicUsize| counter.fetch_add(1, Ordering::Relaxed);
    // Whether the right was gone during all of a call that began and ended with these numbers.
    let gone = |before: u64| before == begun.load(Ordering::SeqCst) && before % 2 == 1;
    // Whether it was there.
    let there = |before: u64| before == begun.load(Ordering::SeqCst) && before.is_multiple_of(2);
    let now = || returned.load(Ordering::SeqCst);
    thread::scope(|scope| {
        let (db, begun, returned, stop, session) = (&db, &begun, &returned, &stop, &session);
        let (counts, now, gone, there, add) = (&counts, &now, &gone, &there, &add);
        let quiet = &quiet;
        let changer = scope.spawn(move || {
            let start = Instant::now();
            let mut i = 0;
            let missing = || counts.iter().any(|c| c.load(Ordering::Relaxed) < ENOUGH);
            while i < MIN_CHANGES || missing() {
                assert!(start.elapsed() < Duration::from_secs(120), "{counts:?}");
                i += 1;
                let change = match i % 4 {
                    1 => "REVOKE SELECT ON t FROM twin",
                    3 => "GRANT SELECT ON t TO twin WHERE space = 2",
                    _ => "GRANT SELECT ON t TO twin WHERE space = 1",
                };
                begun.store(i, Ordering::SeqCst);
                db.change_rights(&[change]).unwrap();
                returned.store(i, Ordering::SeqCst);
                thread::sleep(Duration::from_millis([4, 0, 1, 2, 8][i as usize % 5]));
            }
        });
        for (name, _) in views {
            // Two threads, so that a change also meets a reader that another one opens.
            for blocking in [true, false] {
                scope.spawn(move || {
                    let twin = session("twin");
                    let mut opened = 0;
                    while !stop.load(Ordering::Acquire) {
                        let before = now();
                        let (mut reader, rows): (ViewReader, ViewRows) =
                            match twin.open_view_cdc_reader_with_snapshot(name) {
                                Ok(both) => {
                                    assert!(!gone(before), "{name} opened");
                                    both
                                }
                                Err(Error::TableNotFound(_) | Error::RightsChanged(_)) => {
                                    assert!(!there(before), "{name} did not open");
                                    add(refused);
                                    thread::sleep(Duration::from_micros(200));
                                    continue;
                                }
                                Err(error) => panic!("{error:?}"),
                            };
                        if !blocking {
                            // A change of rights takes several milliseconds.
                            opened += 1;
                            thread::sleep(Duration::from_millis(opened % 4 * 5));
                        }
                        let before = now();
                        let read_rows = read(rows, &mut BTreeMap::new());
                        assert!(!gone(before) || read_rows.is_none(), "rows of {name}");
                        add(if read_rows.is_some() {
                            snapshots
                        } else {
                            ended_rows
                        });
                        loop {
                            let before = now();
                            let change = match blocking {
                                true => reader.next_batch_blocking(Some(Duration::from_millis(5))),
                                false => reader.next_batch(),
                            };
                            match change {
                                Ok(None) if stop.load(Ordering::Acquire) => break,
                                Ok(None) => assert!(!gone(before), "{name} goes on"),
                                Ok(Some(change)) => {
                                    assert!(!gone(before), "a change of {name}");
                                    let before = now();
                                    let read_rows = read(change.rows, &mut BTreeMap::new());
                                    assert!(!gone(before) || read_rows.is_none());
                                    add(if read_rows.is_some() {
                                        changes
                                    } else {
                                        ended_rows
                                    });
                                }
                                Err(Error::RightsChanged(_)) => {
                                    add(ended);
                                    break;
                                }
                                Err(error) => panic!("{error:?}"),
                            }
                        }
                    }
                });
            }
            // The creator sees every change.
            scope.spawn(move || {
                let app = session("app");
                let (mut reader, rows) = app.open_view_cdc_reader_with_snapshot(name).unwrap();
                let mut sum = BTreeMap::new();
                read(rows, &mut sum).unwrap();
                loop {
                    let last = quiet.load(Ordering::Acquire);
                    if last {
                        let latest = db.latest_commit_ts();
                        assert!(db.wait_for_view_commit_ts(name, latest, None).unwrap());
                    }
                    let wait = Some(Duration::from_millis(5));
                    while let Some(change) = reader.next_batch_blocking(wait).unwrap() {
                        read(change.rows, &mut sum).unwrap();
                    }
                    if last {
                        break;
                    }
                }
                sum.retain(|_, weight| *weight != 0);
                let mut host = SqlSession::new(Arc::clone(db));
                let rows = query(&mut host, "SELECT id FROM t WHERE space = 1 ORDER BY id");
                let sum: Vec<_> = sum.into_keys().map(|id| vec![Value::Int64(id)]).collect();
                assert_eq!(sum, rows, "{name}");
            });
        }
        let writer = scope.spawn(move || {
            let mut host = SqlSession::new(Arc::clone(db));
            let mut id = 100;
            while !stop.load(Ordering::Acquire) {
                id += 1;
                let sql = format!(
                    "INSERT INTO t VALUES ({id}, {}); DELETE FROM t WHERE id = {}",
                    1 + id % 2,
                    id - 50
                );
                host.execute_batch(&sql).unwrap();
                thread::sleep(Duration::from_millis(1));
            }
        });
        let changed = changer.join();
        stop.store(true, Ordering::Release);
        // The creators compare their rows with the table once there are no more writes.
        let written = writer.join();
        quiet.store(true, Ordering::Release);
        changed.unwrap();
        written.unwrap();
    });
    let counts = counts.each_ref().map(|c| c.load(Ordering::Relaxed));
    println!(
        "snapshots, changes, refused, ended rows, ended: {counts:?}, {} changes",
        now()
    );
    drop(host);
    drop(Arc::into_inner(db).unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

/// Queues that grow at one end and are deleted at the other, so that leaves become empty all the
/// time and their pages move between the tables. Every commit deletes as much as it inserts, so a
/// scan that misses a row, or reads one twice or from another table, finds a wrong sum.
#[test]
fn leaves_are_freed_and_used_again_under_scans_writers_and_checkpoints() {
    use fdb::SqlSession;
    use std::collections::VecDeque;
    use support::Rng;
    const QUEUES: usize = 3;
    const ROWS: i64 = 1500;
    const COMMITS: usize = 250;
    /// Counts a writer as done even if it panics, so that the others end too.
    struct Done<'a>(&'a AtomicUsize);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::AcqRel);
        }
    }

    let dir = test_dir("leaf_reuse");
    let config = || DbConfig {
        page_size: 8192,
        // Less than the tables need, so pages are also evicted and read again.
        buffer_pool_pages: 192,
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config()).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));
    for q in 0..QUEUES {
        sql.execute_batch(&format!(
            "CREATE TABLE q{q} (n BIGINT NOT NULL, owner BIGINT NOT NULL, pad TEXT NOT NULL);
             CREATE INDEX q{q}_n ON q{q} (n)"
        ))
        .unwrap();
    }
    // `TRUNCATE` deletes the rows of a table one by one if a view reads it.
    sql.execute_batch(
        "CREATE TABLE watched (n BIGINT NOT NULL, pad TEXT NOT NULL);
         CREATE MATERIALIZED VIEW watched_sum REFRESH SYNC AS
             SELECT COUNT(*) AS c FROM watched",
    )
    .unwrap();
    let tables: Vec<_> = (0..QUEUES)
        .map(|q| db.table_id(&format!("q{q}")).unwrap())
        .collect();
    let row = |n: i64, owner: usize, rng: &mut Rng| {
        let pad = "x".repeat(20 + rng.below(200));
        vec![
            Value::Int64(n),
            Value::Int64(owner as i64),
            Value::VarChar(pad),
        ]
    };
    let mut rng = Rng(7);
    let queues: Vec<_> = (0..QUEUES)
        .map(|q| {
            let mut txn = db.begin_txn();
            let rows: VecDeque<_> = (0..ROWS)
                .map(|n| (txn.insert(tables[q], row(n, q, &mut rng)).unwrap(), n))
                .collect();
            txn.commit().unwrap();
            rows
        })
        .collect();
    let sum = ROWS * (ROWS - 1) / 2;
    let check = move |sql: &mut SqlSession, q: usize| {
        let found = query(
            sql,
            &format!("SELECT COUNT(*), SUM(n), MIN(owner), MAX(owner) FROM q{q}"),
        );
        let owner = Value::Int64(q as i64);
        let [count, total, min, max] = &found[0][..] else {
            panic!("{found:?}")
        };
        assert_eq!(count, &Value::Int64(ROWS), "q{q}");
        assert_eq!(total, &Value::Int64(sum), "q{q}");
        assert_eq!((min, max), (&owner, &owner));
    };

    let writing = AtomicUsize::new(QUEUES + 1);
    let freed = AtomicUsize::new(0);
    let scans = AtomicUsize::new(0);
    thread::scope(|scope| {
        let (db, tables, writing, freed, scans) = (&db, &tables, &writing, &freed, &scans);
        for (q, mut rows) in queues.into_iter().enumerate() {
            scope.spawn(move || {
                let _done = Done(writing);
                let mut rng = Rng(100 + q as u64);
                for commit in 0..COMMITS {
                    let mut txn = db.begin_txn();
                    // Mostly from the front, and sometimes from the middle.
                    let from = match commit % 5 {
                        0 => rng.below(rows.len() / 2),
                        _ => 0,
                    };
                    let count = 1 + rng.below(120);
                    let old: Vec<_> = rows.drain(from..from + count).collect();
                    for &(id, n) in &old {
                        assert!(txn.delete(tables[q], id).unwrap());
                        rows.push_back((txn.insert(tables[q], row(n, q, &mut rng)).unwrap(), n));
                    }
                    if commit % 17 == 0 {
                        txn.abort().unwrap();
                        rows.truncate(rows.len() - count);
                        for (i, row) in old.into_iter().enumerate() {
                            rows.insert(from + i, row);
                        }
                    } else {
                        txn.commit().unwrap();
                    }
                }
            });
        }
        scope.spawn(move || {
            let _done = Done(writing);
            let mut sql = SqlSession::new(Arc::clone(db));
            for round in 0..40 {
                sql.execute(&format!(
                    "INSERT INTO watched SELECT n, '{}' FROM generate_series(1, 400) AS g(n)",
                    "y".repeat(900)
                ))
                .unwrap();
                sql.execute("TRUNCATE TABLE watched").unwrap();
                let left = query(
                    &mut sql,
                    "SELECT c, (SELECT COUNT(*) FROM watched) FROM watched_sum",
                );
                assert_eq!(left, [[Value::Int64(0), Value::Int64(0)]], "round {round}");
            }
        });
        for scanner in 0..2 {
            scope.spawn(move || {
                let mut sql = SqlSession::new(Arc::clone(db));
                while writing.load(Ordering::Acquire) > 0 {
                    for q in 0..QUEUES {
                        check(&mut sql, (q + scanner) % QUEUES);
                        scans.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
        // Reads a snapshot slowly.
        scope.spawn(move || {
            while writing.load(Ordering::Acquire) > 0 {
                for &table in tables {
                    let txn = db.begin_txn();
                    let mut count = 0;
                    for batch in txn.scan_all_arrow(table, None).unwrap() {
                        count += batch.batch().num_rows() as i64;
                        thread::yield_now();
                    }
                    assert_eq!(count, ROWS);
                }
            }
        });
        for vacuum in 0..2 {
            scope.spawn(move || {
                let mut rng = Rng(200 + vacuum);
                let watched = db.table_id("watched").unwrap();
                while writing.load(Ordering::Acquire) > 0 {
                    let q = rng.below(QUEUES + 1);
                    let table = *tables.get(q).unwrap_or(&watched);
                    let stats = match rng.below(6) {
                        0 => db.vacuum(table).unwrap(),
                        _ => {
                            let pages = 1 + rng.below(60);
                            db.vacuum_step(table, pages).unwrap().stats
                        }
                    };
                    freed.fetch_add(stats.pages_freed, Ordering::Relaxed);
                }
            });
        }
        scope.spawn(move || {
            while writing.load(Ordering::Acquire) > 0 {
                db.checkpoint().unwrap();
                thread::sleep(std::time::Duration::from_millis(3));
            }
        });
    });
    let (freed, scans) = (freed.into_inner(), scans.into_inner());
    println!("{freed} pages freed, {scans} scans");
    assert!(freed > 200 && scans > 20);

    let verify = |when: &str| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
            .args([dir.as_os_str(), "verify".as_ref()])
            .output()
            .unwrap();
        assert!(output.status.success(), "{when}: {output:?}");
    };
    // Without a checkpoint, so that the log is replayed.
    drop(sql);
    drop(db);
    let db = Arc::new(Database::open(&dir, config()).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));
    for (q, &table) in tables.iter().enumerate() {
        check(&mut sql, q);
        db.vacuum(table).unwrap();
        check(&mut sql, q);
        // By the index.
        for n in (0..ROWS).step_by(97) {
            let found = query(&mut sql, &format!("SELECT owner FROM q{q} WHERE n = {n}"));
            assert_eq!(found, [[Value::Int64(q as i64)]], "q{q}, {n}");
        }
    }
    drop(sql);
    drop(db);
    let db = Database::open(&dir, config()).unwrap();
    verify("after recovery");
    db.checkpoint().unwrap();
    drop(db);
    verify("after a checkpoint");
    std::fs::remove_dir_all(dir).unwrap();
}

/// Indexes are built and dropped all the time while others write, vacuum, make checkpoints and read.
/// Now and then two rows get the same key, which a unique index must not survive.
#[test]
fn indexes_are_built_under_writers_vacuum_and_checkpoints() {
    use support::Rng;
    const WRITERS: usize = 3;
    const BUILDS: usize = 60;
    let dir = test_dir("index_builds");
    let config = || DbConfig {
        page_size: 8192,
        // Less than the table and the indexes need.
        buffer_pool_pages: 192,
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config()).unwrap());
    let column = |name: &str, data_type| ColumnDef::new(name, data_type, false);
    let table = db
        .create_table(
            "t",
            vec![
                column("k", DataType::Int64),
                column("g", DataType::Int64),
                column("pad", DataType::VarChar),
            ],
        )
        .unwrap();
    let row = |rng: &mut Rng| {
        vec![
            Value::Int64(rng.below(8_000_000) as i64),
            Value::Int64(rng.below(20) as i64),
            Value::VarChar("x".repeat(rng.below(150))),
        ]
    };
    let scan = |txn: &fdb::Transaction<'_>| -> Vec<(i64, i64)> {
        let mut rows = Vec::new();
        for batch in txn.scan_all_arrow(table, None).unwrap() {
            let batch = batch.batch();
            let column = |name: &str| {
                let column = batch.column_by_name(name).unwrap();
                column
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap()
            };
            let (k, g) = (column("k"), column("g"));
            rows.extend((0..batch.num_rows()).map(|i| (k.value(i), g.value(i))));
        }
        rows
    };
    // What a snapshot sees through an index is what it sees in the table.
    let check = |txn: &fdb::Transaction<'_>, k: fdb::IndexId, g: fdb::IndexId, unique: bool| {
        let rows = scan(txn);
        let get = |index, key: i64, column: usize| {
            let ids = txn.index_get(index, &[Value::Int64(key)]).unwrap();
            let rows = ids.iter().filter_map(|&id| txn.get(table, id).unwrap());
            rows.filter(|row| row.values[column] == Value::Int64(key))
                .count()
        };
        for group in 0..20 {
            let expected = rows.iter().filter(|row| row.1 == group).count();
            assert_eq!(get(g, group, 1), expected, "g = {group}");
        }
        for &(key, _) in rows.iter().step_by(37) {
            let expected = rows.iter().filter(|row| row.0 == key).count();
            assert_eq!(get(k, key, 0), expected, "k = {key}");
        }
        let different: std::collections::HashSet<_> = rows.iter().map(|row| row.0).collect();
        assert!(!unique || different.len() == rows.len());
    };

    let done = std::sync::atomic::AtomicBool::new(false);
    /// Also if the thread with the builds panics, so that the others end.
    struct Done<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let counts: [AtomicUsize; 4] = Default::default();
    let count = |i: usize| counts[i].fetch_add(1, Ordering::Relaxed);
    let writing = std::sync::RwLock::new(());
    let last = thread::scope(|scope| {
        let (db, done, count, row, check) = (&db, &done, &count, &row, &check);
        let writing = &writing;
        for writer in 0..WRITERS {
            scope.spawn(move || {
                let mut rng = Rng(300 + writer as u64);
                let mut ids: Vec<fdb::RowId> = Vec::new();
                while !done.load(Ordering::Acquire) {
                    let _writing = writing.read().unwrap();
                    let mut txn = db.begin_txn();
                    let mut new = ids.clone();
                    let mut write = || -> fdb::Result<()> {
                        for _ in 0..1 + rng.below(8) {
                            let at = rng.below(new.len().max(1));
                            match rng.below(5) {
                                0 | 1 if new.len() < 700 => {
                                    new.push(txn.insert(table, row(&mut rng))?);
                                }
                                2 if !new.is_empty() => {
                                    let key = row(&mut rng).swap_remove(0);
                                    txn.update(table, new[at], &[(0, key)])?;
                                }
                                3 if !new.is_empty() => {
                                    let group = row(&mut rng).swap_remove(1);
                                    txn.update(table, new[at], &[(1, group)])?;
                                }
                                4 if new.len() > 300 => {
                                    assert!(txn.delete(table, new.swap_remove(at))?);
                                }
                                _ => {}
                            }
                        }
                        Ok(())
                    };
                    match write() {
                        Ok(()) if rng.below(9) == 0 => txn.abort().unwrap(),
                        Ok(()) => {
                            txn.commit().unwrap();
                            ids = new;
                            count(0);
                        }
                        Err(
                            fdb::Error::UniqueViolation { .. } | fdb::Error::WriteConflict { .. },
                        ) => {
                            txn.abort().unwrap();
                            count(1);
                        }
                        Err(e) => panic!("{e}"),
                    }
                }
            });
        }
        scope.spawn(move || {
            let mut rng = Rng(400);
            while !done.load(Ordering::Acquire) {
                db.vacuum_step(table, 1 + rng.below(40)).unwrap();
                thread::yield_now();
            }
        });
        scope.spawn(move || {
            while !done.load(Ordering::Acquire) {
                db.checkpoint().unwrap();
                thread::sleep(std::time::Duration::from_millis(3));
            }
        });
        scope
            .spawn(move || {
                let _done = Done(done);
                while db.latest_commit_ts() < 500 {
                    thread::yield_now();
                }
                let g = db.create_index("g", table, vec![1], false).unwrap();
                let mut last = None;
                for build in 0..BUILDS {
                    let unique = build % 4 != 0;
                    match db.create_index("k", table, vec![0], unique) {
                        Ok(k) => {
                            count(2);
                            for _ in 0..3 {
                                check(&db.begin_txn(), k, g, unique);
                            }
                            last = Some((k, g, unique));
                        }
                        Err(fdb::Error::UniqueViolation { .. }) if unique => {
                            count(3);
                        }
                        Err(e) => panic!("{e}"),
                    }
                    if last.is_some() && build + 1 < BUILDS {
                        // `DROP INDEX` fails as long as any transaction is active.
                        let _no_writes = writing.write().unwrap();
                        db.drop_index("k").unwrap();
                        last = None;
                    }
                }
                last
            })
            .join()
            .unwrap()
    });
    println!(
        "commits, refused writes, builds, refused builds: {:?}",
        counts.each_ref().map(|n| n.load(Ordering::Relaxed))
    );
    assert!(counts[2].load(Ordering::Relaxed) > 20);

    // Without a checkpoint, so that the log is replayed.
    drop(db);
    let db = Database::open(&dir, config()).unwrap();
    if let Some((k, g, unique)) = last {
        check(&db.begin_txn(), k, g, unique);
        db.vacuum(table).unwrap();
        check(&db.begin_txn(), k, g, unique);
    }
    // `pax-inspect` does not replay the log, and the vacuum may have left a page on disk without
    // its parent.
    db.checkpoint().unwrap();
    drop(db);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .args([dir.as_os_str(), "verify".as_ref()])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    std::fs::remove_dir_all(dir).unwrap();
}

/// Writers, readers, `VACUUM`, `CHECKPOINT` and DDL in a database that is full most of the time. Only
/// statements that need room are refused, the files never exceed the limit, and in the end there is
/// room again.
#[test]
fn a_full_database_stays_within_its_limit_under_concurrent_work() {
    use fdb::{Error, SqlResult, SqlSession};
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;
    use support::Rng;
    const LIMIT: u64 = 8 << 20;
    const WRITERS: u64 = 4;
    const STEPS: usize = 250;

    /// Also counts a writer that panics.
    struct Done<'a>(&'a AtomicUsize);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Release);
        }
    }

    fn bytes_below(dir: &std::path::Path) -> u64 {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return 0;
        };
        // A file may be gone by now.
        (entries.filter_map(|e| Some((e.as_ref().ok()?.path(), e.as_ref().ok()?.metadata().ok()?))))
            .map(|(path, meta)| {
                if meta.is_dir() {
                    bytes_below(&path)
                } else {
                    meta.len()
                }
            })
            .sum()
    }

    let dir = test_dir("size_limit");
    let config = || DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        max_database_bytes: Some(LIMIT),
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config()).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));
    for w in 0..WRITERS {
        sql.execute(&format!("CREATE TABLE t{w} (k BIGINT NOT NULL, v VARCHAR)"))
            .unwrap();
        sql.execute(&format!("CREATE INDEX t{w}_v ON t{w} (v)"))
            .unwrap();
    }
    let watched = [db.table_id("t0").unwrap()];
    db.create_cdc_slot(
        "s",
        db.latest_commit_ts(),
        fdb::CdcSubscription::tables(watched),
    )
    .unwrap();
    // Its index comes and goes. A plan of the writers must not depend on that.
    sql.execute("CREATE TABLE x (k BIGINT NOT NULL, v VARCHAR)")
        .unwrap();
    let rows: Vec<_> = (0..1000).map(|k| format!("({k}, 'some text')")).collect();
    sql.execute(&format!("INSERT INTO x VALUES {}", rows.join(", ")))
        .unwrap();
    let writing = AtomicUsize::new(WRITERS as usize);
    let (refused, done) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let most = AtomicU64::new(0);
    let full = |result: fdb::Result<SqlResult>, sql: &str| match result {
        Ok(_) => false,
        Err(Error::DatabaseFull { .. }) => true,
        Err(err) => panic!("{sql}: {err}"),
    };
    let expected: Vec<i64> = thread::scope(|scope| {
        let (db, writing, dir, most) = (&db, &writing, &dir, &most);
        let (refused, done, full) = (&refused, &done, &full);
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                scope.spawn(move || {
                    let _done = Done(writing);
                    let mut rng = Rng(w + 1);
                    let mut sql = SqlSession::new(Arc::clone(db));
                    let (mut next, mut first) = (0, 0);
                    for step in 0..STEPS {
                        let v = format!("{:0200}", rng.below(1_000_000));
                        let rows = 1 + rng.below(100) as i64;
                        let (statement, deletes) = if rng.below(5) == 0 {
                            let to = first + (next - first) / 2;
                            (format!("DELETE FROM t{w} WHERE k < {to}"), Some(to))
                        } else {
                            let rows: Vec<_> = (next..next + rows)
                                .map(|k| format!("({k}, '{v}')"))
                                .collect();
                            (format!("INSERT INTO t{w} VALUES {}", rows.join(", ")), None)
                        };
                        if full(sql.execute(&statement), &statement) {
                            refused.fetch_add(1, Ordering::Relaxed);
                            thread::sleep(Duration::from_millis(5));
                        } else {
                            done.fetch_add(1, Ordering::Relaxed);
                            match deletes {
                                Some(to) => first = to,
                                None => next += rows,
                            }
                        }
                        if step % 25 == 0 {
                            let found = query(&mut sql, &format!("SELECT COUNT(*) FROM t{w}"));
                            assert_eq!(found, [[Value::Int64(next - first)]]);
                        }
                    }
                    next - first
                })
            })
            .collect();
        scope.spawn(move || {
            let mut sql = SqlSession::new(Arc::clone(db));
            while writing.load(Ordering::Acquire) > 0 {
                for statement in ["VACUUM", "CHECKPOINT"] {
                    // Others take the room that it needs for the log.
                    full(sql.execute(statement), statement);
                    thread::sleep(Duration::from_millis(10));
                }
            }
        });
        scope.spawn(move || {
            while writing.load(Ordering::Acquire) > 0 {
                let mut reader = db.open_cdc_slot("s").unwrap();
                while reader.next_event().unwrap().is_some() {}
                reader.ack(reader.position()).unwrap();
                thread::sleep(Duration::from_millis(20));
            }
        });
        scope.spawn(move || {
            let mut sql = SqlSession::new(Arc::clone(db));
            while writing.load(Ordering::Acquire) > 0 {
                let create = "CREATE INDEX extra ON x (k, v)";
                if !full(sql.execute(create), create) {
                    // It waits for no transaction, and others may have used up the log's room.
                    while let Err(err) = sql.execute("DROP INDEX extra") {
                        let later = matches!(
                            err,
                            Error::TransactionsActive(_) | Error::DatabaseFull { .. }
                        );
                        assert!(later, "{err}");
                        thread::yield_now();
                    }
                }
            }
        });
        scope.spawn(move || {
            while writing.load(Ordering::Acquire) > 0 {
                // Something may shrink and something else grow while this looks at one file after
                // the other. It cannot happen every time.
                let seen = (0..5).map(|_| bytes_below(dir)).min().unwrap();
                most.fetch_max(seen, Ordering::Relaxed);
                assert!(db.stats().size.total_bytes() <= LIMIT);
                thread::sleep(Duration::from_millis(1));
            }
        });
        writers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let (refused, done, most) = (refused.into_inner(), done.into_inner(), most.into_inner());
    println!("{done} statements done, {refused} refused, at most {most} bytes");
    assert!(refused > 20 && done > 200);
    assert!(most > LIMIT / 2 && most <= LIMIT, "{most}");

    drop(sql);
    drop(db);
    let db = Arc::new(Database::open(&dir, config()).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));
    for (w, rows) in expected.into_iter().enumerate() {
        let found = query(&mut sql, &format!("SELECT COUNT(*) FROM t{w}"));
        assert_eq!(found, [[Value::Int64(rows)]]);
    }
    db.drop_cdc_slot("s", db.list_cdc_slots()[0].generation)
        .unwrap();
    for w in 0..WRITERS {
        for statement in [&format!("DELETE FROM t{w}"), "VACUUM", "CHECKPOINT"] {
            sql.execute(statement).unwrap();
        }
    }
    let size = db.stats().size;
    assert!(
        size.data_bytes - size.free_data_bytes < 50 * 8192,
        "{size:?}"
    );
    drop(sql);
    drop(db);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .args([dir.as_os_str(), "verify".as_ref()])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    std::fs::remove_dir_all(dir).unwrap();
}

/// Threads with sessions of their own share statements whose plans depend on indexes, while another
/// one creates and drops these. Every result has to be right, and nobody may get an error.
#[test]
fn threads_share_a_statement_while_indexes_change() {
    use fdb::{SqlResult, SqlSession};

    let dir = test_dir("shared_statement");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE t (id BIGINT, k BIGINT NOT NULL, v BIGINT);
         CREATE TABLE d (k BIGINT);
         INSERT INTO t SELECT g, g, g % 100 FROM generate_series(1, 2000) AS g;
         INSERT INTO d SELECT g FROM generate_series(1, 20) AS g;
         CREATE UNIQUE INDEX t_k ON t (k);
         CREATE INDEX t_v ON t (v);",
    )
    .unwrap();
    // Each finds the 20 rows with `v = $1`, also while a `k` is there twice.
    let statements = [
        "SELECT DISTINCT k FROM t WHERE v = $1",
        "SELECT id FROM t WHERE v = $1 AND id <= 2000",
        "SELECT DISTINCT t.k FROM t JOIN t AS other ON other.k = t.k WHERE t.v = $1",
        "UPDATE t SET v = v WHERE v = $1 AND id <= 2000",
    ]
    .map(|sql| host.prepare(sql).unwrap());
    let stop = AtomicBool::new(false);
    let executed = AtomicUsize::new(0);
    let mut rounds = 0;
    thread::scope(|scope| {
        for n in 0..8 {
            let (db, stop, executed, statements) = (&db, &stop, &executed, &statements);
            scope.spawn(move || {
                let mut s = SqlSession::new(Arc::clone(db));
                let mut round = n;
                while !stop.load(Ordering::Relaxed) {
                    round += 1;
                    // Two threads write, to rows of their own.
                    let kind = if n < 2 { 3 } else { round % 3 };
                    let v = if n < 2 { n } else { 2 + round % 98 };
                    let params = [Value::Int64(v as i64)];
                    let explicit = n >= 2 && round % 5 == 0;
                    if explicit {
                        s.execute("BEGIN").unwrap();
                    }
                    let rows = if n >= 2 && round % 2 == 0 {
                        let stream = s.execute_prepared_stream(&statements[kind], &params);
                        // A drop ends an open stream that reads the index.
                        let batches: fdb::Result<Vec<_>> = stream.unwrap().collect();
                        match batches {
                            Ok(batches) => batches.iter().map(|b| b.num_rows()).sum(),
                            Err(fdb::Error::StatementInvalidated(_)) => 20,
                            Err(error) => panic!("{error:?}"),
                        }
                    } else {
                        match s.execute_prepared(&statements[kind], &params).unwrap() {
                            SqlResult::Query { rows, .. } => rows.len(),
                            SqlResult::Mutation { rows_affected } => rows_affected as usize,
                            other => panic!("{other:?}"),
                        }
                    };
                    assert_eq!(rows, 20, "statement {kind}, thread {n}, round {round}");
                    if explicit {
                        s.execute("COMMIT").unwrap();
                    }
                    executed.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        let _stop = StopOnDrop(&stop);
        let mut retry = |sql: &str| {
            loop {
                match host.execute(sql) {
                    Ok(_) => return,
                    // A writer is active.
                    Err(fdb::Error::TransactionsActive(_)) => thread::yield_now(),
                    Err(error) => panic!("{sql}: {error:?}"),
                }
            }
        };
        let end = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < end {
            retry("DROP INDEX t_k");
            // Twice the same `k`, until the index is created again.
            retry("INSERT INTO t SELECT 3000 + k, k, k % 100 FROM d");
            retry("DROP INDEX t_v");
            retry("DELETE FROM t WHERE id > 3000");
            retry("CREATE UNIQUE INDEX t_k ON t (k)");
            retry("CREATE INDEX t_v ON t (v)");
            rounds += 1;
        }
    });
    assert!(rounds > 3, "{rounds} rounds");
    assert!(executed.load(Ordering::Relaxed) > 100);
    drop((host, statements));
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PL-6: the first rows are read through an index, forwards, backwards and from several ranges, while
/// others insert, move and delete rows at its ends. Each transaction has to find the rows of its
/// snapshot, as a plan without the index finds them.
#[test]
fn threads_read_an_index_in_order_while_others_change_it() {
    use fdb::{SqlResult, SqlSession};

    let dir = test_dir("index_order_threads");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, at BIGINT NOT NULL);
         INSERT INTO t SELECT g, g % 5, g * 7919 % 10007 FROM generate_series(1, 10000) AS g;
         CREATE INDEX t_at ON t (at);
         CREATE INDEX t_space ON t (space, at);",
    )
    .unwrap();
    let queries = [
        "SELECT id, at FROM t ORDER BY at DESC, id LIMIT 20",
        "SELECT id, at FROM t ORDER BY at, id DESC LIMIT 20",
        "SELECT id, at FROM t WHERE space IN (1, 3) ORDER BY at DESC, id LIMIT 20",
        "SELECT id, at FROM t WHERE space = 2 ORDER BY at, id LIMIT 20 OFFSET 5",
        "SELECT MIN(at), MAX(at) FROM t",
        "SELECT DISTINCT space FROM t ORDER BY space",
    ]
    .map(|sql| {
        let query = host.prepare(sql).unwrap();
        let plan = query.plan().explain();
        assert!(
            plan.contains("sorted_keys=1") || plan.contains("first of each"),
            "{plan}"
        );
        (query, host.prepare_unoptimized(sql).unwrap())
    });
    let stop = AtomicBool::new(false);
    let (read, written) = (AtomicUsize::new(0), AtomicUsize::new(0));
    thread::scope(|scope| {
        for n in 0..3_i64 {
            let (db, stop, written) = (&db, &stop, &written);
            scope.spawn(move || {
                let mut s = SqlSession::new(Arc::clone(db));
                let mut round = 0;
                while !stop.load(Ordering::Relaxed) {
                    round += 1;
                    // Rows of its own: one of three ids. Half of them go to one end of the index.
                    let first = 100_000 * (n + 1) + round % 20 * 100;
                    let at = if round % 2 == 0 { 20_000 + round } else { -round };
                    for sql in [
                        format!("DELETE FROM t WHERE id >= {first} AND id < {first} + 100"),
                        format!(
                            "INSERT INTO t SELECT {first} + g, g % 5, {at} + g % 9 FROM generate_series(0, 99) AS g"
                        ),
                        format!(
                            "UPDATE t SET at = at + 1 - {} WHERE id <= 10000 AND id % 3 = {n} AND id % 101 = {}",
                            round % 3,
                            round % 101
                        ),
                    ] {
                        s.execute(&sql).unwrap();
                        written.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
        let readers: Vec<_> = (0..5)
            .map(|n| {
                let (db, stop, read, queries) = (&db, &stop, &read, &queries);
                scope.spawn(move || {
                    let _stop = StopOnDrop(stop);
                    let mut s = SqlSession::new(Arc::clone(db));
                    let end = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    let mut round = n;
                    while std::time::Instant::now() < end {
                        round += 1;
                        let (query, plain) = &queries[round % queries.len()];
                        s.execute("BEGIN").unwrap();
                        let [found, expected] = [query, plain].map(|query| {
                            match s.execute_prepared(query, &[]).unwrap() {
                                SqlResult::Query { rows, .. } => rows,
                                other => panic!("{other:?}"),
                            }
                        });
                        s.execute("COMMIT").unwrap();
                        assert_eq!(found, expected, "query {}", round % queries.len());
                        assert!(!found.is_empty());
                        read.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        for reader in readers {
            reader.join().unwrap();
        }
    });
    let (read, written) = (read.into_inner(), written.into_inner());
    println!("{read} reads, {written} writes");
    assert!(read > 50 && written > 50, "{read} reads, {written} writes");
    drop((host, queries));
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn lookup_joins_see_one_state_while_others_move_the_rows() {
    use fdb::sql::opt::stats::ForcedJoin;
    use fdb::{SqlResult, SqlSession};

    let dir = test_dir("lookup_join_threads");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, amount BIGINT NOT NULL, pad VARCHAR);
         CREATE TABLE wanted (n BIGINT PRIMARY KEY, near BIGINT NOT NULL, far BIGINT NOT NULL);
         INSERT INTO accounts SELECT g, 100, 'x' FROM generate_series(1, 5000) AS g;
         INSERT INTO wanted SELECT g, g, 1 + g * 997 % 5000 FROM generate_series(1, 5000) AS g;",
    )
    .unwrap();
    db.set_join_method_for_tests(ForcedJoin::LookUpRight);
    let queries = ["near", "far"].map(|column| {
        let query = host
            .prepare(&format!(
                "SELECT COUNT(*), SUM(a.amount), COUNT(DISTINCT a.id)
                 FROM wanted w JOIN accounts a ON a.id = w.{column}"
            ))
            .unwrap();
        let plan = query.plan().explain();
        assert!(plan.contains("IndexNestedLoopJoin"), "{plan}");
        query
    });
    let stop = AtomicBool::new(false);
    let (read, written) = (AtomicUsize::new(0), AtomicUsize::new(0));
    thread::scope(|scope| {
        for n in 0..3_i64 {
            let (db, stop, written) = (&db, &stop, &written);
            scope.spawn(move || {
                let mut s = SqlSession::new(Arc::clone(db));
                let mut round = 0;
                while !stop.load(Ordering::Relaxed) {
                    round += 1;
                    // Accounts of its own, one of three ids. Each round leaves the same sum.
                    let first = 3 * (round * 17 % 1600) + n + 1;
                    let (second, other) = (first + 3, 1_000_000 * (n + 1) + round * 50);
                    let changes = [
                        format!("UPDATE accounts SET amount = amount - {round} WHERE id = {first}"),
                        format!("UPDATE accounts SET amount = amount + {round} WHERE id = {second}"),
                        // The same id, but in the last leaf of the table from now on.
                        format!("DELETE FROM accounts WHERE id = {}", first + 6),
                        format!("INSERT INTO accounts VALUES ({}, 100, 'moved')", first + 6),
                        format!(
                            "INSERT INTO accounts SELECT {other} + g, 7, 'y' FROM generate_series(1, 50) AS g"
                        ),
                    ];
                    s.execute("BEGIN").unwrap();
                    // So that the sum stays the same, the moved account needs its old amount.
                    let amount = format!("SELECT amount FROM accounts WHERE id = {}", first + 6);
                    let SqlResult::Query { rows, .. } = s.execute(&amount).unwrap() else {
                        panic!("no rows");
                    };
                    let Value::Int64(amount) = rows[0][0] else {
                        panic!("{rows:?}");
                    };
                    for sql in changes {
                        let sql = sql.replace(", 100, 'moved'", &format!(", {amount}, 'moved'"));
                        s.execute(&sql).unwrap();
                    }
                    let end = if round % 5 == 0 { "ROLLBACK" } else { "COMMIT" };
                    s.execute(end).unwrap();
                    written.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        scope.spawn(|| {
            let mut s = SqlSession::new(Arc::clone(&db));
            while !stop.load(Ordering::Relaxed) {
                s.execute("VACUUM accounts").unwrap();
                db.checkpoint().unwrap();
                thread::sleep(std::time::Duration::from_millis(20));
            }
        });
        let readers: Vec<_> = (0..4)
            .map(|n| {
                let (db, stop, read, queries) = (&db, &stop, &read, &queries);
                scope.spawn(move || {
                    let _stop = StopOnDrop(stop);
                    let mut s = SqlSession::new(Arc::clone(db));
                    let end = std::time::Instant::now() + std::time::Duration::from_secs(4);
                    let mut round = n;
                    while std::time::Instant::now() < end {
                        round += 1;
                        let query = &queries[round % queries.len()];
                        let SqlResult::Query { rows, .. } = s.execute_prepared(query, &[]).unwrap()
                        else {
                            panic!("no rows");
                        };
                        let expected = [5_000, 500_000, 5_000].map(Value::Int64);
                        assert_eq!(rows, [expected.to_vec()], "query {}", round % 2);
                        read.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        for reader in readers {
            reader.join().unwrap();
        }
    });
    let (read, written) = (read.into_inner(), written.into_inner());
    println!("{read} reads, {written} writes");
    assert!(read > 20 && written > 20, "{read} reads, {written} writes");
    drop((host, queries));
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// ST-14: the statistics thread checks and samples tables next to writers, readers, and statements
/// that replace, change and drop tables. A deadlock would make this test hang.
#[test]
fn eight_threads_write_read_and_change_tables() {
    use fdb::{Error, SqlSession};

    let dir = test_dir("statistics_thread");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE a (id BIGINT PRIMARY KEY, n BIGINT);
         CREATE TABLE b (id BIGINT PRIMARY KEY, n BIGINT);
         CREATE INDEX a_n ON a (n);
         INSERT INTO b SELECT g, g % 50 FROM generate_series(1, 500) AS g",
    )
    .unwrap();
    let stop = AtomicBool::new(false);
    const CHANGES: [&str; 6] = [
        "TRUNCATE a",
        "CREATE TABLE c AS SELECT id, n FROM b",
        "VACUUM a",
        "SELECT COUNT(*) FROM c JOIN b ON b.n = c.n",
        "DROP TABLE c",
        "VACUUM b",
    ];
    // Writes, queries, and then one for each of the others.
    let done: [AtomicUsize; 8] = Default::default();
    // `TRUNCATE` does not wait for writers, and would never find a moment without one.
    let is_truncating = AtomicBool::new(false);
    thread::scope(|scope| {
        for n in 0..8usize {
            let (db, stop, done) = (&db, &stop, &done);
            let is_truncating = &is_truncating;
            scope.spawn(move || {
                let _stop = StopOnDrop(stop);
                let mut s = SqlSession::new(Arc::clone(db));
                let mut round = 0;
                while !stop.load(Ordering::Relaxed) {
                    if n < 7 && is_truncating.load(Ordering::Relaxed) {
                        thread::sleep(std::time::Duration::from_millis(1));
                        continue;
                    }
                    round += 1;
                    if n == 7 {
                        is_truncating.store(round % 6 == 0, Ordering::Relaxed);
                    }
                    let from = n * 10_000_000 + round * 100;
                    let (kind, sql) = match n {
                        0..3 => (
                            0,
                            format!(
                                "INSERT INTO a SELECT g, g % 50 FROM generate_series({from}, {}) AS g",
                                from + 99
                            ),
                        ),
                        3 => (0, format!("UPDATE b SET n = {} WHERE id % 7 = {}", round % 50, round % 7)),
                        4..7 => (
                            1,
                            format!("SELECT COUNT(*) FROM a JOIN b ON a.n = b.n WHERE b.id = {}", round % 500),
                        ),
                        _ => (2 + round % 6, CHANGES[round % 6].to_string()),
                    };
                    match s.execute(&sql) {
                        Ok(_) => _ = done[kind].fetch_add(1, Ordering::Relaxed),
                        Err(Error::TransactionsActive(_)) if sql == CHANGES[0] => round -= 1,
                        // Two writers can meet.
                        Err(
                            Error::TransactionsActive(_)
                            | Error::WriteConflict { .. }
                            | Error::StatementInvalidated(_),
                        ) => {}
                        // The statement that creates or drops the table was the one that failed.
                        Err(Error::TableAlreadyExists(_) | Error::TableNotFound(_))
                            if n == 7 && sql.contains(" c") => {}
                        Err(error) => panic!("{sql}: {error:?}"),
                    }
                }
            });
        }
        let _stop = StopOnDrop(&stop);
        for _ in 0..20 {
            thread::sleep(std::time::Duration::from_millis(250));
            db.checkpoint().unwrap();
        }
    });
    let stats = db.stats().statistics;
    assert!(
        done.iter().all(|done| done.load(Ordering::Relaxed) > 5),
        "{done:?}"
    );
    assert!(stats.checks > 5 && stats.editions > 0, "{stats:?}");
    assert_eq!((stats.failures, stats.last_error), (0, None));
    drop((host, db));
    let _ = std::fs::remove_dir_all(&dir);
}

struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}
