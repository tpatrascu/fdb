//! Multi-threaded HTAP stress test:
//! 4 OLTP writer threads (inserts, updates, deletes, splits) +
//! 2 wait-free Arrow OLAP scanner threads +
//! 1 maintenance thread (periodic vacuum & checkpoint) +
//! live DBSP Group-By Materialized View equivalence check at the end!

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use fdb::{
    AggSpec, AggValue, ColumnDef, DataType, Database, DbConfig, RowId, RowTuple, Value,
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
        .register_group_by_view(
            "bucket_totals",
            tid,
            None,
            vec![0],
            vec![AggSpec::Count, AggSpec::SumI64 { col: 1 }],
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
                let rid = txn
                    .insert(
                        tid,
                        vec![
                            Value::Int32((i % 8) as i32),
                            Value::Int64(10 + (w as i64) + i),
                            Value::VarChar(format!("worker-{w}-order-payload-{i:04}")),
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
                let batches = txn.scan_all_arrow(tid, Some(&[0, 1])).unwrap();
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
    let ts = db.latest_commit_ts();
    for batch in db.snapshot_zset(tid, ts, None, false).unwrap() {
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
    let expected_aggs: BTreeMap<RowTuple, Vec<AggValue>> = expected
        .into_iter()
        .filter(|(_, (cnt, _))| *cnt > 0)
        .map(|(k, (cnt, sum))| (k, vec![AggValue::Count(cnt), AggValue::SumI64(sum)]))
        .collect();

    assert_eq!(
        view.snapshot(),
        expected_aggs,
        "DBSP live view diverged from exact snapshot recomputation under concurrency!"
    );

    // Reopen database after checkpoint and confirm identical row count & sums
    let expected_total_rows: i64 = expected_aggs
        .values()
        .map(|v| match v[0] {
            AggValue::Count(c) => c,
            _ => 0,
        })
        .sum();
    drop(db);

    let db2 = Database::open(&dir, cfg).unwrap();
    let txn = db2.begin_txn();
    let batches = txn
        .scan_arrow(tid, RowId(0)..RowId(u64::MAX), Some(&[1]), false, false)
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
            txn.finish_readonly().unwrap();
            batches[0].filter_visible().unwrap()
        });
        wait_until_read.recv().unwrap();
        let result = db.drop_table("old");
        finish.send(()).unwrap();
        assert!(
            matches!(result, Err(fdb::Error::SqlExec(message)) if message.contains("transactions are active"))
        );
        reader.join().unwrap()
    });

    db.drop_table("old").unwrap();
    let replacement = db.create_table("replacement", schema).unwrap();
    let new_payload = "new owner".repeat(1000);
    let mut writer = db.begin_txn();
    let rid = writer
        .insert(replacement, vec![Value::VarChar(new_payload.clone())])
        .unwrap();
    writer.commit().unwrap();
    assert_eq!(db.stats().total_pages_allocated, allocated);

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
