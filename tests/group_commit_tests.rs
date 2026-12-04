//! End-to-end Group Commit WAL integration tests:
//! - Concurrent durable `Transaction::commit()` and reopen via WAL replay
//! - Serialized baseline (`group_commit.enabled = false`) vs enabled comparison
//! - Prefix-consistent MVCC snapshots & `snapshot_zset(t1) + diff_zset(t1, t2) == snapshot_zset(t2)`
//! - Live DBSP `DistinctView`, `GroupByView`, and `JoinView` under concurrent group commit +
//!   exact `SUM(INT64)` overflow fallback rejection before WAL commit
//! - Concurrent DDL (`ALTER TABLE ADD COLUMN`), mid-flight view registration, vacuum & checkpoint
//! - Concurrent durable `SqlSession` transactions with primary-key and secondary indexes

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use fdb::wal::{manager::WalManager, record::WalRecord};
use fdb::{
    AbelianGroup, AggSpec, AggValue, ColumnDef, DataType, Database, DbConfig, Error,
    GroupCommitConfig, OrdValue, RowId, RowTuple, SqlResult, SqlSession, Value, ZSet,
    aggregate_i64_batches,
};

fn test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_gc_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn viewless_writes_validate_rows_and_seed_a_later_view() {
    let dir = test_dir("viewless_validation");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let table = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();
    let mut txn = db.begin_txn();
    assert!(matches!(
        txn.insert(table, vec![Value::VarChar("invalid".into())]),
        Err(Error::TypeMismatch { .. })
    ));
    txn.insert(table, vec![Value::Int64(17)]).unwrap();
    assert_eq!(txn.commit().unwrap(), 1);
    let view = db.register_distinct_view("d", table, None, None).unwrap();
    let seeded = view.snapshot();
    assert_eq!(seeded.len(), 1);
    assert_eq!(seeded.weight(&vec![OrdValue(Value::Int64(17))]), 1);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn weighted_distinct_tracks_membership_above_i64_max_and_retracts_exactly() {
    let dir = test_dir("wide_distinct");
    let config = DbConfig::default();
    let db = Database::open(&dir, config.clone()).unwrap();
    let table = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();
    let view = db.register_distinct_view("d", table, None, None).unwrap();
    let key = vec![OrdValue(Value::Int64(17))];
    let mut first = db.begin_txn();
    let heavy = first
        .insert_weighted(table, vec![Value::Int64(17)], i64::MAX)
        .unwrap();
    let light = first.insert(table, vec![Value::Int64(17)]).unwrap();
    first.commit().unwrap();
    assert_eq!(view.snapshot().weight(&key), 1);
    let mut next = db.begin_txn();
    let extra = next.insert(table, vec![Value::Int64(17)]).unwrap();
    next.commit().unwrap();
    assert!(view.last_delta().is_empty());
    drop(db);

    let reopened = Database::open(&dir, config).unwrap();
    let view = reopened
        .register_distinct_view("d", table, None, None)
        .unwrap();
    assert_eq!(view.snapshot().weight(&key), 1);
    let mut remove = reopened.begin_txn();
    assert!(remove.delete(table, heavy).unwrap());
    remove.commit().unwrap();
    assert_eq!(view.snapshot().weight(&key), 1);
    assert!(view.last_delta().is_empty());
    let mut remove = reopened.begin_txn();
    assert!(remove.delete(table, light).unwrap());
    assert!(remove.delete(table, extra).unwrap());
    remove.commit().unwrap();
    assert!(view.snapshot().is_empty());
    assert_eq!(view.last_delta().weight(&key), -1);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn weighted_join_validates_final_weights_before_wal_and_allows_cancellation() {
    let dir = test_dir("wide_join");
    let config = DbConfig::default();
    let db = Database::open(&dir, config.clone()).unwrap();
    let columns = vec![ColumnDef::new("n", DataType::Int64, false)];
    let left = db.create_table("a", columns.clone()).unwrap();
    let right = db.create_table("b", columns).unwrap();
    let view = db.register_join_view("j", left, 0, right, 0).unwrap();
    let value = vec![Value::Int64(17)];
    let ord = OrdValue(Value::Int64(17));
    let joined = (ord.clone(), vec![ord.clone()], vec![ord]);
    let mut seed = db.begin_txn();
    let heavy = seed.insert_weighted(left, value.clone(), i64::MAX).unwrap();
    let rhs = seed.insert(right, value.clone()).unwrap();
    assert_eq!(seed.commit().unwrap(), 1);
    assert_eq!(view.snapshot().weight(&joined), i64::MAX);

    let mut overflow = db.begin_txn();
    let rejected_id = overflow.txn_id();
    let rejected = overflow.insert(right, value.clone()).unwrap();
    assert!(matches!(
        overflow.commit(),
        Err(Error::SqlExec(err)) if err == "join output weight overflow"
    ));
    assert_eq!(db.latest_commit_ts(), 1);
    assert_eq!(view.snapshot().weight(&joined), i64::MAX);

    // The simultaneous left retraction and right increment have bilinear terms
    // outside i64. Their combined delta and the final weight are representable.
    let mut cancel = db.begin_txn();
    assert!(cancel.delete(left, heavy).unwrap());
    cancel.insert(left, value).unwrap();
    assert_eq!(cancel.add_weight(right, rhs, 2).unwrap(), Some(3));
    assert_eq!(cancel.commit().unwrap(), 2);
    assert_eq!(view.last_delta().weight(&joined), 3 - i64::MAX);
    assert_eq!(view.snapshot().weight(&joined), 3);
    drop(db);

    let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    assert!(tail.is_none());
    assert!(!frames.iter().any(|frame| {
        frame.txn_id == rejected_id && matches!(frame.record, WalRecord::TxnCommit { .. })
    }));
    let reopened = Database::open(&dir, config).unwrap();
    let view = reopened.register_join_view("j", left, 0, right, 0).unwrap();
    assert_eq!(view.snapshot().weight(&joined), 3);
    assert!(reopened.begin_txn().get(right, rejected).unwrap().is_none());
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn weighted_join_seed_consolidates_opposing_weights_across_pages() {
    let dir = test_dir("join_seed_across_pages");
    let config = DbConfig {
        page_size: 8192,
        exec: fdb::ExecutionConfig {
            target_batch_size: 256,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Database::open(&dir, config.clone()).unwrap();
    let columns = vec![ColumnDef::new("n", DataType::Int64, false)];
    let left = db.create_table("a", columns.clone()).unwrap();
    let right = db.create_table("b", columns).unwrap();
    let mut txn = db.begin_txn();
    txn.insert_weighted(left, vec![Value::Int64(17)], i64::MAX)
        .unwrap();
    txn.insert_weighted(right, vec![Value::Int64(17)], 2)
        .unwrap();
    for n in 100..800 {
        txn.insert(right, vec![Value::Int64(n)]).unwrap();
    }
    txn.insert_weighted(right, vec![Value::Int64(17)], -1)
        .unwrap();
    txn.commit().unwrap();
    drop(db);

    let reopened = Database::open(&dir, config).unwrap();
    let key = OrdValue(Value::Int64(17));
    let row = vec![key.clone()];
    let right_weights = reopened
        .snapshot_zset(right, reopened.latest_commit_ts(), None, false)
        .unwrap()
        .iter()
        .map(|batch| batch.to_zset().unwrap().weight(&row))
        .filter(|&weight| weight != 0)
        .collect::<Vec<_>>();
    assert_eq!(right_weights, [2, -1]);
    let view = reopened.register_join_view("j", left, 0, right, 0).unwrap();
    assert_eq!(view.snapshot().weight(&(key, row.clone(), row)), i64::MAX);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn weighted_count_and_negative_sum_overflow_are_rejected_before_commit_wal() {
    for (spec, seed_value, seed_weight, next_value, expected, message) in [
        (
            AggSpec::Count,
            1,
            i64::MAX,
            1,
            AggValue::Count(i64::MAX),
            "COUNT overflow",
        ),
        (
            AggSpec::SumI64 { col: 0 },
            i64::MIN,
            1,
            -1,
            AggValue::SumI64(i64::MIN),
            "SUM(INT64) overflow",
        ),
    ] {
        let dir = test_dir(if matches!(spec, AggSpec::Count) {
            "count_boundary"
        } else {
            "sum_lower_boundary"
        });
        let config = DbConfig::default();
        let db = Database::open(&dir, config.clone()).unwrap();
        let table = db
            .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
            .unwrap();
        let view = db
            .register_group_by_view("g", table, None, vec![], vec![spec])
            .unwrap();
        let mut seed = db.begin_txn();
        let seed_row = seed
            .insert_weighted(table, vec![Value::Int64(seed_value)], seed_weight)
            .unwrap();
        assert_eq!(seed.commit().unwrap(), 1);
        let mut over = db.begin_txn();
        let rejected_id = over.txn_id();
        let rejected_row = over.insert(table, vec![Value::Int64(next_value)]).unwrap();
        assert!(matches!(over.commit(), Err(Error::SqlExec(err)) if err.contains(message)));
        assert_eq!(db.latest_commit_ts(), 1);
        assert_eq!(view.snapshot().get(&vec![]), Some(&vec![expected]));
        drop(db);

        let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
        assert!(tail.is_none());
        assert!(!frames.iter().any(|frame| {
            frame.txn_id == rejected_id && matches!(frame.record, WalRecord::TxnCommit { .. })
        }));
        let reopened = Database::open(&dir, config).unwrap();
        let reader = reopened.begin_txn();
        assert_eq!(
            reader.get(table, seed_row).unwrap().unwrap().weight,
            seed_weight
        );
        assert!(reader.get(table, rejected_row).unwrap().is_none());
        drop(reader);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn concurrent_durable_commits_survive_reopen_without_checkpoint() {
    let dir = test_dir("durable_batch_crash");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 128,
        avg_varlen_budget: 24,
        sync_on_commit: true,
        group_commit: GroupCommitConfig::default(),
        ..Default::default()
    };

    let workers = 8usize;
    let commits_per_worker = 25usize;
    let expected_commits = (workers * commits_per_worker) as u64;

    let (tid, expected_sum, expected_rows) = {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let tid = db
            .create_table(
                "ledger",
                vec![
                    ColumnDef::new("worker", DataType::Int32, false),
                    ColumnDef::new("amount", DataType::Int64, false),
                    ColumnDef::new("memo", DataType::VarChar, false),
                ],
            )
            .unwrap();

        let barrier = Arc::new(Barrier::new(workers));
        let mut handles = Vec::new();
        for w in 0..workers {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let mut local_sum = 0i64;
                let mut local_rows = 0usize;
                let mut my_rids = Vec::new();
                barrier.wait();
                for i in 0..commits_per_worker {
                    let mut txn = db.begin_txn();
                    let amt = ((w as i64) + 1) * 100 + (i as i64);
                    let rid = txn
                        .insert(
                            tid,
                            vec![
                                Value::Int32(w as i32),
                                Value::Int64(amt),
                                Value::VarChar(format!("gc-worker-{w}-tx-{i:04}")),
                            ],
                        )
                        .unwrap();
                    local_sum += amt;
                    local_rows += 1;

                    // Exercise updates and deletes mixed into durable group-committed txns.
                    if let Some(&prev) = my_rids.last()
                        && i % 5 == 0
                    {
                        let old_amt = ((w as i64) + 1) * 100 + ((i - 1) as i64);
                        let new_amt = old_amt + 50;
                        assert!(
                            txn.update(tid, prev, &[(1, Value::Int64(new_amt))])
                                .unwrap()
                        );
                        local_sum += 50;
                    }
                    txn.commit().unwrap();
                    my_rids.push(rid);
                }
                (local_sum, local_rows)
            }));
        }

        let mut total_sum = 0i64;
        let mut total_rows = 0usize;
        for h in handles {
            let (s, r) = h.join().unwrap();
            total_sum += s;
            total_rows += r;
        }

        let stats = db.stats();
        assert_eq!(stats.wal.synced_commits, expected_commits);
        assert_eq!(stats.wal.sync_epoch_errors, 0);

        // Leave the commits in the WAL so reopen exercises replay.
        (tid, total_sum, total_rows)
    };

    // Reopen and verify every durable group-committed transaction survived crash recovery.
    let db2 = Database::open(&dir, cfg).unwrap();
    let txn = db2.begin_txn();
    let batches = txn
        .scan_arrow(tid, RowId(0)..RowId(u64::MAX), Some(&[1]), false, false)
        .unwrap();
    let agg = aggregate_i64_batches(&batches, 0, None).unwrap();
    assert_eq!(agg.count as usize, expected_rows);
    assert_eq!(agg.sum_i64, expected_sum);

    drop(txn);
    drop(db2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn group_commit_disabled_runs_serial_sync_per_commit() {
    let dir = test_dir("disabled_serial");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 64,
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };

    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();

    let workers = 4usize;
    let per_worker = 10usize;
    let total = (workers * per_worker) as u64;
    let barrier = Arc::new(Barrier::new(workers));
    let mut handles = Vec::new();
    for w in 0..workers {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            for i in 0..per_worker {
                let mut txn = db.begin_txn();
                txn.insert(tid, vec![Value::Int64((w * 100 + i) as i64)])
                    .unwrap();
                txn.commit().unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let wal = db.wal_stats();
    assert_eq!(wal.synced_commits, total);
    assert_eq!(wal.max_commits_per_sync, 1);
    assert!(wal.sync_epochs >= total);

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn group_commit_preserves_mvcc_prefix_visibility_and_diff_zset() {
    let dir = test_dir("mvcc_prefix_diff");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 128,
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: true,
            max_delay_us: 200,
            max_batch_size: 16,
            ..Default::default()
        },
        ..Default::default()
    };

    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "events",
            vec![
                ColumnDef::new("writer", DataType::Int32, false),
                ColumnDef::new("seq", DataType::Int64, false),
            ],
        )
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let diff_checks = Arc::new(AtomicUsize::new(0));
    let mut writer_handles = Vec::new();
    let mut reader_handles = Vec::new();

    for w in 0..6usize {
        let db = Arc::clone(&db);
        writer_handles.push(thread::spawn(move || {
            for seq in 0..25i64 {
                let mut txn = db.begin_txn();
                txn.insert(tid, vec![Value::Int32(w as i32), Value::Int64(seq)])
                    .unwrap();
                txn.commit().unwrap();
            }
        }));
    }

    for _ in 0..2 {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let checks = Arc::clone(&diff_checks);
        reader_handles.push(thread::spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let t1 = db.latest_commit_ts();
                let mut z1: ZSet<RowTuple> = ZSet::new();
                for batch in db.snapshot_zset(tid, t1, None, false).unwrap() {
                    z1.add_assign(&batch.to_zset().unwrap());
                }

                // Also verify repeatable snapshot isolation during concurrent group commits.
                let snap_txn = db.begin_txn();
                let c1: usize = snap_txn
                    .scan_all_arrow(tid, Some(&[0]))
                    .unwrap()
                    .iter()
                    .map(|b| b.visible_count())
                    .sum();
                thread::yield_now();
                let c2: usize = snap_txn
                    .scan_all_arrow(tid, Some(&[0]))
                    .unwrap()
                    .iter()
                    .map(|b| b.visible_count())
                    .sum();
                assert_eq!(c1, c2, "Snapshot Isolation violated during group commit");
                drop(snap_txn);

                let t2 = db.latest_commit_ts();
                if t2 > t1 {
                    let mut diff: ZSet<RowTuple> = ZSet::new();
                    for batch in db.diff_zset(tid, t1, t2, None, false).unwrap() {
                        diff.add_assign(&batch.to_zset().unwrap());
                    }
                    let mut z2: ZSet<RowTuple> = ZSet::new();
                    for batch in db.snapshot_zset(tid, t2, None, false).unwrap() {
                        z2.add_assign(&batch.to_zset().unwrap());
                    }
                    let mut reconstructed = z1;
                    reconstructed.add_assign(&diff);
                    assert_eq!(
                        reconstructed, z2,
                        "snapshot_zset({t1}) + diff_zset({t1}, {t2}) != snapshot_zset({t2})"
                    );
                    checks.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }

    for h in writer_handles {
        h.join().unwrap();
    }
    stop.store(true, Ordering::Release);
    for h in reader_handles {
        h.join().unwrap();
    }

    assert!(diff_checks.load(Ordering::Relaxed) > 0);
    assert_eq!(db.latest_commit_ts(), 6 * 25);

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn group_commit_with_live_dbsp_views_and_exact_overflow_rejection() {
    let dir = test_dir("dbsp_views_overflow");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 128,
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: true,
            max_delay_us: 200,
            max_batch_size: 16,
            ..Default::default()
        },
        ..Default::default()
    };

    let (orders_tid, customers_tid) = {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let customers_tid = db
            .create_table(
                "customers",
                vec![
                    ColumnDef::new("cust_id", DataType::Int32, false),
                    ColumnDef::new("tier", DataType::VarChar, false),
                ],
            )
            .unwrap();
        let orders_tid = db
            .create_table(
                "orders",
                vec![
                    ColumnDef::new("cust_id", DataType::Int32, false),
                    ColumnDef::new("amount", DataType::Int64, false),
                ],
            )
            .unwrap();

        {
            let mut seed = db.begin_txn();
            for c in 0..4i32 {
                seed.insert(
                    customers_tid,
                    vec![Value::Int32(c), Value::VarChar(format!("tier-{c}"))],
                )
                .unwrap();
            }
            seed.commit().unwrap();
        }

        let distinct_view = db
            .register_distinct_view("distinct_custs", orders_tid, None, Some(vec![0]))
            .unwrap();
        let group_view = db
            .register_group_by_view(
                "cust_totals",
                orders_tid,
                None,
                vec![0],
                vec![AggSpec::Count, AggSpec::SumI64 { col: 1 }],
            )
            .unwrap();
        let join_view = db
            .register_join_view("cust_orders", customers_tid, 0, orders_tid, 0)
            .unwrap();

        let workers = 6usize;
        let per_worker = 25usize;
        let committed_count = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(workers));
        let mut handles = Vec::new();
        for w in 0..workers {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            let committed = Arc::clone(&committed_count);
            handles.push(thread::spawn(move || {
                let mut my_rids = Vec::new();
                barrier.wait();
                for i in 0..per_worker {
                    let mut txn = db.begin_txn();
                    let cid = ((w + i) % 4) as i32;
                    let rid = txn
                        .insert(
                            orders_tid,
                            vec![Value::Int32(cid), Value::Int64(10 + (i as i64))],
                        )
                        .unwrap();
                    if let Some(&old) = my_rids.last()
                        && i % 4 == 0
                    {
                        let _ = txn.update(orders_tid, old, &[(1, Value::Int64(99))]);
                    }
                    if i % 11 == 0 {
                        txn.abort().unwrap();
                    } else {
                        txn.commit().unwrap();
                        committed.fetch_add(1, Ordering::Relaxed);
                        my_rids.push(rid);
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let total_committed = committed_count.load(Ordering::Relaxed) as u64;
        let wal = db.wal_stats();
        assert_eq!(wal.synced_commits, total_committed + 1); // Includes the customer seed commit.
        assert_eq!(wal.sync_epoch_errors, 0);

        // Verify Fundamental DBSP Theorem across all 3 views!
        let ts = db.latest_commit_ts();
        let mut expected_distinct: ZSet<RowTuple> = ZSet::new();
        let mut expected_groups: BTreeMap<RowTuple, (i64, i64)> = BTreeMap::new();
        let mut expected_join: ZSet<(OrdValue, RowTuple, RowTuple)> = ZSet::new();

        for batch in db.snapshot_zset(orders_tid, ts, None, false).unwrap() {
            let z = batch.to_zset().unwrap();
            for (row, w) in z.iter() {
                let key = vec![row[0].clone()];
                expected_distinct.insert(key.clone(), w);
                if let Value::Int64(amt) = row[1].0 {
                    let entry = expected_groups.entry(key).or_insert((0, 0));
                    entry.0 += w;
                    entry.1 += amt * w;
                }
                if let Value::Int32(cid) = row[0].0 {
                    let cust_row = vec![
                        OrdValue(Value::Int32(cid)),
                        OrdValue(Value::VarChar(format!("tier-{cid}"))),
                    ];
                    expected_join.insert((row[0].clone(), cust_row, row.clone()), w);
                }
            }
        }
        let mut expected_distinct_set: ZSet<RowTuple> = ZSet::new();
        for (k, w) in expected_distinct.iter() {
            if w > 0 {
                expected_distinct_set.insert(k.clone(), 1);
            }
        }
        let expected_group_aggs: BTreeMap<RowTuple, Vec<AggValue>> = expected_groups
            .into_iter()
            .filter(|(_, (cnt, _))| *cnt > 0)
            .map(|(k, (cnt, sum))| (k, vec![AggValue::Count(cnt), AggValue::SumI64(sum)]))
            .collect();

        assert_eq!(distinct_view.snapshot(), expected_distinct_set);
        assert_eq!(group_view.snapshot(), expected_group_aggs);
        assert_eq!(join_view.snapshot(), expected_join);

        // Now test exact SUM(INT64) overflow fallback near i64::MAX under concurrency!
        // Group 99 starts at i64::MAX - 10; two concurrent txns each try to add +8.
        {
            let mut seed = db.begin_txn();
            seed.insert(
                orders_tid,
                vec![Value::Int32(99), Value::Int64(i64::MAX - 10)],
            )
            .unwrap();
            seed.commit().unwrap();
        }
        let race_barrier = Arc::new(Barrier::new(2));
        let mut race_handles = Vec::new();
        for _ in 0..2 {
            let db = Arc::clone(&db);
            let race_barrier = Arc::clone(&race_barrier);
            race_handles.push(thread::spawn(move || {
                let mut txn = db.begin_txn();
                txn.insert(orders_tid, vec![Value::Int32(99), Value::Int64(8)])
                    .unwrap();
                race_barrier.wait();
                txn.commit()
            }));
        }
        let mut ok_cnt = 0usize;
        let mut overflow_cnt = 0usize;
        for h in race_handles {
            match h.join().unwrap() {
                Ok(_) => ok_cnt += 1,
                Err(Error::SqlExec(msg)) if msg.contains("SUM(INT64) overflow") => {
                    overflow_cnt += 1;
                }
                Err(other) => panic!("unexpected commit error: {other}"),
            }
        }
        assert_eq!(ok_cnt, 1, "exactly one +8 commit must succeed");
        assert_eq!(
            overflow_cnt, 1,
            "the second +8 commit must be rejected BEFORE WAL commit"
        );
        assert_eq!(
            group_view.snapshot().get(&vec![OrdValue(Value::Int32(99))]),
            Some(&vec![AggValue::Count(2), AggValue::SumI64(i64::MAX - 2)])
        );

        (orders_tid, customers_tid)
    };

    // Reopen without checkpoint: rejected overflow txn must NOT be committed on disk!
    let db2 = Database::open(&dir, cfg).unwrap();
    let txn = db2.begin_txn();
    let mut sum_99 = 0i128;
    let mut cnt_99 = 0usize;
    for batch in db2
        .snapshot_zset(orders_tid, db2.latest_commit_ts(), None, false)
        .unwrap()
    {
        for (row, w) in batch.to_zset().unwrap().iter() {
            if row[0] == OrdValue(Value::Int32(99))
                && let Value::Int64(v) = row[1].0
            {
                sum_99 += i128::from(v) * i128::from(w);
                cnt_99 += w as usize;
            }
        }
    }
    assert_eq!(cnt_99, 2);
    assert_eq!(sum_99, i128::from(i64::MAX - 2));
    assert_eq!(
        txn.scan_all_arrow(customers_tid, Some(&[0]))
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum::<usize>(),
        4
    );

    drop(txn);
    drop(db2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn checkpoint_replaces_wal_between_concurrent_commit_waves_and_replays_both() {
    let dir = test_dir("checkpoint_waves");
    let config = DbConfig::default();
    let db = Database::open(&dir, config.clone()).unwrap();
    let table = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();
    let workers = 4;
    let first_wave_done = Barrier::new(workers + 1);
    let second_wave_start = Barrier::new(workers + 1);
    let (checkpoint, replacement, expected) = thread::scope(|scope| {
        let writers: Vec<_> = (0..workers)
            .map(|writer| {
                let db = &db;
                let first_wave_done = &first_wave_done;
                let second_wave_start = &second_wave_start;
                scope.spawn(move || {
                    let write = |n| {
                        let mut txn = db.begin_txn();
                        let rid = txn.insert(table, vec![Value::Int64(n)])?;
                        txn.commit()?;
                        Ok::<_, Error>((rid, n))
                    };
                    let first = write(writer as i64);
                    first_wave_done.wait();
                    second_wave_start.wait();
                    [first.unwrap(), write((writer + workers) as i64).unwrap()]
                })
            })
            .collect();
        first_wave_done.wait();
        let checkpoint = db.checkpoint();
        let replacement = WalManager::inspect_file(dir.join("wal.log"));
        second_wave_start.wait();
        let expected = writers
            .into_iter()
            .flat_map(|writer| writer.join().unwrap())
            .collect::<Vec<_>>();
        (checkpoint.unwrap(), replacement.unwrap(), expected)
    });
    let (frames, tail) = replacement;
    assert!(tail.is_none());
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].lsn, checkpoint);
    assert!(matches!(frames[0].record, WalRecord::Checkpoint { .. }));
    assert!(matches!(frames[1].record, WalRecord::PageImage { .. }));
    assert_eq!(db.wal_stats().synced_commits, expected.len() as u64);
    drop(db);

    let reopened = Database::open(&dir, config).unwrap();
    let reader = reopened.begin_txn();
    for (rid, n) in expected {
        assert_eq!(
            reader.get(table, rid).unwrap().unwrap().values,
            vec![Value::Int64(n)]
        );
    }
    drop(reader);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn group_commit_concurrent_with_ddl_view_registration_and_checkpoint() {
    let dir = test_dir("ddl_view_checkpoint");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 128,
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: true,
            max_delay_us: 200,
            max_batch_size: 16,
            ..Default::default()
        },
        ..Default::default()
    };

    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let tid = db
        .create_table(
            "metrics",
            vec![
                ColumnDef::new("bucket", DataType::Int32, false),
                ColumnDef::new("val", DataType::Int64, false),
            ],
        )
        .unwrap();

    let writers_done = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    for w in 0..6usize {
        let db = Arc::clone(&db);
        handles.push(thread::spawn(move || {
            for i in 0..30i64 {
                let mut txn = db.begin_txn();
                // Schema may gain a 3rd column mid-flight; read current schema before insert.
                let schema = db.table_schema(tid).unwrap();
                let mut vals = vec![
                    Value::Int32(((w as i64 + i) % 5) as i32),
                    Value::Int64(1 + i),
                ];
                if schema.columns.len() == 3 {
                    vals.push(Value::Int64(7));
                }
                if txn.insert(tid, vals).is_err() {
                    // Retry once if ALTER TABLE raced between table_schema() and insert().
                    let schema = db.table_schema(tid).unwrap();
                    let mut vals = vec![
                        Value::Int32(((w as i64 + i) % 5) as i32),
                        Value::Int64(1 + i),
                    ];
                    if schema.columns.len() == 3 {
                        vals.push(Value::Int64(7));
                    }
                    txn.insert(tid, vals).unwrap();
                }
                txn.commit().unwrap();
            }
        }));
    }

    // Interleave view registration, ALTER TABLE ADD COLUMN, drop_view, vacuum, and checkpoint
    // while 6 threads are actively group-committing!
    thread::sleep(std::time::Duration::from_millis(5));
    let temp_view = db
        .register_distinct_view("temp_distinct", tid, None, Some(vec![0]))
        .unwrap();
    db.alter_table_add_column(
        tid,
        ColumnDef::new("tag", DataType::Int64, false).with_default(Value::Int64(7)),
    )
    .unwrap();
    let mid_flight_view = db
        .register_group_by_view(
            "mid_flight_totals",
            tid,
            None,
            vec![0],
            vec![AggSpec::Count, AggSpec::SumI64 { col: 1 }],
        )
        .unwrap();
    assert!(db.drop_view("temp_distinct"));
    drop(temp_view);
    let _ = db.vacuum(tid).unwrap();
    db.checkpoint().unwrap();

    for h in handles {
        h.join().unwrap();
    }
    writers_done.store(true, Ordering::Release);

    // Verify mid-flight registered view never double-counted or missed a single in-flight commit!
    let mut expected: BTreeMap<RowTuple, (i64, i64)> = BTreeMap::new();
    for batch in db
        .snapshot_zset(tid, db.latest_commit_ts(), None, false)
        .unwrap()
    {
        for (row, w) in batch.to_zset().unwrap().iter() {
            let key = vec![row[0].clone()];
            if let Value::Int64(v) = row[1].0 {
                let e = expected.entry(key).or_insert((0, 0));
                e.0 += w;
                e.1 += v * w;
            }
        }
    }
    let expected_aggs: BTreeMap<RowTuple, Vec<AggValue>> = expected
        .into_iter()
        .map(|(k, (c, s))| (k, vec![AggValue::Count(c), AggValue::SumI64(s)]))
        .collect();
    assert_eq!(mid_flight_view.snapshot(), expected_aggs);

    let total_rows: i64 = expected_aggs
        .values()
        .map(|v| match v[0] {
            AggValue::Count(c) => c,
            _ => 0,
        })
        .sum();
    assert_eq!(total_rows, 6 * 30);

    drop(db);
    let db2 = Database::open(&dir, cfg).unwrap();
    let txn = db2.begin_txn();
    let count: usize = txn
        .scan_all_arrow(tid, Some(&[2]))
        .unwrap()
        .iter()
        .map(|b| b.visible_count())
        .sum();
    assert_eq!(count, 6 * 30);
    drop(txn);
    drop(db2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn group_commit_sql_sessions_durable_concurrency() {
    let dir = test_dir("sql_durable");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 128,
        sync_on_commit: true,
        group_commit: GroupCommitConfig::default(),
        ..Default::default()
    };

    let workers = 6usize;
    let rows_per_worker = 20i64;
    let expected_rows = (workers as i64) * rows_per_worker;

    {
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
            s.execute("CREATE INDEX idx_owner ON accounts (owner)")
                .unwrap();
        }

        let barrier = Arc::new(Barrier::new(workers));
        let mut handles = Vec::new();
        for w in 0..workers {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let mut s = SqlSession::new(db);
                barrier.wait();
                for i in 0..rows_per_worker {
                    let id = (w as i64) * 1000 + i;
                    s.execute(&format!(
                        "INSERT INTO accounts VALUES ({id}, 'user_{w}', {})",
                        100 + i
                    ))
                    .unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let wal = db.wal_stats();
        assert_eq!(wal.synced_commits, expected_rows as u64);
        assert_eq!(wal.sync_epoch_errors, 0);
    }

    // Reopen without checkpoint and verify every SQL commit survived!
    let db2 = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut s = SqlSession::new(db2);
    let res = s
        .execute("SELECT COUNT(*), SUM(balance) FROM accounts")
        .unwrap();
    if let SqlResult::Query { rows, .. } = res {
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Int64(expected_rows));
        let expected_sum: i64 = (0..workers as i64)
            .flat_map(|_| (0..rows_per_worker).map(|i| 100 + i))
            .sum();
        assert_eq!(rows[0][1], Value::Int64(expected_sum));
    } else {
        panic!("expected query result");
    }

    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}
