//! Independent audit probes for commit 6424f75 (Group Commit WAL).
//! Not part of the deliverable; run inside a throwaway git worktree as
//! `tests/audit_probe_tests.rs`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use fdb::{
    AggSpec, ColumnDef, DataType, Database, DbConfig, Error, GroupCommitConfig, Value,
};

fn probe_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_audit_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// PROBE A: does `max_delay_us > 0` add the full linger window to every *single-threaded*
/// durable commit (leader lingers even when it is the only waiter)?
#[test]
fn probe_linger_window_latency_for_a_lone_committer() {
    let dir = probe_dir("linger_lone");
    let cfg = DbConfig {
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: true,
            max_delay_us: 20_000, // 20 ms
            max_batch_size: 16,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let t0 = Instant::now();
    for i in 0..5i64 {
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(i)]).unwrap();
        txn.commit().unwrap();
    }
    let elapsed = t0.elapsed();
    println!("PROBE A: 5 lone durable commits with max_delay_us=20000 took {elapsed:?}");
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PROBE B: hammer every lock interaction the 3-stage pipeline introduces, including the
/// serialized `GroupByView` overflow fallback racing optimistic headroom reservations,
/// mid-flight DDL/view registration, checkpoint and vacuum. Watchdog-detects deadlock.
#[test]
fn probe_group_commit_lock_graph_stress() {
    let dir = probe_dir("lock_stress");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 256,
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: true,
            max_delay_us: 100,
            max_batch_size: 8,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("g", DataType::Int32, false),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        )
        .unwrap();
    let other = db
        .create_table(
            "o",
            vec![ColumnDef::new("g", DataType::Int32, false)],
        )
        .unwrap();

    // Seed group 7 right under i64::MAX so every +8 commit must take the exact fallback.
    {
        let mut t = db.begin_txn();
        t.insert(tid, vec![Value::Int32(7), Value::Int64(i64::MAX - 8)])
            .unwrap();
        t.insert(other, vec![Value::Int32(7)]).unwrap();
        t.commit().unwrap();
    }

    let gview = db
        .register_group_by_view(
            "g_totals",
            tid,
            None,
            vec![0],
            vec![AggSpec::Count, AggSpec::SumI64 { col: 1 }],
        )
        .unwrap();
    let _dview = db
        .register_distinct_view("d_view", tid, None, Some(vec![0]))
        .unwrap();
    let _jview = db.register_join_view("j_view", other, 0, tid, 0).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let progress = Arc::new(AtomicUsize::new(0));
    let fallbacks = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    let barrier = Arc::new(Barrier::new(10));

    // 6 ordinary durable committers on the optimistic-reservation path.
    for w in 0..6usize {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let progress = Arc::clone(&progress);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            let mut i = 0i64;
            while !stop.load(Ordering::Relaxed) {
                let mut txn = db.begin_txn();
                txn.insert(tid, vec![Value::Int32((w as i32) % 4), Value::Int64(i % 97)])
                    .unwrap();
                txn.commit().unwrap();
                progress.fetch_add(1, Ordering::Relaxed);
                i += 1;
            }
        }));
    }

    // 2 threads that always force the serialized exact-overflow fallback on group 7.
    for _ in 0..2usize {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let fallbacks = Arc::clone(&fallbacks);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            while !stop.load(Ordering::Relaxed) {
                let mut txn = db.begin_txn();
                txn.insert(tid, vec![Value::Int32(7), Value::Int64(8)]).unwrap();
                match txn.commit() {
                    Ok(_) => {}
                    Err(Error::SqlExec(msg)) if msg.contains("SUM(INT64) overflow") => {
                        fallbacks.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => panic!("unexpected commit error: {e}"),
                }
            }
        }));
    }

    // 1 maintenance thread: checkpoint, vacuum, view register/drop, native view reads.
    {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let gview2 = Arc::clone(&gview);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            let mut n = 0usize;
            while !stop.load(Ordering::Relaxed) {
                db.checkpoint().expect("checkpoint under concurrent group commit");
                let _ = db.vacuum(tid).unwrap();
                let name = format!("tmp_{n}");
                let v = db
                    .register_distinct_view(&name, tid, None, Some(vec![0]))
                    .unwrap();
                assert!(db.drop_view(&name));
                drop(v);
                let _ = gview2.snapshot();
                let _ = db.latest_commit_ts();
                n += 1;
            }
        }));
    }

    barrier.wait();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut last = 0usize;
    let mut stalls = 0;
    while Instant::now() < deadline {
        thread::sleep(Duration::from_millis(250));
        let cur = progress.load(Ordering::Relaxed);
        if cur == last {
            stalls += 1;
            assert!(stalls < 12, "no commit progress for 3s: suspected deadlock");
        } else {
            stalls = 0;
        }
        last = cur;
    }
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }

    println!(
        "PROBE B: commits={} overflow_rejections={}, wal={:?}",
        progress.load(Ordering::Relaxed),
        fallbacks.load(Ordering::Relaxed),
        db.wal_stats()
    );
    assert!(fallbacks.load(Ordering::Relaxed) > 0, "fallback path never exercised");

    // Final invariant: the group-by view must exactly match a fresh snapshot aggregation.
    let ts = db.latest_commit_ts();
    let mut expected: std::collections::BTreeMap<Vec<fdb::OrdValue>, (i64, i128)> =
        Default::default();
    for batch in db.snapshot_zset(tid, ts, None, false).unwrap() {
        for (row, w) in batch.to_zset().unwrap().iter() {
            if let Value::Int64(v) = row[1].0 {
                let e = expected.entry(vec![row[0].clone()]).or_insert((0, 0));
                e.0 += w;
                e.1 += i128::from(v) * i128::from(w);
            }
        }
    }
    let snap = gview.snapshot();
    assert_eq!(snap.len(), expected.iter().filter(|(_, (c, _))| *c > 0).count());
    for (k, (c, s)) in expected.iter().filter(|(_, (c, _))| *c > 0) {
        let got = snap.get(k).expect("group present in view");
        assert_eq!(
            got,
            &vec![
                fdb::AggValue::Count(*c),
                fdb::AggValue::SumI64(i64::try_from(*s).unwrap())
            ],
            "group {k:?} diverged"
        );
    }

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
