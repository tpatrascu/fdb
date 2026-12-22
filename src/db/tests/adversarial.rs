use super::*;
use crate::exec::spill::run_file::{MANAGED_RUN_ACCESSES, READ_ONLY_SPINE_WRITE, pause_run_writes};
use crate::{SqlResult, SqlSession};
use std::sync::mpsc;

#[test]
fn full_cap_after_admission_does_not_allocate_or_touch_runs_at_publication() {
    for (name, sql) in [
        ("linear", "SELECT n FROM t"),
        ("exact", "SELECT n,COUNT(*) AS c FROM t GROUP BY n"),
    ] {
        let (dir, db, table) = view_test_db(name, true);
        let view = db
            .create_materialized_view("v", sql, ViewRefreshMode::Sync)
            .unwrap();
        let mut txn = db.begin_txn();
        txn.insert(table, vec![Value::Int64(8)]).unwrap();
        let (ready, paused) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        *db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(move || {
            ready.send(()).unwrap();
            wait.recv().unwrap();
            MANAGED_RUN_ACCESSES.set(0);
        }));
        reset_stage3_alloc_probe(&db);
        std::thread::scope(|scope| {
            let writer = scope.spawn(move || {
                let ts = txn.commit().unwrap();
                (ts, MANAGED_RUN_ACCESSES.get())
            });
            paused.recv().unwrap();
            if name == "linear" {
                assert_eq!(view.in_flight_reservations(), 1);
            }
            let memory = db.memory_manager();
            let mut olap = memory.reserve("olap_after_admission", None);
            olap.try_grow(memory.available_bytes()).unwrap();
            assert_eq!(memory.available_bytes(), 0);
            release.send(()).unwrap();
            let (ts, accesses) = writer.join().unwrap();
            assert_eq!(view.applied_commit_ts(), ts);
            assert_eq!(accesses, 0);
            assert_eq!(stage3_alloc_probe(&db), (0, 1));
        });
        assert_eq!(view.materialize_rows().unwrap().len(), 1);
        drop((view, db));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn failed_spine_block_write_aborts_before_wal_and_retry_survives_reopen() {
    let dir = stage3_test_dir("spine_write_fault");
    let cfg = DbConfig {
        sync_on_commit: true,
        exec: ExecutionConfig {
            spine_mem_budget_bytes: 1024,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let mut session = SqlSession::new(db.clone());
    session
        .execute_batch("CREATE TABLE t(n BIGINT NOT NULL); INSERT INTO t VALUES(-1)")
        .unwrap();
    let tid = db.table_id("t").unwrap();
    let sql = "SELECT n,COUNT(*) AS c FROM t GROUP BY n";
    let view = db
        .create_materialized_view("v", sql, ViewRefreshMode::Sync)
        .unwrap();
    let write = || {
        let mut txn = db.begin_txn();
        for n in 0..512 {
            txn.insert(tid, vec![Value::Int64(n)]).unwrap();
        }
        txn.commit()
    };
    let files = || {
        std::fs::read_dir(db.spill_manager().dir())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = files();
    let ts = db.latest_commit_ts();
    let prior = view.materialize_rows().unwrap();
    READ_ONLY_SPINE_WRITE.set(true);
    let err = write().unwrap_err();
    assert!(matches!(err, Error::Io(_)), "{err:?}");
    assert!(!READ_ONLY_SPINE_WRITE.get());
    assert_eq!(ts, db.latest_commit_ts());
    assert_eq!(files(), before);
    assert_eq!(prior, view.materialize_rows().unwrap());
    let SqlResult::Query { rows, .. } = session.execute("SELECT n FROM t").unwrap() else {
        panic!()
    };
    assert_eq!(rows, vec![vec![Value::Int64(-1)]]);
    write().unwrap();
    assert_eq!(view.materialize_rows().unwrap().len(), 513);
    drop((session, view, db));
    let reopened = Arc::new(Database::open(&dir, cfg).unwrap());
    let SqlResult::Query { rows, .. } = SqlSession::new(reopened)
        .execute("SELECT n FROM t ORDER BY n")
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        rows,
        (-1..512).map(|n| vec![Value::Int64(n)]).collect::<Vec<_>>()
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn lagged_async_replay_survives_vacuum_and_idle_tails_wake_on_close() {
    for shutdown in [false, true] {
        let (dir, db, tid) = view_test_db(
            if shutdown {
                "shutdown_tail"
            } else {
                "drop_tail"
            },
            true,
        );
        let mut tx = db.begin_txn();
        let rid = tx.insert(tid, vec![Value::Int64(1)]).unwrap();
        tx.commit().unwrap();
        let (release, wait) = mpsc::channel();
        *db.test_async_worker_start_hook.lock().unwrap() =
            Some(Box::new(move || wait.recv().unwrap()));
        let view = db
            .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
            .unwrap();
        let mut tx = db.begin_txn();
        tx.update(tid, rid, &[(0, Value::Int64(2))]).unwrap();
        let ts = tx.commit().unwrap();
        db.vacuum(tid).unwrap();
        assert!(view.applied_commit_ts() < ts);
        assert_eq!(
            view.materialize_rows().unwrap(),
            vec![vec![Value::Int64(1)]]
        );
        release.send(()).unwrap();
        assert!(db.wait_for_view_commit_ts("v", ts, None).unwrap());
        assert_eq!(
            view.materialize_rows().unwrap(),
            vec![vec![Value::Int64(2)]]
        );
        let mut reader = db.open_view_cdc_reader("v").unwrap();
        let (started, waiting) = mpsc::channel();
        view.notify_on_cdc_wait(started);
        let tail = std::thread::spawn(move || reader.next_batch_blocking(None));
        waiting.recv().unwrap();
        let mut owner = Some(db);
        if shutdown {
            drop(owner.take());
        } else {
            assert!(owner.as_ref().unwrap().drop_view("v").unwrap());
        }
        assert!(tail.join().unwrap().unwrap().is_none());
        drop((view, owner));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn reordered_linear_and_exact_commits_during_an_active_sort_spill() {
    let dir = stage3_test_dir("active_sort");
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                sync_on_commit: true,
                exec: ExecutionConfig {
                    worker_threads: 1,
                    memory_limit_bytes: 4 << 20,
                    spill_trigger_ratio: 0.6,
                    target_batch_size: 128,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap(),
    );
    SqlSession::new(db.clone()).execute_batch(
        "CREATE TABLE l(n BIGINT);CREATE TABLE e(n BIGINT);CREATE TABLE data(n BIGINT, pad VARCHAR);
         INSERT INTO e VALUES (1);
         CREATE MATERIALIZED VIEW linear_v AS SELECT n FROM l;
         CREATE MATERIALIZED VIEW exact_v AS SELECT n, COUNT(*) AS c FROM e GROUP BY n").unwrap();
    let data = db.table_id("data").unwrap();
    let mut tx = db.begin_txn();
    for i in 0..4096 {
        tx.insert(data, vec![Value::Int64(i), Value::VarChar("x".repeat(256))])
            .unwrap();
    }
    tx.commit().unwrap();
    let linear = db.get_view("linear_v").unwrap();
    let exact = db.get_view("exact_v").unwrap();
    let old = exact.snapshot_output().unwrap();
    let (active, started) = mpsc::channel();
    let (resume, park) = mpsc::channel();
    // Cross the soft trigger to force the first sort run. Release this
    // competing grant once the run is open: Tier 1 requires free headroom.
    let mut pressure = db.memory_manager().reserve("sort_pressure", None);
    pressure.try_grow(2400 * 1024).unwrap();
    let reader_db = db.clone();
    let sort = std::thread::spawn(move || {
        let mut s = SqlSession::new(reader_db);
        let once = std::cell::Cell::new(false);
        pause_run_writes(
            move || {
                if !once.replace(true) {
                    active.send(()).unwrap();
                    park.recv().unwrap();
                }
            },
            || s.execute("SELECT n,pad FROM data ORDER BY n DESC"),
        )
        .unwrap();
        s.last_exec_stats().bytes_spilled
    });
    started.recv().unwrap();
    drop(pressure);
    assert!(db.spill_manager().active_file_count() > 0);
    let insert = |name: &str, n| {
        let mut tx = db.begin_txn();
        tx.insert(db.table_id(name).unwrap(), vec![Value::Int64(n)])
            .unwrap();
        tx.commit().unwrap()
    };
    let (admitted, ready) = mpsc::channel();
    std::thread::scope(|scope| {
        let (go, wait) = mpsc::channel();
        *db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(move || {
            admitted.send(()).unwrap();
            wait.recv().unwrap();
        }));
        let first = scope.spawn(|| insert("l", 1));
        ready.recv().unwrap();
        assert_eq!(linear.in_flight_reservations(), 1);
        let second = insert("l", 2);
        let third = insert("e", 1);
        assert_eq!(linear.applied_commit_ts(), second);
        assert_eq!(exact.applied_commit_ts(), third);
        go.send(()).unwrap();
        assert!(first.join().unwrap() > third && third > second);
    });
    resume.send(()).unwrap();
    assert!(sort.join().unwrap() > 0);
    assert_eq!(linear.materialize_rows().unwrap().len(), 2);
    assert_eq!(
        exact.materialize_rows().unwrap(),
        vec![vec![Value::Int64(1), Value::Int64(2)]]
    );
    assert_eq!(snapshot_weight_total(&old), 1);
    drop((linear, exact));
    db.drop_view("linear_v").unwrap();
    db.drop_view("exact_v").unwrap();
    assert!(db.memory_manager().used_bytes() > 0);
    drop(old);
    assert_eq!(db.memory_manager().used_bytes(), 0);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}
