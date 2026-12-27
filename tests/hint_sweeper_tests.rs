//! Integration tests for the Background & Quiet-Read Hint-Bit Sweeper and the
//! $O(N/64)$ all-visible fast path in `TxnManager::build_visibility`.

use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fdb::page::pax_leaf::PaxLeafRef;
use fdb::{ColumnDef, DataType, Database, DbConfig, HintSweeperConfig, RowId, Value};

fn test_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_hint_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn no_bg_config(quiet_read_stamping: bool) -> DbConfig {
    DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        avg_varlen_budget: 24,
        sync_on_commit: false,
        hint_sweeper: HintSweeperConfig {
            enabled: false,
            quiet_read_stamping,
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn vacuum_stamps_hints_without_compaction_and_enables_fast_path() {
    let dir = test_dir("vacuum_hints");
    let db = Database::open(&dir, no_bg_config(false)).unwrap();
    let tid = db
        .create_table(
            "items",
            vec![
                ColumnDef::new("k", DataType::Int64, false),
                ColumnDef::new("label", DataType::VarChar, false),
            ],
        )
        .unwrap();

    // Insert enough rows across several transactions to span multiple 8 KiB leaves.
    for batch in 0..5 {
        let mut txn = db.begin_txn();
        for i in 0..80 {
            let v = batch * 80 + i;
            txn.insert(
                tid,
                vec![Value::Int64(v), Value::VarChar(format!("item-{v:04}"))],
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }

    // Before vacuum (with bg + quiet stamping off), a scan takes the slow path on every leaf.
    let s0_before = db.stats();
    {
        let txn = db.begin_txn();
        let rows: usize = txn
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(rows, 400);
    }
    let s1 = db.stats();
    assert_eq!(
        s1.visibility_fast_path_hits,
        s0_before.visibility_fast_path_hits
    );
    assert!(s1.visibility_slow_path_scans > 0);

    // Vacuum has 0 dead slots to reclaim, yet still stamps all committed xmin hints & max_commit_ts!
    let vstats = db.vacuum(tid).unwrap();
    assert_eq!(vstats.slots_reclaimed, 0);
    assert_eq!(vstats.pages_compacted, 0);
    assert_eq!(vstats.pages_hinted, vstats.pages_scanned);
    assert_eq!(vstats.hints_stamped, 400);

    // Next scan hits the O(N/64) all-visible fast path on 100% of leaves!
    let s2_before = db.stats();
    {
        let txn = db.begin_txn();
        let rows: usize = txn
            .scan_all_arrow(tid, Some(&[0]))
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(rows, 400);
    }
    let s2_after = db.stats();
    assert_eq!(
        s2_after.visibility_fast_path_hits - s2_before.visibility_fast_path_hits,
        vstats.pages_scanned as u64
    );
    assert_eq!(
        s2_after.visibility_slow_path_scans,
        s2_before.visibility_slow_path_scans
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn quiet_read_lazily_stamps_hints_with_zero_cow_clones() {
    let dir = test_dir("quiet_read");
    let db = Database::open(&dir, no_bg_config(true)).unwrap();
    let tid = db
        .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();

    let mut txn = db.begin_txn();
    let first = txn.insert(tid, vec![Value::Int64(0)]).unwrap();
    for i in 1..300 {
        txn.insert(tid, vec![Value::Int64(i)]).unwrap();
    }
    txn.commit().unwrap();

    let reader = db.begin_txn();
    assert!(reader.get(tid, first).unwrap().is_some());
    assert_eq!(db.stats().hint_sweeper.slots_hinted, 0);
    drop(reader);

    let cow_before = db.stats().buffer_pool.cow_clones;

    // 1st scan: takes slow path and lazily stamps quiet leaves in-place after dropping page_buf.
    let leaves_count = db
        .split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
        .unwrap()
        .est_leaf_count as u64;
    assert!(leaves_count > 1);
    {
        let txn = db.begin_txn();
        let batches = txn.scan_all_arrow(tid, None).unwrap();
        let total: usize = batches.iter().map(|b| b.visible_count()).sum();
        assert_eq!(total, 300);
    }
    let after_first = db.stats();
    assert_eq!(after_first.buffer_pool.cow_clones, cow_before);
    assert_eq!(
        after_first.hint_sweeper.quiet_read_pages_hinted,
        leaves_count
    );
    assert_eq!(after_first.hint_sweeper.slots_hinted, 300);

    // 2nd scan: hits 100% O(N/64) all-visible fast path with 0 slow-path scans!
    {
        let txn = db.begin_txn();
        let total: usize = txn
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(total, 300);
    }
    let after_second = db.stats();
    assert_eq!(
        after_second.visibility_fast_path_hits - after_first.visibility_fast_path_hits,
        leaves_count
    );
    assert_eq!(
        after_second.visibility_slow_path_scans,
        after_first.visibility_slow_path_scans
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn background_sweeper_warms_hints_so_first_scan_hits_fast_path() {
    let dir = test_dir("bg_sweeper");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        sync_on_commit: false,
        hint_sweeper: HintSweeperConfig {
            enabled: true,
            quiet_read_stamping: false, // Isolate background thread from quiet-read stamping
            sweep_interval_ms: 15,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table("events", vec![ColumnDef::new("id", DataType::Int64, false)])
        .unwrap();

    for chunk in 0..4 {
        let mut txn = db.begin_txn();
        for i in 0..60 {
            txn.insert(tid, vec![Value::Int64(chunk * 60 + i)]).unwrap();
        }
        txn.commit().unwrap();
    }

    // Wait up to 2s for the background sweeper to stamp all 240 committed slots.
    let deadline = Instant::now() + Duration::from_secs(2);
    while db.hint_sweeper_stats().slots_hinted < 240 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    let hstats = db.hint_sweeper_stats();
    assert_eq!(hstats.slots_hinted, 240);
    assert!(hstats.bg_pages_hinted > 0);

    // Very first scan immediately hits the O(N/64) fast path with zero slow-path pages!
    let before = db.stats();
    {
        let txn = db.begin_txn();
        let rows: usize = txn
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(rows, 240);
    }
    let after = db.stats();
    assert!(after.visibility_fast_path_hits > before.visibility_fast_path_hits);
    assert_eq!(
        after.visibility_slow_path_scans,
        before.visibility_slow_path_scans
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn snapshot_isolation_and_concurrent_all_visible_ts_fast_path() {
    let dir = test_dir("si_concurrent_fast_path");
    let db = Database::open(&dir, no_bg_config(false)).unwrap();
    let tid = db
        .create_table("acct", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();

    // T1 commits 10 rows at commit_ts = 1.
    let mut t1 = db.begin_txn();
    for i in 0..10 {
        t1.insert(tid, vec![Value::Int64(i)]).unwrap();
    }
    t1.commit().unwrap();

    // Sweep hints so page has max_commit_ts = 1 and all 10 slots hinted.
    let sweep1 = db.sweep_hints(tid).unwrap();
    assert_eq!(sweep1.slots_hinted, 10);

    // Open an older snapshot S_old at read_ts = 1 (stays active while later commits happen).
    let s_old = db.begin_txn();

    // Meanwhile open a concurrent reader S_concurrent while S_old is active!
    // Even though S_concurrent.active_txns is non-empty (contains S_old), the page committed at
    // ts = 1 <= S_concurrent.all_visible_ts, so S_concurrent MUST still hit the fast path!
    let before_conc = db.stats();
    {
        let s_conc = db.begin_txn();
        let rows: usize = s_conc
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(rows, 10);
    }
    let after_conc = db.stats();
    assert!(after_conc.visibility_fast_path_hits > before_conc.visibility_fast_path_hits);
    assert_eq!(
        after_conc.visibility_slow_path_scans,
        before_conc.visibility_slow_path_scans
    );

    // T2 inserts 5 more rows and commits at commit_ts = 2, then sweep hints (max_commit_ts = 2).
    let mut t2 = db.begin_txn();
    for i in 10..15 {
        t2.insert(tid, vec![Value::Int64(i)]).unwrap();
    }
    t2.commit().unwrap();
    db.sweep_hints(tid).unwrap();

    // S_old (read_ts = 1) MUST NOT take fast path (max_commit_ts 2 > all_visible_ts 1)
    // and MUST STILL see exactly 10 rows (strict Snapshot Isolation!).
    let before_old = db.stats();
    let old_rows: usize = s_old
        .scan_all_arrow(tid, None)
        .unwrap()
        .iter()
        .map(|b| b.visible_count())
        .sum();
    let after_old = db.stats();
    assert_eq!(old_rows, 10);
    assert_eq!(
        after_old.visibility_fast_path_hits,
        before_old.visibility_fast_path_hits
    );
    assert!(after_old.visibility_slow_path_scans > before_old.visibility_slow_path_scans);

    // Uncommitted insert by T3 must NEVER get hinted or trigger the fast path.
    let mut t3 = db.begin_txn();
    t3.insert(tid, vec![Value::Int64(999)]).unwrap();
    let sweep_uncommitted = db.sweep_hints(tid).unwrap();
    assert_eq!(sweep_uncommitted.slots_hinted, 0);

    let before_uncommitted = db.stats();
    let s_new = db.begin_txn();
    let new_rows: usize = s_new
        .scan_all_arrow(tid, None)
        .unwrap()
        .iter()
        .map(|b| b.visible_count())
        .sum();
    let after_uncommitted = db.stats();
    assert_eq!(new_rows, 15);
    assert_eq!(
        after_uncommitted.visibility_fast_path_hits,
        before_uncommitted.visibility_fast_path_hits
    );

    drop(s_new);
    drop(s_old);
    t3.abort().unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn deletes_disable_fast_path_and_vacuum_restores_it() {
    let dir = test_dir("delete_vacuum_restore");
    let db = Database::open(&dir, no_bg_config(false)).unwrap();
    let tid = db
        .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();

    let mut rids = Vec::new();
    let mut t1 = db.begin_txn();
    for i in 0..20 {
        rids.push(t1.insert(tid, vec![Value::Int64(i)]).unwrap());
    }
    t1.commit().unwrap();
    db.sweep_hints(tid).unwrap();

    // Delete 3 rows -> active_delete_count > 0 disables the fast path.
    let mut t2 = db.begin_txn();
    for &rid in &rids[0..3] {
        assert!(t2.delete(tid, rid).unwrap());
    }
    t2.commit().unwrap();

    let before_del_scan = db.stats();
    {
        let s = db.begin_txn();
        let rows: usize = s
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(rows, 17);
    }
    let after_del_scan = db.stats();
    assert_eq!(
        after_del_scan.visibility_fast_path_hits,
        before_del_scan.visibility_fast_path_hits
    );

    // Vacuum reclaims the 3 dead slots (restoring active_delete_count = 0) and preserves hints.
    let vstats = db.vacuum(tid).unwrap();
    assert_eq!(vstats.slots_reclaimed, 3);

    let before_post_vac = db.stats();
    {
        let s = db.begin_txn();
        let rows: usize = s
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(rows, 17);
    }
    let after_post_vac = db.stats();
    assert!(after_post_vac.visibility_fast_path_hits > before_post_vac.visibility_fast_path_hits);
    assert_eq!(
        after_post_vac.visibility_slow_path_scans,
        before_post_vac.visibility_slow_path_scans
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hints_persist_across_checkpoint_and_reopen_with_valid_checksums() {
    let dir = test_dir("persist_reopen");
    let cfg = no_bg_config(false); // sync_on_commit: false to exercise WAL-before-data!

    let tid = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table("durable", vec![ColumnDef::new("x", DataType::Int64, false)])
            .unwrap();
        let mut txn = db.begin_txn();
        for i in 0..100 {
            txn.insert(tid, vec![Value::Int64(i)]).unwrap();
        }
        txn.commit().unwrap();

        let res = db.sweep_all_hints().unwrap();
        assert_eq!(res.slots_hinted, 100);

        db.checkpoint().unwrap();
        tid
    };

    // Reopen with all hint-sweeping disabled: persisted hints must let the 1st scan hit fast path!
    let reopened = Database::open(&dir, cfg).unwrap();
    let before = reopened.stats();
    {
        let txn = reopened.begin_txn();
        let rows: usize = txn
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(rows, 100);
    }
    let after = reopened.stats();
    assert!(after.visibility_fast_path_hits > before.visibility_fast_path_hits);
    assert_eq!(
        after.visibility_slow_path_scans,
        before.visibility_slow_path_scans
    );

    // Verify on-disk PAX leaf actually has max_commit_ts > 0 and all occupied slots hinted.
    let disk = fdb::storage::disk::DiskManager::open_readonly(dir.join("data.pax"), 8192).unwrap();
    let num_pages = disk.num_pages_on_disk().unwrap();
    let mut found_hinted_leaf = false;
    for pid in 2..num_pages {
        let buf = disk.read_page(fdb::PageId(pid)).unwrap();
        if let Ok(leaf) = PaxLeafRef::new(&buf)
            && leaf.occupied_count() > 0
        {
            assert!(leaf.max_commit_ts() > 0);
            assert!(leaf.all_occupied_xmin_hinted());
            found_hinted_leaf = true;
        }
    }
    assert!(found_hinted_leaf);

    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn drop_table_succeeds_cleanly_while_background_sweeper_is_active() {
    let dir = test_dir("drop_with_bg_sweeper");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        sync_on_commit: false,
        hint_sweeper: HintSweeperConfig {
            enabled: true,
            quiet_read_stamping: true,
            sweep_interval_ms: 5,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());

    for round in 0..10 {
        let name = format!("ephemeral_{round}");
        let tid = db
            .create_table(&name, vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut txn = db.begin_txn();
        for i in 0..150 {
            txn.insert(tid, vec![Value::Int64(i)]).unwrap();
        }
        txn.commit().unwrap();
        // Immediately drop while background sweeper has just been woken with queued pages!
        db.drop_table(&name).unwrap();
    }

    // Verify remaining table works and clean shutdown succeeds.
    let kept = db
        .create_table("kept", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let mut txn = db.begin_txn();
    let rid = txn.insert(kept, vec![Value::Int64(42)]).unwrap();
    txn.commit().unwrap();
    let reader = db.begin_txn();
    assert_eq!(
        reader.get(kept, rid).unwrap().unwrap().values[0],
        Value::Int64(42)
    );
    assert_eq!(
        reader
            .scan_arrow(kept, RowId(0)..RowId(u64::MAX), None, false)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum::<usize>(),
        1
    );
    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn crash_aborted_delete_xmax_cleared_by_vacuum_restores_fast_path() {
    let dir = test_dir("crash_aborted_xmax");
    let cfg = no_bg_config(false);

    let (tid, leaf_pid) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table("rows", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut t1 = db.begin_txn();
        for i in 0..10 {
            t1.insert(tid, vec![Value::Int64(i)]).unwrap();
        }
        t1.commit().unwrap();
        db.sweep_hints(tid).unwrap();
        db.checkpoint().unwrap();

        // Discover the single leaf page ID on disk.
        let disk =
            fdb::storage::disk::DiskManager::open_readonly(dir.join("data.pax"), 8192).unwrap();
        let mut leaf_pid = None;
        for pid in 2..disk.num_pages_on_disk().unwrap() {
            let buf = disk.read_page(fdb::PageId(pid)).unwrap();
            if let Ok(leaf) = PaxLeafRef::new(&buf)
                && leaf.occupied_count() == 10
            {
                leaf_pid = Some(fdb::PageId(pid));
                break;
            }
        }
        drop(db);
        (tid, leaf_pid.unwrap())
    };

    // Simulate a crash mid-transaction: append an uncommitted `MarkDeleted` WAL frame (no commit/abort).
    {
        let wal = fdb::wal::manager::WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        let (frames, _, _) = wal.read_all_frames().unwrap();
        let max_lsn = frames.iter().map(|f| f.lsn.0).max().unwrap_or(0);
        wal.set_next_lsn(fdb::Lsn(max_lsn + 1));
        let lsn = wal
            .append(
                fdb::TxnId(999),
                fdb::wal::record::WalRecord::MarkDeleted {
                    table_id: tid,
                    page_id: leaf_pid,
                    slot: 0,
                    xmax: fdb::TxnId(999),
                    old: Default::default(),
                },
            )
            .unwrap();
        wal.flush_up_to(lsn).unwrap();
    }

    // Reopen: recovery replays `MarkDeleted` and marks TxnId(999) aborted via logical undo,
    // leaving `active_delete_count == 1` on the page until vacuum runs.
    let db = Database::open(&dir, cfg).unwrap();
    let before = db.stats();
    {
        let txn = db.begin_txn();
        let rows: usize = txn
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(rows, 10);
    }
    let after_before_vac = db.stats();
    assert_eq!(
        after_before_vac.visibility_fast_path_hits,
        before.visibility_fast_path_hits
    );

    // Vacuum clears the aborted xmax (restoring active_delete_count == 0) and compacts/hints!
    let vstats = db.vacuum(tid).unwrap();
    assert_eq!(vstats.pages_compacted, 1);

    let before_post_vac = db.stats();
    {
        let txn = db.begin_txn();
        let rows: usize = txn
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.visible_count())
            .sum();
        assert_eq!(rows, 10);
    }
    let after_post_vac = db.stats();
    assert!(after_post_vac.visibility_fast_path_hits > before_post_vac.visibility_fast_path_hits);
    assert_eq!(
        after_post_vac.visibility_slow_path_scans,
        before_post_vac.visibility_slow_path_scans
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn background_sweeper_does_not_pin_overflow_pages_during_concurrent_abort() {
    use fdb::page::{PageHeader, PageType};
    use std::sync::Barrier;

    let dir = test_dir("overflow_abort");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 32,
        sync_on_commit: false,
        hint_sweeper: HintSweeperConfig {
            enabled: true,
            quiet_read_stamping: false,
            sweep_interval_ms: 1,
            max_queue_len: 64,
            batch_pages_per_tick: 32,
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let workers = 4;
    let payload = vec![0xAB; 2500];
    let mut tables = Vec::new();
    for worker in 0..workers {
        let tid = db
            .create_table(
                format!("blobs_{worker}"),
                vec![
                    ColumnDef::new("k", DataType::Int64, false),
                    ColumnDef::new("v", DataType::VarBytes, false),
                ],
            )
            .unwrap();
        db.create_index(format!("by_key_{worker}"), tid, vec![0], true)
            .unwrap();
        let mut txn = db.begin_txn();
        let rid = txn
            .insert(tid, vec![Value::Int64(0), Value::VarBytes(payload.clone())])
            .unwrap();
        txn.commit().unwrap();
        tables.push((tid, rid));
    }

    let barrier = Arc::new(Barrier::new(workers));
    let inspected_before = db.hint_sweeper_stats().pages_inspected;
    thread::scope(|scope| {
        for &(tid, _) in &tables {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            let payload = &payload;
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..100 {
                    let mut txn = db.begin_txn();
                    for key in [1, 2] {
                        txn.insert(
                            tid,
                            vec![Value::Int64(key), Value::VarBytes(payload.clone())],
                        )
                        .unwrap();
                    }
                    // Reusing the same unique keys in the next round also checks
                    // that abort reached secondary-index cleanup after reclaiming blobs.
                    txn.abort().unwrap();
                }
            });
        }
    });
    assert!(db.hint_sweeper_stats().pages_inspected > inspected_before);
    db.checkpoint().unwrap();

    // Only the committed sentinel blobs may retain overflow pages. An aborted
    // chain detached before a PagePinned error would show up as an extra page.
    let disk = fdb::storage::disk::DiskManager::open_readonly(dir.join("data.pax"), 8192).unwrap();
    let mut overflow_pages = 0;
    for raw in 2..disk.num_pages_on_disk().unwrap() {
        let pid = fdb::PageId(raw);
        let page = disk.read_page(pid).unwrap();
        if PageHeader::read_from(&page, Some(pid)).unwrap().page_type == PageType::Overflow {
            overflow_pages += 1;
        }
    }
    assert_eq!(overflow_pages, workers);
    drop(disk);
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    let reader = reopened.begin_txn();
    for (tid, rid) in tables {
        let row = reader.get(tid, rid).unwrap().unwrap();
        assert_eq!(
            row.values,
            vec![Value::Int64(0), Value::VarBytes(payload.clone())]
        );
        let rows: usize = reader
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|batch| batch.visible_count())
            .sum();
        assert_eq!(rows, 1);
    }
    drop(reader);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn explicit_sweeps_are_counted_separately_from_background_work() {
    let dir = test_dir("explicit_metrics");
    let db = Database::open(&dir, no_bg_config(false)).unwrap();
    let first = db
        .create_table("first", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let second = db
        .create_table("second", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let mut txn = db.begin_txn();
    txn.insert(first, vec![Value::Int64(1)]).unwrap();
    txn.insert(second, vec![Value::Int64(2)]).unwrap();
    txn.commit().unwrap();

    let one = db.sweep_hints(first).unwrap();
    assert_eq!(one.pages_hinted, 1);
    assert_eq!(one.slots_hinted, 1);
    let stats = db.hint_sweeper_stats();
    assert_eq!(stats.explicit_pages_hinted, 1);
    assert_eq!(stats.bg_pages_hinted, 0);
    assert_eq!(stats.pages_hinted, 1);
    let all = db.sweep_all_hints().unwrap();
    assert_eq!(all.pages_scanned, 2);
    assert_eq!(all.pages_hinted, 1);
    assert_eq!(all.slots_hinted, 1);
    let stats = db.hint_sweeper_stats();
    assert_eq!(stats.explicit_pages_hinted, 2);
    assert_eq!(stats.bg_pages_hinted, 0);
    assert_eq!(stats.quiet_read_pages_hinted, 0);
    assert_eq!(stats.vacuum_pages_hinted, 0);
    assert_eq!(stats.pages_hinted, 2);
    assert_eq!(stats.slots_hinted, 2);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn view_seeding_does_not_attempt_inline_hint_stamps() {
    use fdb::ViewRefreshMode;

    let dir = test_dir("snapshot_view_hints");
    let db = Database::open(&dir, no_bg_config(true)).unwrap();
    let left = db
        .create_table("left", vec![ColumnDef::new("k", DataType::Int64, false)])
        .unwrap();
    let right = db
        .create_table("right", vec![ColumnDef::new("k", DataType::Int64, false)])
        .unwrap();
    let mut txn = db.begin_txn();
    txn.insert(left, vec![Value::Int64(1)]).unwrap();
    txn.insert(left, vec![Value::Int64(2)]).unwrap();
    txn.insert(right, vec![Value::Int64(1)]).unwrap();
    let _timestamp = txn.commit().unwrap();
    let before = db.hint_sweeper_stats();
    assert_eq!(before.pages_inspected, 0);

    let distinct = db
        .create_materialized_view(
            "distinct_v",
            r#"SELECT DISTINCT k FROM "left""#,
            ViewRefreshMode::Sync,
        )
        .unwrap();
    assert_eq!(distinct.materialize_rows().unwrap().len(), 2);
    assert_eq!(db.hint_sweeper_stats(), before);
    let grouped = db
        .create_materialized_view(
            "grouped_v",
            r#"SELECT COUNT(*) FROM "left""#,
            ViewRefreshMode::Sync,
        )
        .unwrap();
    assert_eq!(
        grouped.materialize_rows().unwrap(),
        vec![vec![Value::Int64(2)]]
    );
    assert_eq!(db.hint_sweeper_stats(), before);
    let joined = db
        .create_materialized_view(
            "joined_v",
            r#"SELECT * FROM "left" JOIN "right" ON "left".k = "right".k"#,
            ViewRefreshMode::Sync,
        )
        .unwrap();
    assert_eq!(joined.materialize_rows().unwrap().len(), 1);
    assert_eq!(db.hint_sweeper_stats(), before);

    // Seeding still establishes the state needed for subsequent incremental commits.
    let mut txn = db.begin_txn();
    txn.insert(left, vec![Value::Int64(3)]).unwrap();
    txn.insert(right, vec![Value::Int64(3)]).unwrap();
    txn.commit().unwrap();
    assert_eq!(distinct.materialize_rows().unwrap().len(), 3);
    assert_eq!(
        grouped.materialize_rows().unwrap(),
        vec![vec![Value::Int64(3)]]
    );
    assert_eq!(joined.materialize_rows().unwrap().len(), 2);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn filtered_leaf_and_coalescer_tails_release_pages_before_stamping_and_writes() {
    for size in [17, 512] {
        let dir = test_dir(&format!("filtered_{size}"));
        let mut cfg = no_bg_config(true);
        cfg.exec.worker_threads = 1;
        cfg.exec.target_batch_size = size;
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let tid = db
            .create_table(
                "t",
                vec![
                    ColumnDef::new("k", DataType::Int64, true),
                    ColumnDef::new("v", DataType::VarChar, false),
                ],
            )
            .unwrap();
        let mut txn = db.begin_txn();
        let mut ids = Vec::new();
        for i in 0..400 {
            ids.push(
                txn.insert(
                    tid,
                    vec![
                        if i % 7 == 0 {
                            Value::Null
                        } else {
                            Value::Int64(i)
                        },
                        Value::VarChar(format!("payload longer than twelve bytes {i}")),
                    ],
                )
                .unwrap(),
            );
        }
        txn.commit().unwrap();
        let before = db.stats();
        let session = fdb::SqlSession::new(db.clone());
        let mut stream = session
            .execute_stream("SELECT v, v FROM t WHERE k >= 50")
            .unwrap();
        let retained: Vec<_> = stream.by_ref().map(Result::unwrap).collect();
        assert_eq!(stream.stats().rows_scanned, 400);
        drop(stream);
        assert!(
            db.stats().hint_sweeper.quiet_read_pages_hinted
                > before.hint_sweeper.quiet_read_pages_hinted
        );
        let mut txn = db.begin_txn();
        for &id in &ids {
            txn.delete(tid, id).unwrap();
        }
        txn.commit().unwrap();
        assert_eq!(
            db.stats().buffer_pool.cow_clones,
            before.buffer_pool.cow_clones
        );
        let mut actual = Vec::new();
        for b in &retained {
            assert_eq!(b.batch.column(0), b.batch.column(1));
            let v = b
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringViewArray>()
                .unwrap();
            actual.extend(v.iter().map(|s| s.unwrap().to_string()));
        }
        let mut expected: Vec<_> = (50..400)
            .filter(|i| i % 7 != 0)
            .map(|i| format!("payload longer than twelve bytes {i}"))
            .collect();
        expected.sort();
        actual.sort();
        assert_eq!(actual, expected);
        drop((retained, session, db));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
