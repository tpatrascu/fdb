//! Tests for append-only in-page MVCC: Snapshot Isolation, dirty-read/non-repeatable-read
//! prevention, First-Updater-Wins write-write conflicts, same-txn in-place updates,
//! and GC horizon vacuuming.

use fdb::{ColumnDef, DataType, Database, DbConfig, Error, Value};

fn test_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn snapshot_isolation_and_write_conflicts() {
    let dir = test_dir("mvcc_si");
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();
    let tid = db
        .create_table(
            "accounts",
            vec![
                ColumnDef::new("name", DataType::VarChar, false),
                ColumnDef::new("balance", DataType::Int64, false),
            ],
        )
        .unwrap();

    // Seed initial row
    let mut t0 = db.begin_txn();
    let alice = t0
        .insert(tid, vec![Value::VarChar("Alice".into()), Value::Int64(100)])
        .unwrap();
    // Same-transaction in-place update should be visible to self immediately
    assert!(t0.update(tid, alice, &[(1, Value::Int64(150))]).unwrap());
    assert_eq!(
        t0.get(tid, alice).unwrap().unwrap().values[1],
        Value::Int64(150)
    );
    t0.commit().unwrap();

    // T1 opens snapshot at balance=150
    let t1 = db.begin_txn();

    // T2 updates Alice to 200 (uncommitted)
    let mut t2 = db.begin_txn();
    assert!(t2.update(tid, alice, &[(1, Value::Int64(200))]).unwrap());

    // T1 must NOT see T2's dirty write
    assert_eq!(
        t1.get(tid, alice).unwrap().unwrap().values[1],
        Value::Int64(150)
    );

    // T3 concurrently attempting to update Alice must get WriteConflict (first-updater-wins)
    let mut t3 = db.begin_txn();
    match t3.update(tid, alice, &[(1, Value::Int64(300))]) {
        Err(Error::WriteConflict { .. }) => {}
        other => panic!("expected WriteConflict, got {other:?}"),
    }
    t3.abort().unwrap();

    // T2 commits -> T1 still sees repeatable snapshot value 150!
    t2.commit().unwrap();
    assert_eq!(
        t1.get(tid, alice).unwrap().unwrap().values[1],
        Value::Int64(150)
    );

    // Even after T2 commits, T1 trying to update Alice (modified after T1's read_ts) conflicts!
    let mut t1_mut = t1;
    match t1_mut.update(tid, alice, &[(1, Value::Int64(999))]) {
        Err(Error::WriteConflict { .. }) => {}
        other => panic!("expected WriteConflict on stale snapshot, got {other:?}"),
    }

    // Vacuum while T1 is still active must NOT reclaim the old version needed by T1!
    let v_while_active = db.vacuum(tid).unwrap();
    assert_eq!(v_while_active.slots_reclaimed, 0);
    assert_eq!(
        t1_mut.get(tid, alice).unwrap().unwrap().values[1],
        Value::Int64(150)
    );

    t1_mut.abort().unwrap();

    // Now no snapshot needs balance=150; vacuum reclaims the superseded version!
    let v_after = db.vacuum(tid).unwrap();
    assert_eq!(v_after.slots_reclaimed, 1);

    // New transaction sees 200
    let t4 = db.begin_txn();
    assert_eq!(
        t4.get(tid, alice).unwrap().unwrap().values[1],
        Value::Int64(200)
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn aborted_txn_cleans_up_immediately_and_unblocks_writers() {
    let dir = test_dir("mvcc_abort");
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();
    let tid = db
        .create_table("kv", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();

    let mut t1 = db.begin_txn();
    let r1 = t1.insert(tid, vec![Value::Int64(10)]).unwrap();
    t1.commit().unwrap();

    // T2 deletes r1 and inserts r2, then drops without committing (auto-abort!)
    let r2 = {
        let mut t2 = db.begin_txn();
        assert!(t2.delete(tid, r1).unwrap());

        t2.insert(tid, vec![Value::Int64(20)]).unwrap()
    };

    // T3 should see r1 intact, NOT see r2, and be able to update r1 with no conflict!
    let mut t3 = db.begin_txn();
    assert_eq!(
        t3.get(tid, r1).unwrap().unwrap().values[0],
        Value::Int64(10)
    );
    assert!(t3.get(tid, r2).unwrap().is_none());
    assert!(t3.update(tid, r1, &[(0, Value::Int64(99))]).unwrap());
    t3.commit().unwrap();

    let t4 = db.begin_txn();
    assert_eq!(
        t4.get(tid, r1).unwrap().unwrap().values[0],
        Value::Int64(99)
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn abort_follows_versions_moved_by_a_leaf_split() {
    let dir = test_dir("abort_split");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let mut seed = db.begin_txn();
    let mut committed: Vec<_> = (0..180)
        .map(|v| seed.insert(tid, vec![Value::Int64(v)]).unwrap())
        .collect();
    seed.commit().unwrap();
    let mut writer = db.begin_txn();
    let deleted = committed[179];
    writer.delete(tid, deleted).unwrap();
    let moved = writer.insert(tid, vec![Value::Int64(1000)]).unwrap();
    writer
        .update(tid, moved, &[(0, Value::Int64(1001))])
        .unwrap();
    let mut splitter = db.begin_txn();
    committed.extend((180..400).map(|v| splitter.insert(tid, vec![Value::Int64(v)]).unwrap()));
    splitter.commit().unwrap();
    writer.abort().unwrap();
    let reader = db.begin_txn();
    assert!(reader.get(tid, moved).unwrap().is_none());
    for (v, rid) in committed.into_iter().enumerate() {
        let row = reader.get(tid, rid).unwrap().unwrap();
        assert_eq!(row.values, vec![Value::Int64(v as i64)]);
    }
    drop(reader);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn failed_version_append_cannot_commit_a_deletion() {
    let dir = test_dir("failed_version");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let mut seed = db.begin_txn();
    let rid = seed.insert(tid, vec![Value::Int64(0)]).unwrap();
    seed.commit().unwrap();
    let oldest_snapshot = db.begin_txn();

    let mut last_value = 0;
    for value in 1..8192 {
        let mut writer = db.begin_txn();
        match writer.update(tid, rid, &[(0, Value::Int64(value))]) {
            Ok(true) => {
                writer.commit().unwrap();
                last_value = value;
            }
            Err(Error::PageVersionChainFull { .. }) => {
                assert!(matches!(writer.commit(), Err(Error::TxnNeedsAbort(_))));
                break;
            }
            result => panic!("unexpected update outcome {result:?}"),
        }
    }
    assert!(last_value < 8191, "the version chain never filled");
    let mut writer = db.begin_txn();
    assert!(matches!(
        writer.update(tid, rid, &[(0, Value::Int64(last_value + 1))]),
        Err(Error::PageVersionChainFull { .. })
    ));
    assert!(matches!(writer.commit(), Err(Error::TxnNeedsAbort(_))));
    let reader = db.begin_txn();
    assert_eq!(
        reader.get(tid, rid).unwrap().unwrap().values,
        vec![Value::Int64(last_value)]
    );
    assert_eq!(
        oldest_snapshot.get(tid, rid).unwrap().unwrap().values,
        vec![Value::Int64(0)]
    );
    drop(reader);
    drop(oldest_snapshot);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn vacuum_reclaims_versions_with_missing_transaction_statuses() {
    use fdb::page::meta::CatalogData;
    use fdb::page::pax_leaf::{NoOverflowWriter, PaxLeafMut};
    use fdb::storage::disk::DiskManager;
    use fdb::{HintSweeperConfig, PageId, RowId};
    use std::sync::Arc;

    let dir = test_dir("vacuum_missing_txn_status");
    let config = DbConfig {
        hint_sweeper: HintSweeperConfig {
            enabled: false,
            quiet_read_stamping: false,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, config.clone()).unwrap());
    let tid = db
        .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let mut writer = db.begin_txn();
    let live_rid = writer.insert(tid, vec![Value::Int64(7)]).unwrap();
    writer.commit().unwrap();
    let readonly = db.begin_owned_txn();
    let missing = readonly.txn_id();
    readonly.finish_readonly().unwrap();
    db.checkpoint().unwrap();
    drop(db);

    // Model a retained version and delete marker for a transaction without an outcome.
    // The ID has already been issued, so later snapshots cannot alias those references.
    let (disk, _) = DiskManager::open_or_create(dir.join("data.pax"), config.page_size).unwrap();
    let catalog = CatalogData::read_from(&disk.read_page(PageId::CATALOG).unwrap()).unwrap();
    let table = &catalog.tables[0];
    let orphan_rid = RowId(live_rid.0 + 1);
    let mut leaf_page = disk.read_page(table.root_page_id).unwrap();
    leaf_page.with_mut(|bytes| {
        let mut leaf = PaxLeafMut::open(bytes).unwrap();
        leaf.mark_deleted(0, missing);
        leaf.insert_row(
            &table.schema,
            orphan_rid,
            missing,
            &[Value::Int64(9)],
            &mut NoOverflowWriter,
        )
        .unwrap();
    });
    disk.write_page(table.root_page_id, &mut leaf_page).unwrap();
    disk.sync().unwrap();
    drop(disk);

    let db = Database::open(&dir, config.clone()).unwrap();
    {
        let reader = db.begin_txn();
        assert!(reader.txn_id() > missing);
        assert!(reader.get(tid, live_rid).unwrap().is_some());
        assert!(reader.get(tid, orphan_rid).unwrap().is_none());
    }
    let vacuum = db.vacuum(tid).unwrap();
    assert_eq!(vacuum.slots_reclaimed, 1);
    assert_eq!(vacuum.pages_compacted, 1);
    db.checkpoint().unwrap();
    drop(db);

    let db = Database::open(&dir, config).unwrap();
    let reader = db.begin_txn();
    let fast_path_hits = db.stats().visibility_fast_path_hits;
    let batches = reader.scan_all_arrow(tid, None).unwrap();
    assert_eq!(batches.iter().map(|b| b.visible_count()).sum::<usize>(), 1);
    assert_eq!(db.stats().visibility_fast_path_hits, fast_path_hits + 1);
    assert!(reader.get(tid, live_rid).unwrap().is_some());
    assert!(reader.get(tid, orphan_rid).unwrap().is_none());
    drop(reader);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Undoing goes page by page. Rows of another transaction on the same pages stay, and nothing is
/// left for a vacuum, neither in the table nor in its indexes, which queries would not show.
#[test]
fn aborting_many_rows_leaves_nothing_behind() {
    const ROWS: i64 = 6_000;
    let dir = test_dir("mvcc_abort_many");
    let config = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, config.clone()).unwrap();
    let columns = vec![
        ColumnDef::new("k", DataType::Int64, false),
        ColumnDef::new("s", DataType::VarChar, false),
    ];
    let tid = db.create_table("t", columns).unwrap();
    db.create_index("t_k", tid, vec![0], false).unwrap();
    db.create_index("t_s", tid, vec![1, 0], false).unwrap();
    // The second index is not filled in the order of the rows.
    let row = |i: i64, name: &str| {
        let k = i * 7_919 % ROWS;
        vec![Value::Int64(k), Value::VarChar(format!("{name} {k}"))]
    };
    let mut first = db.begin_txn();
    let old: Vec<_> = (0..ROWS)
        .map(|i| first.insert(tid, row(i, "old")).unwrap())
        .collect();
    first.commit().unwrap();

    let mut other = db.begin_txn();
    let mut aborted = db.begin_txn();
    let mut kept = Vec::new();
    for i in 0..ROWS {
        aborted.insert(tid, row(i, "aborted")).unwrap();
        if i % 3 == 0 {
            kept.push(other.insert(tid, row(i, "other")).unwrap());
        }
        if i % 2 == 0 {
            assert!(aborted.delete(tid, old[i as usize]).unwrap());
        }
    }
    aborted.abort().unwrap();
    other.commit().unwrap();

    let check = |db: &Database| {
        let txn = db.begin_txn();
        for (i, id) in old.iter().enumerate() {
            let found = txn.get(tid, *id).unwrap().unwrap();
            assert_eq!(found.values, row(i as i64, "old"));
        }
        for (i, id) in kept.iter().enumerate() {
            let found = txn.get(tid, *id).unwrap().unwrap();
            assert_eq!(found.values, row(i as i64 * 3, "other"));
        }
        txn.commit().unwrap();
    };
    check(&db);
    let stats = db.vacuum(tid).unwrap();
    assert_eq!(stats.slots_reclaimed, 0, "{stats:?}");
    assert_eq!(stats.index_entries_reclaimed, 0, "{stats:?}");

    drop(db);
    let db = Database::open(&dir, config).unwrap();
    check(&db);
    let stats = db.vacuum(tid).unwrap();
    assert_eq!(
        (stats.slots_reclaimed, stats.index_entries_reclaimed),
        (0, 0)
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
