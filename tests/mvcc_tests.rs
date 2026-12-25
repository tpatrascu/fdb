//! Tests for append-only in-page MVCC: Snapshot Isolation, dirty-read/non-repeatable-read
//! prevention, First-Updater-Wins write-write conflicts, same-txn in-place updates,
//! and GC horizon vacuuming.

use std::collections::BTreeMap;

use fdb::{
    ColumnDef, DataType, Database, DbConfig, Error, ExecBatch, IndexId, RowId, TableId,
    Transaction, Value,
};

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

    // Each of them needs another version, so none can be removed.
    let mut readers = Vec::new();
    let mut last_value = 0;
    for value in 1..8192 {
        let mut writer = db.begin_txn();
        match writer.update(tid, rid, &[(0, Value::Int64(value))]) {
            Ok(true) => {
                writer.commit().unwrap();
                last_value = value;
                readers.push(db.begin_txn());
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
    for (value, reader) in (1..).zip(&readers) {
        let row = reader.get(tid, rid).unwrap().unwrap();
        assert_eq!(row.values, [Value::Int64(value)]);
    }
    // Without some of the readers, there is room again.
    drop(readers.split_off(readers.len() / 2));
    let mut writer = db.begin_txn();
    assert!(writer.update(tid, rid, &[(0, Value::Int64(-1))]).unwrap());
    writer.commit().unwrap();
    drop(readers);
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

#[test]
fn a_row_can_change_any_number_of_times_during_a_query() {
    let changes = if cfg!(debug_assertions) {
        5_000
    } else {
        100_000
    };
    let dir = test_dir("many_changes");
    let config = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, config).unwrap();
    // The number of versions that fit on a leaf depends on the width of the row.
    let tables = [0, 3, 50].map(|text| {
        let columns = vec![
            ColumnDef::new("n", DataType::Int64, false),
            ColumnDef::new("text", DataType::VarChar, false),
        ];
        let table = db.create_table(format!("t{text}"), columns).unwrap();
        let row = |n| vec![Value::Int64(n), Value::VarChar(format!("{n:0>text$}"))];
        let mut txn = db.begin_txn();
        let row_id = txn.insert(table, row(0)).unwrap();
        txn.commit().unwrap();
        let mut queries = vec![(db.begin_txn(), 0)];
        for n in 1..=changes {
            let mut txn = db.begin_txn();
            let new: Vec<_> = row(n).into_iter().enumerate().collect();
            assert!(txn.update(table, row_id, &new).unwrap());
            txn.commit().unwrap();
            if n == changes / 2 {
                queries.push((db.begin_txn(), n));
            }
        }
        for (query, n) in queries {
            assert_eq!(query.get(table, row_id).unwrap().unwrap().values, row(n));
        }
        (table, row_id, row(changes))
    });
    // Three versions are left at most, on one page.
    for (table, row_id, row) in tables {
        assert_eq!(db.vacuum(table).unwrap().pages_scanned, 1);
        assert_eq!(
            db.begin_txn().get(table, row_id).unwrap().unwrap().values,
            row
        );
    }
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

struct Rng(u64);

impl Rng {
    /// xorshift64*
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n
    }
}

type Rows = BTreeMap<RowId, Vec<Value>>;

/// What `txn` finds: by reading the table, by the ID of each row that ever existed, and with an
/// index on the first column.
fn check_reader(
    txn: &Transaction<'_>,
    table: TableId,
    index: Option<IndexId>,
    all: &[RowId],
    expected: &Rows,
) {
    let mut scanned = Vec::new();
    let batches = txn.scan_arrow(table, RowId(0)..RowId(u64::MAX), None, true);
    for batch in batches.unwrap() {
        let batch = ExecBatch::new(batch.batch().clone());
        batch.append_rows(&mut scanned).unwrap();
    }
    // A leaf returns its rows in the order of their slots.
    scanned.sort_by_key(|row: &Vec<Value>| match row[0] {
        Value::UInt64(row_id) => row_id,
        ref other => panic!("{other:?}"),
    });
    let rows = expected.iter().map(|(row_id, row)| {
        let row_id = Value::UInt64(row_id.0);
        std::iter::once(row_id).chain(row.iter().cloned()).collect()
    });
    let rows: Vec<Vec<_>> = rows.collect();
    assert_eq!(scanned, rows, "scan at {}", txn.read_ts());
    for &row_id in all {
        let row = txn.get(table, row_id).unwrap().map(|row| row.values);
        assert_eq!(
            row.as_ref(),
            expected.get(&row_id),
            "{row_id:?} at {}",
            txn.read_ts()
        );
    }
    let Some(index) = index else { return };
    for key in 0..KEYS {
        let key = Value::Int64(key as i64);
        // The index can also return rows whose version does not have the key.
        let mut found = txn.index_get(index, std::slice::from_ref(&key)).unwrap();
        found.sort_unstable();
        found.dedup();
        found.retain(|row_id| {
            let row = txn.get(table, *row_id).unwrap();
            row.is_some_and(|row| row.values[0] == key)
        });
        let rows = expected.iter().filter(|(_, row)| row[0] == key);
        let rows: Vec<_> = rows.map(|(row_id, _)| *row_id).collect();
        assert_eq!(found, rows, "{key:?} at {}", txn.read_ts());
    }
}

const KEYS: u64 = 5;

/// Readers of many ages find what a model says, whatever was removed for the others.
fn compare_with_model(seed: u64) {
    let dir = test_dir(&format!("model_{seed}"));
    let config = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut db = Database::open(&dir, config.clone()).unwrap();
    let columns = vec![
        ColumnDef::new("k", DataType::Int64, false),
        ColumnDef::new("text", DataType::VarChar, false),
    ];
    let table = db.create_table("t", columns).unwrap();
    let mut committed = Rows::new();
    let mut all = Vec::new();
    let mut index = None;
    for life in 0..4 {
        let mut readers: Vec<(Transaction<'_>, Rows)> = Vec::new();
        for step in 0..400 {
            match rng.below(100) {
                0..12 if readers.len() < 12 => readers.push((db.begin_txn(), committed.clone())),
                12..22 if !readers.is_empty() => {
                    let (reader, expected) =
                        readers.swap_remove(rng.below(readers.len() as u64) as usize);
                    check_reader(&reader, table, index, &all, &expected);
                }
                22..26 => {
                    db.vacuum(table).unwrap();
                }
                26 if index.is_none() && life > 0 => {
                    index = Some(db.create_index("i", table, vec![0], false).unwrap());
                }
                _ => {
                    let mut txn = db.begin_txn();
                    let mut rows = committed.clone();
                    for _ in 0..=rng.below(3) {
                        let n = rng.below(1 << 30);
                        // Some values are too long for the page.
                        let len = match rng.below(50) {
                            0 => 9000,
                            1..6 => 300,
                            6..20 => 40,
                            _ => 5,
                        };
                        let row = vec![
                            Value::Int64(rng.below(KEYS) as i64),
                            Value::VarChar(format!("{n:0>len$}")),
                        ];
                        // A few rows change all the time.
                        let picked = rows.keys().nth(rng.below(6) as usize).copied();
                        match (picked, rng.below(20)) {
                            (Some(row_id), 0) => {
                                assert!(txn.delete(table, row_id).unwrap());
                                rows.remove(&row_id);
                            }
                            (Some(row_id), 1..) => {
                                let new: Vec<_> = row.iter().cloned().enumerate().collect();
                                assert!(txn.update(table, row_id, &new).unwrap());
                                rows.insert(row_id, row);
                            }
                            (None, _) => {
                                let row_id = txn.insert(table, row.clone()).unwrap();
                                all.push(row_id);
                                rows.insert(row_id, row);
                            }
                        }
                    }
                    if rng.below(5) == 0 {
                        txn.abort().unwrap();
                    } else {
                        txn.commit().unwrap();
                        committed = rows;
                    }
                }
            }
            if step % 100 == 99 {
                for (reader, expected) in &readers {
                    check_reader(reader, table, index, &all, expected);
                }
            }
        }
        drop(readers);
        // Without the clean end, recovery has to replay the log.
        if rng.below(2) == 0 {
            db.checkpoint().unwrap();
        }
        drop(db);
        db = Database::open(&dir, config.clone()).unwrap();
        check_reader(&db.begin_txn(), table, index, &all, &committed);
    }
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn readers_of_many_ages_agree_with_a_model() {
    std::thread::scope(|scope| {
        for thread in 0..4 {
            scope.spawn(move || (0..5).for_each(|n| compare_with_model(1 + thread * 5 + n)));
        }
    });
}
