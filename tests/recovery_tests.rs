//! Crash recovery and checkpointing tests:
//! - Crash without checkpoint -> committed writes survive, uncommitted writes undone
//! - Crash after B+ tree leaf splits, compactions, overflow pages, and ALTER TABLE ADD COLUMN
//! - Torn/corrupted WAL tail bytes handled gracefully without losing prior committed txns
//! - Checkpoint + WAL truncation + post-checkpoint writes + crash recovery

use std::fs::OpenOptions;
use std::io::Write;

use fdb::wal::{manager::WalManager, record::WalRecord};
use fdb::{ColumnDef, DataType, Database, DbConfig, PageId, RowId, Value};

fn test_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn crash_recovery_redo_committed_and_undo_uncommitted_with_splits() {
    let dir = test_dir("recovery_basic");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 32,
        avg_varlen_budget: 24,
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, committed_rids, deleted_rid) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "ledger",
                vec![
                    ColumnDef::new("seq", DataType::Int64, false),
                    ColumnDef::new("memo", DataType::VarChar, false),
                ],
            )
            .unwrap();

        // Insert 500 rows across multiple committed txns (triggers multiple leaf splits!)
        let mut rids = Vec::new();
        for batch in 0..10 {
            let mut txn = db.begin_txn();
            for i in 0..50 {
                let seq = (batch * 50 + i) as i64;
                let rid = txn
                    .insert(
                        tid,
                        vec![
                            Value::Int64(seq),
                            Value::VarChar(format!("committed-ledger-entry-number-{seq:05}")),
                        ],
                    )
                    .unwrap();
                rids.push(rid);
            }
            txn.commit().unwrap();
        }

        // Update row 0 and delete row 1 in a committed txn
        {
            let mut txn = db.begin_txn();
            txn.update(tid, rids[0], &[(0, Value::Int64(999_999))])
                .unwrap();
            txn.delete(tid, rids[1]).unwrap();
            txn.commit().unwrap();
        }

        // Simulate a crash with an UNCOMMITTED transaction that wrote WAL records:
        // we deliberately leak `txn` via `std::mem::forget` so its Drop doesn't abort it!
        {
            let mut crashed_txn = db.begin_txn();
            crashed_txn
                .insert(
                    tid,
                    vec![Value::Int64(-1), Value::VarChar("uncommitted-ghost".into())],
                )
                .unwrap();
            crashed_txn.delete(tid, rids[2]).unwrap();
            // Flush WAL by committing a separate tiny txn on another handle? No, force flush via
            // leaking crashed_txn before another commit flushes WAL to disk!
            std::mem::forget(crashed_txn);

            let mut flusher = db.begin_txn();
            flusher
                .insert(
                    tid,
                    vec![
                        Value::Int64(500),
                        Value::VarChar("flusher-committed".into()),
                    ],
                )
                .unwrap();
            flusher.commit().unwrap();
        }

        // Drop DB WITHOUT calling checkpoint -> simulates sudden crash!
        let deleted_rid = rids[1];
        (tid, rids, deleted_rid)
    };

    // Append corrupted/torn bytes to the tail of wal.log to simulate mid-write power loss
    {
        let mut wal_file = OpenOptions::new()
            .append(true)
            .open(dir.join("wal.log"))
            .unwrap();
        wal_file
            .write_all(&[0x32, 0x4C, 0x41, 0x57, 0xDE, 0xAD, 0xBE, 0xEF, 0x01])
            .unwrap();
        wal_file.sync_data().unwrap();
    }

    // Reopen and verify full crash recovery!
    let db2 = Database::open(&dir, cfg.clone()).unwrap();
    let rec = db2.last_recovery().expect("recovery must have run");
    assert!(
        rec.truncated_corrupt_tail,
        "torn WAL tail should be detected & truncated"
    );
    assert_eq!(
        rec.undone_txns, 1,
        "leaked uncommitted txn should be undone"
    );

    let txn = db2.begin_txn();
    assert_eq!(
        txn.get(tid, committed_rids[0]).unwrap().unwrap().values[0],
        Value::Int64(999_999)
    );
    assert!(txn.get(tid, deleted_rid).unwrap().is_none());
    // Row 2 was deleted by the crashed uncommitted txn -> MUST be restored!
    assert_eq!(
        txn.get(tid, committed_rids[2]).unwrap().unwrap().values[0],
        Value::Int64(2)
    );

    // Total visible rows: 500 - 1 (deleted) + 1 (flusher) = 500 (uncommitted ghost excluded!)
    let total: usize = txn
        .scan_all_arrow(tid, Some(&[0]))
        .unwrap()
        .iter()
        .map(|b| b.visible_count())
        .sum();
    assert_eq!(total, 500);
    drop(txn);

    // Verify new inserts after recovery allocate non-colliding RowIds cleanly
    {
        let mut txn = db2.begin_txn();
        let new_rid = txn
            .insert(
                tid,
                vec![Value::Int64(1000), Value::VarChar("post-recovery".into())],
            )
            .unwrap();
        assert!(new_rid > *committed_rids.last().unwrap());
        txn.commit().unwrap();
    }

    // Now test checkpoint + WAL truncation + subsequent writes + reopen!
    db2.checkpoint().unwrap();
    let wal_len_after_ck = std::fs::metadata(dir.join("wal.log")).unwrap().len();
    assert!(
        wal_len_after_ck < 64 * 1024,
        "WAL should be truncated on checkpoint"
    );

    let post_ck_rid = {
        let mut txn = db2.begin_txn();
        let rid = txn
            .insert(
                tid,
                vec![
                    Value::Int64(2000),
                    Value::VarChar("after-checkpoint".into()),
                ],
            )
            .unwrap();
        txn.commit().unwrap();
        rid
    };
    drop(db2);

    let db3 = Database::open(&dir, cfg).unwrap();
    let txn = db3.begin_txn();
    assert_eq!(
        txn.get(tid, post_ck_rid).unwrap().unwrap().values[0],
        Value::Int64(2000)
    );
    let total3: usize = txn
        .scan_arrow(tid, RowId(0)..RowId(u64::MAX), Some(&[0]), false)
        .unwrap()
        .iter()
        .map(|b| b.visible_count())
        .sum();
    assert_eq!(total3, 502);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn writable_database_is_exclusive_until_the_handle_closes() {
    let dir = test_dir("exclusive_open");
    let cfg = DbConfig::default();
    let db = Database::open(&dir, cfg.clone()).unwrap();
    assert!(Database::open(&dir, cfg.clone()).is_err());
    let tid = db
        .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let mut writer = db.begin_txn();
    let rid = writer.insert(tid, vec![Value::Int64(25)]).unwrap();
    writer.commit().unwrap();
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    let reader = reopened.begin_txn();
    assert_eq!(
        reader.get(tid, rid).unwrap().unwrap().values,
        vec![Value::Int64(25)]
    );
    drop(reader);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

/// N1: reopening a database must not fail just because the host process happens to be spawning
/// subprocesses.
///
/// `flock` belongs to the open file description, and `fork` duplicates that description into the
/// child, which holds a copy of `fdb.lock` until `exec` closes it. A `Database::open` landing in
/// that window used to see the *previous* handle's lock still held and fail with `WouldBlock`
/// even though no other handle existed. This is reproducible in well under a second: without the
/// bounded retry in `private_fs::lock_exclusive`, 351 of 400 cycles failed.
#[test]
fn reopen_survives_concurrent_subprocess_spawning_in_the_host() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = test_dir("open_vs_fork");
    let cfg = DbConfig::default();
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        // The directory for spill files has a lock of its own, once it exists.
        fdb::exec::spill::SpillManager::open_for_database(&dir, None, None)
            .unwrap()
            .create_temp_pax_file(1)
            .unwrap();
        assert!(dir.join("tmp_spill").is_dir());
    }

    let stop = Arc::new(AtomicBool::new(false));
    let spawner = {
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                // Any subprocess will do; the test suite itself spawns `pax-inspect` like this.
                let _ = std::process::Command::new("/bin/true").output();
            }
        })
    };

    let mut failures = Vec::new();
    for i in 0..60 {
        match Database::open(&dir, cfg.clone()) {
            Ok(db) => drop(db),
            Err(err) => failures.push(format!("cycle {i}: {err:?}")),
        }
    }
    stop.store(true, Ordering::Relaxed);
    spawner.join().unwrap();

    assert!(
        failures.is_empty(),
        "reopen raced with concurrent subprocess spawning: {failures:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn checkpoint_wal_can_restore_the_meta_page() {
    use std::os::unix::fs::FileExt;

    let dir = test_dir("checkpoint_meta");
    let cfg = DbConfig {
        page_size: 8192,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let data = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("data.pax"))
        .unwrap();
    let mut old_meta = vec![0; cfg.page_size];
    data.read_exact_at(&mut old_meta, 0).unwrap();
    let tid = db
        .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let mut writer = db.begin_txn();
    let rid = writer.insert(tid, vec![Value::Int64(48)]).unwrap();
    let committed = writer.commit().unwrap();
    db.checkpoint().unwrap();
    let mut new_meta = vec![0; cfg.page_size];
    data.read_exact_at(&mut new_meta, 0).unwrap();
    assert_ne!(old_meta, new_meta);
    drop(db);

    // Represent a crash after the WAL rename and before the data-file meta write.
    data.write_all_at(&old_meta, 0).unwrap();
    data.sync_all().unwrap();
    let reopened = Database::open(&dir, cfg).unwrap();
    let reader = reopened.begin_txn();
    assert_eq!(reader.read_ts(), committed);
    assert_eq!(
        reader.get(tid, rid).unwrap().unwrap().values,
        vec![Value::Int64(48)]
    );
    let mut restored = vec![0; new_meta.len()];
    data.read_exact_at(&mut restored, 0).unwrap();
    assert_eq!(restored, new_meta);
    drop(reader);
    drop(reopened);
    drop(data);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_database_id_survives_a_checkpoint_a_reopen_and_a_lost_meta_page() {
    use std::os::unix::fs::FileExt;

    let cfg = DbConfig {
        page_size: 8192,
        ..Default::default()
    };
    let dir = test_dir("database_id");
    let other_dir = test_dir("database_id_other");
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let id = db.database_id();
    let other = Database::open(&other_dir, cfg.clone()).unwrap();
    assert_ne!(other.database_id(), id);
    drop(other);
    db.create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    db.checkpoint().unwrap();
    assert_eq!(db.database_id(), id);
    drop(db);
    let db = Database::open(&dir, cfg.clone()).unwrap();
    assert_eq!(db.database_id(), id);
    db.checkpoint().unwrap();
    drop(db);

    // The crash tore the meta page. Its bytes with the ID exist only in the WAL.
    let data = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("data.pax"))
        .unwrap();
    let mut meta = vec![0; cfg.page_size];
    data.read_exact_at(&mut meta, 0).unwrap();
    assert_eq!(meta[112..128], id.0);
    data.write_all_at(&[0; 16], 112).unwrap();
    let db = Database::open(&dir, cfg.clone()).unwrap();
    assert_eq!(db.database_id(), id);
    assert!(db.table_id("t").is_ok());
    drop(db);
    let mut restored = vec![0; cfg.page_size];
    data.read_exact_at(&mut restored, 0).unwrap();
    assert_eq!(restored, meta);

    // An intact page without an ID is from an earlier build.
    let old_build = fdb::page::meta::MetaPageData::new(cfg.page_size, fdb::DatabaseId([0; 16]));
    let mut page = fdb::page::PageBuf::new(cfg.page_size);
    page.with_mut(|bytes| old_build.write_to(bytes));
    let err = fdb::page::meta::MetaPageData::read_from(&page).unwrap_err();
    assert!(err.to_string().contains("no ID"), "{err}");
    std::fs::remove_dir_all(dir).unwrap();
    std::fs::remove_dir_all(other_dir).unwrap();
}

/// Change the stored catalog of a closed database that was just checkpointed.
fn edit_catalog(dir: &std::path::Path, edit: impl FnOnce(&mut fdb::page::meta::CatalogData)) {
    let path = dir.join("data.pax");
    let (disk, _) = fdb::storage::disk::DiskManager::open_or_create(path, 8192).unwrap();
    let mut page = disk.read_page(PageId::CATALOG).unwrap();
    let mut catalog = fdb::page::meta::CatalogData::read_from(&page).unwrap();
    edit(&mut catalog);
    page.with_mut(|bytes| catalog.write_to(bytes)).unwrap();
    disk.write_page(PageId::CATALOG, &mut page).unwrap();
}

/// The state of a database that copies two tables of another one.
fn add_subscription(catalog: &mut fdb::page::meta::CatalogData) {
    use fdb::ingest::{
        RelationId, RelationMapping, ReplicationScope, SubscriptionEntry, SubscriptionState,
    };
    use fdb::{DatabaseId, SubscriptionId, TableId};

    let relations = catalog.tables[..2]
        .iter_mut()
        .enumerate()
        .map(|(i, table)| {
            table.owner = Some(SubscriptionId(4));
            RelationMapping {
                source: RelationId::Table(TableId(i as u32 + 1)),
                source_version: 1,
                local_table: table.schema.table_id,
            }
        })
        .collect();
    catalog.subscriptions = vec![SubscriptionEntry {
        id: SubscriptionId(4),
        name: "sub".into(),
        scope: ReplicationScope::AllTables,
        name_prefix: String::new(),
        source_id: DatabaseId([0xab; 16]),
        upstream_ids: vec![DatabaseId([0xcd; 16])],
        slot_name: "sub_slot".into(),
        slot_generation: 5,
        state: SubscriptionState::Active,
        ddl_applied_ts: 6,
        relations,
    }];
    catalog.next_subscription_id = 5;
}

fn database_with_subscription(name: &str) -> (std::path::PathBuf, DbConfig) {
    let dir = test_dir(name);
    let cfg = DbConfig {
        page_size: 8192,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    for table in ["a", "b", "own"] {
        db.create_table(table, vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
    }
    db.checkpoint().unwrap();
    drop(db);
    edit_catalog(&dir, add_subscription);
    (dir, cfg)
}

#[test]
fn owners_and_subscriptions_survive_every_catalog_change() {
    let (dir, cfg) = database_with_subscription("subscription_catalog");
    let stored = |dir: &std::path::Path| {
        let disk =
            fdb::storage::disk::DiskManager::open_readonly(dir.join("data.pax"), 8192).unwrap();
        let page = disk.read_page(PageId::CATALOG).unwrap();
        fdb::page::meta::CatalogData::read_from(&page).unwrap()
    };
    let before = stored(&dir).subscriptions;
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let a = db.table_id("a").unwrap();
    let own = db.table_id("own").unwrap();
    let column = || ColumnDef::new("w", DataType::Int64, true);
    let read_only = [
        db.alter_table_add_column(a, column()).map(|_| ()),
        db.rename_table(a, "renamed".into()),
        db.truncate_table("b"),
        db.drop_table("b"),
        db.create_index("i", a, vec![0], true).map(|_| ()),
    ];
    for result in read_only {
        assert!(
            matches!(&result, Err(fdb::Error::ReplicatedTableReadOnly { subscription, .. })
                if subscription == "sub"),
            "{result:?}"
        );
    }
    db.create_index("i", a, vec![0], false).unwrap();
    db.alter_table_add_column(own, column()).unwrap();
    db.rename_table(own, "renamed".into()).unwrap();
    db.truncate_table("renamed").unwrap();
    drop(db);
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.checkpoint().unwrap();
    drop(db);
    let catalog = stored(&dir);
    assert_eq!(catalog.subscriptions, before);
    let owners: Vec<_> = catalog.tables.iter().map(|t| t.owner).collect();
    let owner = Some(fdb::SubscriptionId(4));
    assert_eq!(owners, [owner, owner, None]);

    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .arg(&dir)
        .arg("summary")
        .output()
        .unwrap();
    let out = String::from_utf8(out.stdout).unwrap();
    for expected in [
        "Database ID      : ",
        "Subscriptions    : 1",
        "Subscription 'sub' (id=4, Active, source=abababababababababababababababab, \
         slot='sub_slot' generation 5",
        "Upstream database cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd",
        "owner=subscription 4",
    ] {
        assert!(out.contains(expected), "{expected} in:\n{out}");
    }
    run_pax_inspect_verify(&dir);

    // The ID is never used again.
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.drop_table("renamed").unwrap();
    let slot = db.drop_subscription("sub", fdb::OnDrop::Keep).unwrap();
    assert_eq!(slot.unwrap().slot_name, "sub_slot");
    drop(db);
    let db = Database::open(&dir, cfg).unwrap();
    db.create_table("c", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    db.checkpoint().unwrap();
    drop(db);
    let catalog = stored(&dir);
    assert_eq!(catalog.subscriptions, []);
    assert!(catalog.tables.iter().all(|t| t.owner.is_none()));
    assert_eq!(catalog.tables.len(), 3);
    assert_eq!(catalog.next_subscription_id, 5);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_damaged_subscription_in_the_catalog_is_refused_on_open() {
    use fdb::page::meta::CatalogData;
    use fdb::{SubscriptionId, TableId};

    let (dir, cfg) = database_with_subscription("subscription_damage");
    type Damage = fn(&mut CatalogData);
    let cases: [(&str, Damage); 9] = [
        ("ID beyond the next one", |c| c.next_subscription_id = 4),
        ("ID 0", |c| c.subscriptions[0].id = SubscriptionId(0)),
        ("repeated name", |c| {
            let mut copy = c.subscriptions[0].clone();
            copy.id = SubscriptionId(5);
            copy.relations.clear();
            c.next_subscription_id = 6;
            c.subscriptions.push(copy);
        }),
        ("table without its owner", |c| c.tables[0].owner = None),
        ("table with an unknown owner", |c| {
            c.tables[2].owner = Some(SubscriptionId(9))
        }),
        ("table that is not a copy", |c| {
            c.tables[2].owner = Some(SubscriptionId(4))
        }),
        ("unknown table", |c| {
            c.subscriptions[0].relations[1].local_table = TableId(99)
        }),
        ("two copies in one table", |c| {
            let relations = &mut c.subscriptions[0].relations;
            relations[1].local_table = relations[0].local_table;
        }),
        ("no name", |c| c.subscriptions[0].name.clear()),
    ];
    let path = dir.join("data.pax");
    let intact = std::fs::read(&path).unwrap();
    for (what, damage) in cases {
        edit_catalog(&dir, damage);
        assert!(Database::open(&dir, cfg.clone()).is_err(), "{what}");
        std::fs::write(&path, &intact).unwrap();
        Database::open(&dir, cfg.clone()).unwrap();
        std::fs::write(&path, &intact).unwrap();
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn recovering_at_the_split_frame_restores_the_new_root_and_existing_rows() {
    use fdb::wal::record::{WalRecord, decode_wal_frame};

    let dir = test_dir("split_root");
    let cfg = DbConfig {
        page_size: 8192,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let tid = db
        .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let mut seed = db.begin_txn();
    let committed: Vec<_> = (0..180)
        .map(|v| seed.insert(tid, vec![Value::Int64(v)]).unwrap())
        .collect();
    seed.commit().unwrap();
    db.checkpoint().unwrap();

    let mut writer = db.begin_txn();
    for v in 180..260 {
        writer.insert(tid, vec![Value::Int64(v)]).unwrap();
    }
    writer.commit().unwrap();
    drop(db);

    let wal = dir.join("wal.log");
    let log = std::fs::read(&wal).unwrap();
    let mut offset = 0;
    let split_end = loop {
        let (frame, next) = decode_wal_frame(&log, offset)
            .unwrap()
            .expect("expected root split");
        if let WalRecord::TreeSplit {
            new_root, pages, ..
        } = frame.record
            && !new_root.is_none()
        {
            assert!(pages.iter().any(|(id, _)| *id == new_root));
            break next;
        }
        offset = next;
    };
    // Retain the complete split frame and simulate loss of later writes.
    OpenOptions::new()
        .write(true)
        .open(&wal)
        .unwrap()
        .set_len(split_end as u64)
        .unwrap();
    let reopened = Database::open(&dir, cfg).unwrap();
    let reader = reopened.begin_txn();
    for (v, rid) in committed.into_iter().enumerate() {
        assert_eq!(
            reader.get(tid, rid).unwrap().unwrap().values,
            vec![Value::Int64(v as i64)]
        );
    }
    assert!(reader.get(tid, RowId(181)).unwrap().is_none());
    drop(reader);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn redo_of_a_fixed_column_update_needs_no_additional_varlen_space() {
    use fdb::page::pax_leaf::PaxLayout;
    use fdb::page::varlen::overflow_threshold;

    let dir = test_dir("redo_columns");
    let cfg = DbConfig {
        page_size: 8192,
        avg_varlen_budget: 128,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let tid = db
        .create_table(
            "items",
            vec![
                ColumnDef::new("name", DataType::VarChar, false),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        )
        .unwrap();
    let layout = PaxLayout::compute(
        cfg.page_size,
        &db.table_schema(tid).unwrap(),
        cfg.avg_varlen_budget,
    )
    .unwrap();
    let len = overflow_threshold(cfg.page_size);
    let count = (cfg.page_size - layout.heap_lower) / len;
    assert!((1..layout.slot_capacity).contains(&count));
    let payload = Value::VarChar("x".repeat(len));
    let mut writer = db.begin_txn();
    let mut rid = RowId(0);
    for _ in 0..count {
        rid = writer
            .insert(tid, vec![payload.clone(), Value::Int64(0)])
            .unwrap();
    }
    writer.update(tid, rid, &[(1, Value::Int64(81))]).unwrap();
    writer.commit().unwrap();
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    let reader = reopened.begin_txn();
    assert_eq!(
        reader.get(tid, rid).unwrap().unwrap().values,
        vec![payload, Value::Int64(81)]
    );
    drop(reader);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn crash_after_durable_drop_recovers_catalog_before_pages_are_reclaimed() {
    let dir = test_dir("drop_recovery_before_reclamation");
    let cfg = DbConfig {
        page_size: 8192,
        ..DbConfig::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let schema = vec![ColumnDef::new("amount", DataType::Int64, false)];
    let kept = db.create_table("kept", schema.clone()).unwrap();
    db.checkpoint().unwrap();
    let dropped = db.create_table("dropped", schema.clone()).unwrap();

    let mut txn = db.begin_txn();
    let kept_row = txn.insert(kept, vec![Value::Int64(8)]).unwrap();
    let dropped_row = txn.insert(dropped, vec![Value::Int64(9)]).unwrap();
    txn.commit().unwrap();

    // Simulate the crash point after the DROP WAL is durable but before a free
    // page or the new catalog reaches the data file.
    let before_drop = std::fs::read(dir.join("data.pax")).unwrap();
    let allocated = db.stats().total_pages_allocated;
    db.drop_table("dropped").unwrap();
    drop(db);

    // A torn final frame must leave the table and committed row intact.
    let torn_dir = test_dir("drop_recovery_torn_record");
    std::fs::create_dir(&torn_dir).unwrap();
    let mut wal = std::fs::read(dir.join("wal.log")).unwrap();
    wal.pop().unwrap();
    std::fs::write(torn_dir.join("data.pax"), &before_drop).unwrap();
    std::fs::write(torn_dir.join("wal.log"), wal).unwrap();
    let torn = Database::open(&torn_dir, cfg.clone()).unwrap();
    assert!(torn.last_recovery().unwrap().truncated_corrupt_tail);
    assert_eq!(torn.table_id("dropped").unwrap(), dropped);
    let reader = torn.begin_txn();
    assert_eq!(
        reader.get(dropped, dropped_row).unwrap().unwrap().values,
        vec![Value::Int64(9)]
    );
    reader.abort().unwrap();
    drop(torn);
    std::fs::remove_dir_all(torn_dir).unwrap();

    // A durable DROP must recover even if the catalog and a retired page
    // both contain partial writes rather than the old checksummed pages.
    let mut torn_data = before_drop;
    torn_data[cfg.page_size] ^= 0x80;
    let original_len = torn_data.len();
    torn_data.resize(allocated as usize * cfg.page_size, 0);
    torn_data[original_len..original_len + 64].fill(0xff);
    std::fs::write(dir.join("data.pax"), torn_data).unwrap();

    let reopened = Database::open(&dir, cfg.clone()).unwrap();
    assert!(!reopened.table_exists("dropped"));
    let replacement = reopened.create_table("replacement", schema).unwrap();
    assert!(replacement.0 > dropped.0);
    assert_eq!(reopened.stats().total_pages_allocated, allocated);

    let mut txn = reopened.begin_txn();
    let replacement_row = txn.insert(replacement, vec![Value::Int64(17)]).unwrap();
    txn.commit().unwrap();
    drop(reopened);

    let reopened = Database::open(&dir, cfg).unwrap();
    let reader = reopened.begin_txn();
    assert_eq!(
        reader.get(kept, kept_row).unwrap().unwrap().values,
        vec![Value::Int64(8)]
    );
    assert_eq!(
        reader
            .get(replacement, replacement_row)
            .unwrap()
            .unwrap()
            .values,
        vec![Value::Int64(17)]
    );
    reader.abort().unwrap();
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn recovery_preserves_checkpointed_free_pages_after_head_reuse() {
    let dir = test_dir("drop_checkpointed_free_pages");
    let cfg = DbConfig {
        page_size: 8192,
        ..DbConfig::default()
    };
    let schema = vec![ColumnDef::new("memo", DataType::VarChar, false)];
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let dropped = db.create_table("old", schema.clone()).unwrap();
    let mut txn = db.begin_txn();
    txn.insert(dropped, vec![Value::VarChar("x".repeat(cfg.page_size * 2))])
        .unwrap();
    txn.commit().unwrap();
    let allocated = db.stats().total_pages_allocated;
    assert_eq!(allocated, 6, "root and three overflow pages");
    db.drop_table("old").unwrap();
    db.checkpoint().unwrap();

    // The new root consumes the checkpoint's free-list head. Recovery must
    // preserve that root and the three remaining free pages behind it.
    let kept = db.create_table("kept", schema.clone()).unwrap();
    let mut txn = db.begin_txn();
    let rid = txn
        .insert(kept, vec![Value::VarChar("kept".into())])
        .unwrap();
    txn.commit().unwrap();
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    for name in ["first", "second", "third"] {
        reopened.create_table(name, schema.clone()).unwrap();
    }
    assert_eq!(reopened.stats().total_pages_allocated, allocated);
    let reader = reopened.begin_txn();
    assert_eq!(
        reader.get(kept, rid).unwrap().unwrap().values,
        vec![Value::VarChar("kept".into())]
    );
    reader.abort().unwrap();
    reopened.checkpoint().unwrap();
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn interrupted_free_list_relink_replays_from_wal() {
    let dir = test_dir("interrupted_free_list_relink");
    let cfg = DbConfig {
        page_size: 8192,
        ..DbConfig::default()
    };
    let schema = vec![ColumnDef::new("x", DataType::Int64, false)];
    let db = Database::open(&dir, cfg.clone()).unwrap();
    for name in ["a", "b", "c"] {
        db.create_table(name, schema.clone()).unwrap();
    }
    let allocated = db.stats().total_pages_allocated;
    assert_eq!(allocated, 5);
    // This leaves the checkpointed list in ascending page order. Reusing the
    // head forces recovery to relink the remaining pages in its canonical order.
    for name in ["c", "b", "a"] {
        db.drop_table(name).unwrap();
    }
    db.checkpoint().unwrap();
    let kept = db.create_table("kept", schema.clone()).unwrap();
    let mut txn = db.begin_txn();
    let row = txn.insert(kept, vec![Value::Int64(17)]).unwrap();
    txn.commit().unwrap();
    drop(db);

    let recovered = Database::open(&dir, cfg.clone()).unwrap();
    let repair_next_lsn = recovered.last_recovery().unwrap().next_lsn;
    assert_eq!(repair_next_lsn.0, recovered.stats().current_lsn.0 + 1);
    drop(recovered);

    // Keep the repair WAL intact and tear a checkpointed Free page at its next link.
    let path = dir.join("data.pax");
    let mut data = std::fs::read(&path).unwrap();
    let link = 3 * cfg.page_size + fdb::page::PAGE_HEADER_SIZE;
    data[link] ^= 0x80;
    std::fs::write(&path, data).unwrap();

    let recovered = Database::open(&dir, cfg).unwrap();
    assert_eq!(recovered.last_recovery().unwrap().next_lsn, repair_next_lsn);
    let (frames, torn_tail) =
        fdb::wal::manager::WalManager::inspect_file(dir.join("wal.log")).unwrap();
    assert!(torn_tail.is_none());
    assert!(frames.iter().any(|frame| matches!(
        &frame.record,
        fdb::wal::record::WalRecord::FreePages { pages,.. } if pages.contains(&fdb::PageId(3))
    )));
    for name in ["reused_first", "reused_second"] {
        recovered.create_table(name, schema.clone()).unwrap();
    }
    assert_eq!(recovered.stats().total_pages_allocated, allocated);
    let txn = recovered.begin_txn();
    assert_eq!(
        txn.get(kept, row).unwrap().unwrap().values,
        vec![Value::Int64(17)]
    );
    txn.abort().unwrap();
    recovered.checkpoint().unwrap();
    drop(recovered);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F6: an index build interrupted before its catalog image must publish no index and must
/// leave none of its pages allocated. Cut the WAL at three valid build boundaries (root
/// initialization, the first split, and the last frame before publication) and require each
/// reopen to reclaim everything the build allocated.
#[test]
fn interrupted_index_build_publishes_nothing_and_reclaims_every_page() {
    use fdb::wal::record::{WalRecord, WalRecordType, decode_wal_frame};

    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 32,
        sync_on_commit: true,
        ..Default::default()
    };

    // Build once to learn where the build's frames sit in the log, then replay the same
    // history against copies of the pre-build database truncated at each boundary.
    let source = test_dir("interrupted_build_src");
    {
        let db = Database::open(&source, cfg.clone()).unwrap();
        let tid = db
            .create_table("wide", vec![ColumnDef::new("k", DataType::VarChar, false)])
            .unwrap();
        let mut txn = db.begin_txn();
        for i in 0..500i64 {
            txn.insert(
                tid,
                vec![Value::VarChar(format!("{i:04}-{}", "w".repeat(800)))],
            )
            .unwrap();
        }
        txn.commit().unwrap();
        // Leave a non-empty free list behind: the allocator discards a free-list head at or
        // above `next_page_id`, so reclaiming a build page that sits exactly at the high-water
        // mark must not cost the database its existing free pages.
        let scratch = db
            .create_table("scratch", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut txn = db.begin_txn();
        for i in 0..200i64 {
            txn.insert(scratch, vec![Value::Int64(i)]).unwrap();
        }
        txn.commit().unwrap();
        db.drop_table("scratch").unwrap();
        db.checkpoint().unwrap();
    }

    let pre_build = test_dir("interrupted_build_pre");
    copy_db_dir(&source, &pre_build);

    let baseline_free_pages = free_page_count(&pre_build);
    assert!(
        baseline_free_pages > 0,
        "the fixture must start with a non-empty free list"
    );

    // Reference high-water mark: the same index built once on an uninterrupted copy. No
    // interrupted history may leave the database needing more pages than this.
    let clean_pages = {
        let dir = test_dir("interrupted_build_clean");
        copy_db_dir(&pre_build, &dir);
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db.table_id("wide").unwrap();
        db.create_index("wide_k", tid, vec![0], false).unwrap();
        db.vacuum(tid).unwrap();
        db.checkpoint().unwrap();
        let pages = db.stats().total_pages_allocated;
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
        pages
    };

    let wal_bytes = {
        let db = Database::open(&source, cfg.clone()).unwrap();
        let tid = db.table_id("wide").unwrap();
        db.create_index("wide_k", tid, vec![0], false).unwrap();
        drop(db);
        std::fs::read(source.join("wal.log")).unwrap()
    };

    // Classify every frame appended after the checkpoint.
    let mut frames = Vec::new();
    let mut offset = 0usize;
    while let Some((frame, next)) = decode_wal_frame(&wal_bytes, offset).unwrap() {
        frames.push((frame.record.record_type(), frame.record, next));
        offset = next;
    }
    let begin = frames
        .iter()
        .position(|(ty, ..)| *ty == WalRecordType::IndexBuildBegin)
        .expect("CREATE INDEX must reserve its identity in the log before building");
    let publish = frames[begin..]
        .iter()
        .position(|(ty, record, _)| {
            *ty == WalRecordType::PageImage
                && matches!(
                    record,
                    WalRecord::PageImage { page_id, .. } if *page_id == PageId::CATALOG
                )
        })
        .map(|i| begin + i)
        .expect("CREATE INDEX must publish a catalog image");
    let first_split = frames[begin..publish]
        .iter()
        .position(|(ty, ..)| *ty == WalRecordType::IndexTreeSplit)
        .map(|i| begin + i)
        .expect("a 500-row wide-key backfill must split the index tree");
    assert!(
        first_split < publish - 1,
        "expected several build frames between the first split and publication"
    );

    // `begin` cuts before the root page image; `begin + 1` cuts immediately after it, which is
    // the boundary where the root's own LSN is newer than the `IndexBuildBegin` that names it.
    for (label, cut_frame) in [
        ("root_before_image", begin),
        ("root_after_image", begin + 1),
        ("first_split", first_split),
        ("pre_publication", publish - 1),
    ] {
        let dir = test_dir(&format!("interrupted_build_{label}"));
        copy_db_dir(&pre_build, &dir);
        let cut = frames[cut_frame].2;
        let mut log = std::fs::File::options()
            .write(true)
            .open(dir.join("wal.log"))
            .unwrap();
        use std::io::{Seek, SeekFrom};
        log.seek(SeekFrom::Start(0)).unwrap();
        log.write_all(&wal_bytes[..cut]).unwrap();
        log.set_len(cut as u64).unwrap();
        drop(log);

        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert!(
            db.all_indexes().is_empty(),
            "{label}: an unpublished build became visible"
        );
        let tid = db.table_id("wide").unwrap();
        drop(db);
        let free_after_recovery = free_page_count(&dir);
        assert!(
            free_after_recovery >= baseline_free_pages,
            "{label}: recovery lost pre-existing free pages ({free_after_recovery} < \
             {baseline_free_pages})"
        );
        let db = Database::open(&dir, cfg.clone()).unwrap();

        // Every page the interrupted build allocated must be reusable, so building the index
        // for real must not need more storage than an uninterrupted build would have.
        let idx = db.create_index("wide_k", tid, vec![0], false).unwrap();

        let txn = db.begin_txn();
        for i in [0i64, 250, 499] {
            let key = Value::VarChar(format!("{i:04}-{}", "w".repeat(800)));
            let rids = txn.index_get(idx, std::slice::from_ref(&key)).unwrap();
            assert_eq!(rids.len(), 1, "{label}: key {i} missing from the new index");
        }
        drop(txn);
        db.vacuum(tid).unwrap();
        db.checkpoint().unwrap();
        let final_pages = db.stats().total_pages_allocated;
        assert!(
            final_pages <= clean_pages,
            "{label}: allocation reached {final_pages} pages where an uninterrupted build \
             needs {clean_pages}, so the interrupted build stranded storage"
        );
        drop(db);
        run_pax_inspect_verify(&dir);
        let _ = std::fs::remove_dir_all(&dir);
    }

    let _ = std::fs::remove_dir_all(&source);
    let _ = std::fs::remove_dir_all(&pre_build);
}

/// F6: repeating an interrupted build must not accumulate unreachable pages.
#[test]
fn repeated_interrupted_index_builds_do_not_strand_storage() {
    use fdb::wal::record::{WalRecord, decode_wal_frame};

    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 32,
        sync_on_commit: true,
        ..Default::default()
    };
    let dir = test_dir("interrupted_build_repeat");
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table("wide", vec![ColumnDef::new("k", DataType::VarChar, false)])
            .unwrap();
        let mut txn = db.begin_txn();
        for i in 0..200i64 {
            txn.insert(
                tid,
                vec![Value::VarChar(format!("{i:04}-{}", "w".repeat(800)))],
            )
            .unwrap();
        }
        txn.commit().unwrap();
        db.checkpoint().unwrap();
    }

    let mut allocations = Vec::new();
    for round in 0..3 {
        {
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db.table_id("wide").unwrap();
            db.create_index(format!("wide_k_{round}"), tid, vec![0], false)
                .unwrap();
        }
        // Cut the log immediately before the catalog image that publishes the index.
        let log = std::fs::read(dir.join("wal.log")).unwrap();
        let mut offset = 0usize;
        let mut last_catalog_start = None;
        while let Some((frame, next)) = decode_wal_frame(&log, offset).unwrap() {
            if let WalRecord::PageImage { page_id, .. } = &frame.record
                && *page_id == PageId::CATALOG
            {
                last_catalog_start = Some(offset);
            }
            offset = next;
        }
        let cut = last_catalog_start.expect("a published index logs a catalog image");
        OpenOptions::new()
            .write(true)
            .open(dir.join("wal.log"))
            .unwrap()
            .set_len(cut as u64)
            .unwrap();

        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert!(
            db.all_indexes().is_empty(),
            "round {round}: an unpublished build became visible"
        );
        db.checkpoint().unwrap();
        allocations.push(db.stats().total_pages_allocated);
        drop(db);
        run_pax_inspect_verify(&dir);
    }

    assert_eq!(
        allocations[1], allocations[2],
        "repeated interrupted builds keep growing allocation: {allocations:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Read the free-page count that `pax-inspect verify` reports for a database directory.
fn free_page_count(dir: &std::path::Path) -> usize {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .arg(dir)
        .arg("verify")
        .output()
        .expect("failed to execute pax-inspect");
    assert!(
        out.status.success(),
        "pax-inspect verify failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let line = stdout
        .lines()
        .find(|l| l.contains("Free list verified"))
        .unwrap_or_else(|| panic!("no free list line in:\n{stdout}"));
    line.split('(')
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("could not parse free pages from {line}"))
}

/// The meta page has the free list of the last checkpoint. That pages of it are in use since is
/// no damage, but a page that was in use before is.
#[test]
fn pax_inspect_verify_knows_free_pages_that_were_used_since_the_checkpoint() {
    use fdb::page::meta::MetaPageData;
    let dir = test_dir("inspect_reused_pages");
    let config = || DbConfig {
        page_size: 8192,
        ..DbConfig::default()
    };
    let db = Database::open(&dir, config()).unwrap();
    let columns = vec![ColumnDef::new("v", DataType::VarChar, false)];
    let t = db.create_table("t", columns).unwrap();
    let fill = |db: &Database| {
        let mut txn = db.begin_txn();
        let rows: Vec<_> = (0..200)
            .map(|_| {
                txn.insert(t, vec![Value::VarChar("x".repeat(500))])
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        rows
    };
    let rows = fill(&db);
    let mut txn = db.begin_txn();
    for row in rows {
        assert!(txn.delete(t, row).unwrap());
    }
    txn.commit().unwrap();
    assert!(db.vacuum(t).unwrap().pages_freed > 5);
    db.checkpoint().unwrap();
    let freed = free_page_count(&dir);
    assert!(freed > 5);
    fill(&db);
    drop(db);
    // Recovery writes the pages to the data file, but not the meta page.
    drop(Database::open(&dir, config()).unwrap());
    assert!(free_page_count(&dir) < freed);

    let db = Database::open(&dir, config()).unwrap();
    db.checkpoint().unwrap();
    drop(db);
    run_pax_inspect_verify(&dir);
    let path = dir.join("data.pax");
    let mut data = std::fs::read(&path).unwrap();
    let mut meta = MetaPageData::read_from(&data[..8192]).unwrap();
    let leaf = (2..data.len() / 8192)
        .find(|&page| {
            let bytes = &data[page * 8192..][..8192];
            fdb::page::pax_leaf::PaxLeafRef::new(bytes).is_ok()
        })
        .unwrap();
    meta.free_list_head = PageId(leaf as u32);
    meta.write_to(&mut data[..8192]);
    std::fs::write(&path, data).unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .args([dir.as_os_str(), "verify".as_ref()])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(error.contains("in free list"), "{error}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Run `pax-inspect verify`, which also accounts for every secondary index page's owner.
fn run_pax_inspect_verify(dir: &std::path::Path) {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .arg(dir)
        .arg("verify")
        .output()
        .expect("failed to execute pax-inspect");
    assert!(
        out.status.success(),
        "pax-inspect verify failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// F-031: `pax-inspect verify` must reject a `.clog` whose frame bytes no longer match their
/// CRC32C. Before the CDC verification step existed the command never opened `cdc/` at all, so
/// the plan's "CLI verification" gate passed on a database whose entire logical change stream
/// was unreadable.
///
/// Flipping a payload byte (rather than truncating) is the case that only a CRC can catch: the
/// file length, the manifest and every structural offset still agree, which is exactly the
/// silent-corruption shape a checksum exists for.
#[test]
fn pax_inspect_verify_rejects_a_cdc_segment_with_a_corrupt_frame() {
    let cfg = cdc_crash_matrix_config();
    let dir = test_dir("cdc_f031_corrupt_frame");
    {
        let db = open_cdc_all_tables(&dir, cfg);
        let tid = db
            .create_table("f031", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        for v in 1..=3i64 {
            let mut txn = db.begin_txn();
            txn.insert(tid, vec![Value::Int64(v)]).unwrap();
            txn.commit().unwrap();
        }
        // Publishes the frames *and* the manifest that describes them, so the copy below is a
        // fully flushed CDC log rather than one whose frames are still only in `wal.log`.
        db.checkpoint().unwrap();
    }

    // The pristine fixture must pass, or the negative case below proves nothing.
    run_pax_inspect_verify(&dir);

    let corrupt = test_dir("cdc_f031_corrupt_frame_copy");
    copy_db_dir(&dir, &corrupt);
    let seg = std::fs::read_dir(corrupt.join("cdc"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|ext| ext == "clog"))
        .expect("the fixture must have published at least one .clog segment");

    // Offset 60 is the first payload byte: 32-byte segment header + 28-byte frame header. The
    // frame CRC32C covers the header from its `commit_ts` on plus the whole payload.
    let mut bytes = std::fs::read(&seg).unwrap();
    assert!(
        bytes.len() > 60,
        "{} is too short to hold a frame payload",
        seg.display()
    );
    bytes[60] ^= 0xff;
    std::fs::write(&seg, &bytes).unwrap();

    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .arg(&corrupt)
        .arg("verify")
        .output()
        .expect("failed to execute pax-inspect");
    assert!(
        !out.status.success(),
        "pax-inspect verify accepted a corrupt .clog frame:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("CRC32C mismatch"),
        "the failure must name the CRC check, got: {stderr}"
    );

    // Verification is read-only: it must report the damage, not repair it.
    assert_eq!(
        std::fs::read(&seg).unwrap(),
        bytes,
        "pax-inspect verify rewrote {}",
        seg.display()
    );

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&corrupt);
}

fn copy_db_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if name == "fdb.lock" {
            continue;
        }
        let dst = to.join(name);
        if entry.file_type().unwrap().is_dir() {
            copy_db_dir(&entry.path(), &dst);
        } else {
            std::fs::copy(entry.path(), dst).unwrap();
        }
    }
}

/// F5 / T9: a database written by a different on-disk format version must be rejected with an
/// actionable error, in both directions, and the rejection must leave the files untouched.
///
/// `fdb` has no in-place migration, so this is the whole compatibility contract: documenting a
/// checkpoint-based downgrade (as `docs/STORAGE_FORMAT.md` once did) would be describing
/// something the readers cannot do.
#[test]
fn a_foreign_on_disk_format_version_is_rejected_with_an_actionable_error() {
    use fdb::Error;
    use fdb::page::meta::FORMAT_VERSION;

    let dir = test_dir("format_version");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(7)]).unwrap();
        txn.commit().unwrap();
        // Checkpoint first: the point of the test is that a checkpoint does NOT make the file
        // readable by a build expecting a different version.
        db.checkpoint().unwrap();
    }

    let data = dir.join("data.pax");
    let original = std::fs::read(&data).unwrap();
    let original_wal = std::fs::read(dir.join("wal.log")).unwrap();
    // A checkpointed WAL still carries a page-0 image, and recovery deliberately prefers it
    // over an unreadable disk meta page (see `checkpoint_wal_can_restore_the_meta_page`). The
    // fixture therefore models a checkpointed database whose WAL has been truncated away,
    // which is what the version check alone has to decide on.
    for foreign in [FORMAT_VERSION - 1, FORMAT_VERSION + 1] {
        std::fs::write(dir.join("wal.log"), []).unwrap();
        let mut page = original.clone();
        page[40..44].copy_from_slice(&foreign.to_le_bytes());
        // Re-stamp the CRC so the version check is what fails, not the checksum.
        fdb::page::stamp_page_checksum(&mut page[..cfg.page_size]);
        std::fs::write(&data, &page).unwrap();

        let err = match Database::open(&dir, cfg.clone()) {
            Ok(_) => panic!("a foreign format version {foreign} was accepted"),
            Err(err) => err,
        };
        match err {
            Error::UnsupportedFormatVersion { found, expected } => {
                assert_eq!(found, foreign);
                assert_eq!(expected, FORMAT_VERSION);
                let text = err.to_string();
                for expect in [
                    "no in-place migration",
                    "checkpoint cannot convert",
                    "export",
                ] {
                    assert!(
                        text.contains(expect),
                        "the compatibility error should mention {expect:?}: {text}"
                    );
                }
            }
            other => panic!("expected a format version rejection, got {other:?}"),
        }
        assert_eq!(
            std::fs::read(&data).unwrap(),
            page,
            "a rejected open modified the database file"
        );
    }

    // The untouched original still opens and still holds its row.
    std::fs::write(&data, &original).unwrap();
    std::fs::write(dir.join("wal.log"), &original_wal).unwrap();
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db.table_id("t").unwrap();
    let txn = db.begin_txn();
    assert_eq!(
        txn.get(tid, RowId(1)).unwrap().unwrap().values,
        vec![Value::Int64(7)]
    );
    drop(txn);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Build a checkpointed single-row database and return its directory plus the raw `data.pax`
/// and `wal.log` bytes. The WAL deliberately keeps its checkpoint frames and gains an
/// undecodable tail, so a reader that gets as far as `read_all_frames` *will* truncate it --
/// which is exactly what the fail-closed identity checks must happen before.
fn checkpointed_fixture(name: &str, cfg: &DbConfig) -> (std::path::PathBuf, Vec<u8>, Vec<u8>) {
    let dir = test_dir(name);
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(7)]).unwrap();
        txn.commit().unwrap();
        db.checkpoint().unwrap();
    }
    let data = std::fs::read(dir.join("data.pax")).unwrap();
    let mut wal = std::fs::read(dir.join("wal.log")).unwrap();
    assert!(
        !wal.is_empty(),
        "a checkpointed WAL should carry its page-0 image"
    );
    // A legacy build's trailing frame: undecodable under the current framing.
    wal.extend_from_slice(&[0xff; 32]);
    std::fs::write(dir.join("wal.log"), &wal).unwrap();
    (dir, data, wal)
}

/// F-003: version `1` was a real historical on-disk format, so the `format_version` gate alone
/// cannot distinguish a legacy database from this one -- file identity has to. A page 0 bearing
/// a historical magic must fail closed, and because the rejection is decided
/// before recovery reads the log, the failed open must leave `wal.log` byte-identical rather
/// than truncating a log it cannot parse.
#[test]
fn a_legacy_file_magic_fails_closed_and_leaves_the_wal_byte_identical() {
    for legacy in [b"PAXDB001", b"PAXDB002", b"PAXDB003"] {
        legacy_file_magic_fails_closed(legacy);
    }
}

fn legacy_file_magic_fails_closed(legacy: &[u8; 8]) {
    use fdb::Error;
    use fdb::page::meta::{FILE_MAGIC, FORMAT_VERSION};

    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };
    let (dir, original, wal_before) = checkpointed_fixture("legacy_file_magic", &cfg);

    // Stamp the legacy identity onto a page whose header and CRC are otherwise genuine, so
    // only the magic can be what rejects it.
    let mut page = original.clone();
    page[32..40].copy_from_slice(legacy);
    page[40..44].copy_from_slice(&1u32.to_le_bytes());
    fdb::page::stamp_page_checksum(&mut page[..cfg.page_size]);
    let header =
        fdb::page::PageHeader::read_from(&page[..cfg.page_size], Some(PageId::META)).unwrap();
    assert_eq!(header.page_type, fdb::page::PageType::Meta);
    std::fs::write(dir.join("data.pax"), &page).unwrap();

    let err = match Database::open(&dir, cfg.clone()) {
        Ok(_) => panic!("a legacy on-disk format was accepted"),
        Err(err) => err,
    };
    match err {
        Error::UnsupportedFileFormat { found, expected } => {
            assert_eq!(&found, legacy);
            assert_eq!(expected, FILE_MAGIC);
            assert_ne!(
                expected, legacy,
                "the current magic must not be a legacy one"
            );
            let text = err.to_string();
            for expect in [
                std::str::from_utf8(legacy).unwrap(),
                "incompatible",
                "no in-place migration",
                "export",
            ] {
                assert!(
                    text.contains(expect),
                    "the compatibility error should mention {expect:?}: {text}"
                );
            }
        }
        other => panic!("expected a file format rejection, got {other:?}"),
    }
    assert_eq!(
        std::fs::read(dir.join("wal.log")).unwrap(),
        wal_before,
        "a rejected open truncated the WAL it could not parse"
    );
    assert_eq!(
        std::fs::read(dir.join("data.pax")).unwrap(),
        page,
        "a rejected open modified the database file"
    );
    // The legacy version number on its own is not what rejected the file.
    assert_eq!(FORMAT_VERSION, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-003 (version half): a foreign `format_version` must be rejected before recovery reads or
/// truncates `wal.log`, even when the WAL still holds a checkpoint page-0 image that recovery
/// would otherwise happily substitute for the unreadable meta page.
#[test]
fn a_foreign_format_version_is_rejected_before_the_wal_is_touched() {
    use fdb::Error;
    use fdb::page::meta::FORMAT_VERSION;

    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };
    let (dir, original, wal_before) = checkpointed_fixture("foreign_version_wal", &cfg);

    let foreign = FORMAT_VERSION + 1;
    let mut page = original.clone();
    page[40..44].copy_from_slice(&foreign.to_le_bytes());
    fdb::page::stamp_page_checksum(&mut page[..cfg.page_size]);
    std::fs::write(dir.join("data.pax"), &page).unwrap();

    match Database::open(&dir, cfg.clone()) {
        Ok(_) => panic!("a foreign format version {foreign} was accepted"),
        Err(Error::UnsupportedFormatVersion { found, expected }) => {
            assert_eq!(found, foreign);
            assert_eq!(expected, FORMAT_VERSION);
        }
        Err(other) => panic!("expected a format version rejection, got {other:?}"),
    }
    assert_eq!(
        std::fs::read(dir.join("wal.log")).unwrap(),
        wal_before,
        "a rejected open truncated the WAL before deciding the format was unsupported"
    );
    assert_eq!(
        std::fs::read(dir.join("data.pax")).unwrap(),
        page,
        "a rejected open modified the database file"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-019: `CatalogData::write_to` stamps `schema_version: FORMAT_VERSION`, so the read path has
/// to check it. Without the check a foreign catalog page is decoded under this build's layout
/// and surfaces as a misleading `InvalidSchema("unexpected EOF")`.
#[test]
fn a_catalog_page_with_a_foreign_schema_version_is_rejected() {
    use fdb::Error;
    use fdb::page::meta::FORMAT_VERSION;

    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };
    let (dir, original, _) = checkpointed_fixture("foreign_catalog_version", &cfg);

    let foreign = FORMAT_VERSION + 1;
    let mut page = original.clone();
    let catalog = cfg.page_size * PageId::CATALOG.0 as usize;
    page[catalog + 24..catalog + 28].copy_from_slice(&foreign.to_le_bytes());
    fdb::page::stamp_page_checksum(&mut page[catalog..catalog + cfg.page_size]);
    std::fs::write(dir.join("data.pax"), &page).unwrap();

    match Database::open(&dir, cfg) {
        Ok(_) => panic!("a foreign catalog schema version {foreign} was accepted"),
        Err(Error::UnsupportedFormatVersion { found, expected }) => {
            assert_eq!(found, foreign);
            assert_eq!(expected, FORMAT_VERSION);
        }
        Err(other) => panic!("expected a format version rejection, got {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// N4: a failed `ALTER TABLE ADD COLUMN` must not leave the live table handle on a schema
/// version that no durable catalog knows about.
///
/// Before the fix, adopting the candidate schema before persisting the catalog meant a
/// `PageFull` left the process reporting the new column: every later checkpoint failed, and a
/// committed write that lazily upgraded a PAX leaf to that version made the database
/// permanently unopenable, because recovery rejects a leaf with more columns than the
/// recovered catalog has.
#[test]
fn catalog_full_alter_table_add_column_leaves_the_database_openable() {
    use fdb::Error;

    let dir = test_dir("alter_catalog_full");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };

    let tid = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
            .unwrap();
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(1)]).unwrap();
        txn.commit().unwrap();
        db.checkpoint().unwrap();

        // An otherwise valid column name that cannot fit in the single 8 KiB catalog page.
        let huge = "z".repeat(9_000);
        let err = db
            .alter_table_add_column(tid, ColumnDef::new(huge, DataType::Int64, true))
            .unwrap_err();
        assert!(
            matches!(err, Error::PageFull { .. }),
            "expected a catalog capacity failure, got {err:?}"
        );

        // The live schema must be untouched, in both shape and version: the version is what
        // drives lazy PAX page upgrades.
        let schema = db.table_schema(tid).unwrap();
        assert_eq!(
            schema.columns.len(),
            1,
            "the failed ALTER published a column"
        );
        assert_eq!(
            schema.version, 1,
            "the failed ALTER published a schema version"
        );

        // The catalog must still be serializable, and writes must still match the old schema.
        db.checkpoint().unwrap();
        let mut txn = db.begin_txn();
        let wrong_arity = txn.insert(tid, vec![Value::Int64(2), Value::Int64(3)]);
        assert!(
            matches!(wrong_arity, Err(Error::InvalidSchema(_))),
            "a row matching the unpublished schema was accepted: {wrong_arity:?}"
        );
        txn.abort().unwrap();

        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(2)]).unwrap();
        txn.commit().unwrap();

        // A column that does fit must still work afterwards.
        assert_eq!(
            db.alter_table_add_column(tid, ColumnDef::new("extra", DataType::Int64, true))
                .unwrap(),
            2
        );
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(3), Value::Int64(30)])
            .unwrap();
        txn.commit().unwrap();
        // Crash without a checkpoint so recovery has to replay the post-ALTER writes.
        tid
    };

    let db = Database::open(&dir, cfg).unwrap();
    let schema = db.table_schema(tid).unwrap();
    assert_eq!(schema.columns.len(), 2, "the successful ALTER was lost");
    let txn = db.begin_txn();
    assert_eq!(
        txn.get(tid, RowId(1)).unwrap().unwrap().values,
        vec![Value::Int64(1), Value::Null]
    );
    assert_eq!(
        txn.get(tid, RowId(2)).unwrap().unwrap().values,
        vec![Value::Int64(2), Value::Null]
    );
    assert_eq!(
        txn.get(tid, RowId(3)).unwrap().unwrap().values,
        vec![Value::Int64(3), Value::Int64(30)]
    );
    drop(txn);
    db.checkpoint().unwrap();
    drop(db);
    run_pax_inspect_verify(&dir);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Shared `DbConfig` for the CDC crash-recovery matrix (C1-C6).
///
/// `sync_on_commit` makes each fixture's `wal.log` and `.clog` bytes durable before the
/// simulated crash, so the on-disk state every case inspects is fully determined by the writes
/// that precede it.
fn cdc_crash_matrix_config() -> DbConfig {
    DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    }
}

fn open_cdc_all_tables(dir: &std::path::Path, cfg: DbConfig) -> Database {
    let db = Database::open(dir, cfg).unwrap();
    db.update_cdc_config(|cdc| cdc.capture = fdb::CdcCaptureMode::AllTables)
        .unwrap();
    db
}

/// Lift a real, production-encoded `LogicalDeltaChunk` payload out of `wal.log`.
///
/// The bytes are produced by `Txn::commit`'s own `prepare_commit_deltas` /
/// `encode_cdc_entry` path and are asserted here to decode as a `ZSetDelta`, so replanting
/// them under a *different* `TxnId` isolates recovery's commit-status check: a frame that goes
/// missing can only have been discarded for being uncommitted, never for being undecodable.
fn production_delta_chunk_payload(wal_path: &std::path::Path) -> Vec<u8> {
    use fdb::cdc::codec::{pack_frame_entries, unpack_frame_entries};

    let (frames, corrupt_tail) = WalManager::inspect_file(wal_path).unwrap();
    assert!(
        corrupt_tail.is_none(),
        "the fixture wal.log must be intact: {corrupt_tail:?}"
    );
    let payload = frames
        .iter()
        .rev()
        .find_map(|f| match &f.record {
            WalRecord::LogicalDeltaChunk { payload, .. } => Some(payload.clone()),
            _ => None,
        })
        .expect("the fixture transaction must have logged a LogicalDeltaChunk");
    let frame = pack_frame_entries(std::slice::from_ref(&payload)).unwrap();
    let entries = unpack_frame_entries(&frame, |_, _| None).unwrap();
    assert!(
        matches!(entries.as_slice(), [fdb::CdcEntry::ZSetDelta { .. }]),
        "the planted chunk payload must decode as a single ZSetDelta, got {entries:?}"
    );
    payload
}

/// Crash Case C1 (first half): a `LogicalDeltaChunk` whose transaction never reached *any*
/// commit-status marker is discarded by recovery.
///
/// Proves the in-flight-crash half of C1: the chunk is a valid, decodable CDC entry (lifted
/// from a real commit), so the only reason it may not appear in the CDC stream is that
/// `TxnId(999)` has neither a `TxnCommit` nor a `TxnAbort` record.
#[test]
fn cdc_crash_c1_delta_chunk_without_commit_marker_is_discarded() {
    use fdb::TxnId;

    let cfg = cdc_crash_matrix_config();
    let dir = test_dir("cdc_c1_uncommitted");
    let (tid, ts1) = {
        let db = open_cdc_all_tables(&dir, cfg.clone());
        let tid = db
            .create_table("c1", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut t1 = db.begin_txn();
        t1.insert(tid, vec![Value::Int64(1)]).unwrap();
        let ts1 = t1.commit().unwrap();
        (tid, ts1)
    };
    // Append an uncommitted LogicalDeltaChunk directly to wal.log (no TxnCommit).
    {
        let payload = production_delta_chunk_payload(&dir.join("wal.log"));
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        wal.append(
            TxnId(999),
            WalRecord::LogicalDeltaChunk {
                seq: 0,
                is_last: true,
                payload,
            },
        )
        .unwrap();
        wal.flush_sync().unwrap();
    }
    let db2 = Database::open(&dir, cfg).unwrap();
    let mut r = db2.open_cdc_reader(ts1, Some(vec![tid])).unwrap();
    let b = r.next_batch().unwrap().unwrap();
    assert_eq!(b.commit_ts, ts1);
    assert!(r.next_batch().unwrap().is_none());
    drop(r);
    drop(db2);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Crash Case C1 (second half): a `LogicalDeltaChunk` followed by an explicit
/// `WalRecord::TxnAbort` is discarded, and a *later* legitimate commit still lands in order.
///
/// The planted payload is a valid, decodable CDC entry, so its absence can only be explained
/// by the `TxnAbort`; asserting the exact `commit_ts` sequence afterwards proves recovery
/// skipped the aborted frame without disturbing the position of the commit that follows it.
#[test]
fn cdc_crash_c1_aborted_delta_chunk_is_discarded_and_later_commit_survives() {
    use fdb::TxnId;

    let cfg = cdc_crash_matrix_config();
    let dir = test_dir("cdc_c1_aborted");
    let (tid, ts1) = {
        let db = open_cdc_all_tables(&dir, cfg.clone());
        let tid = db
            .create_table("c1a", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut t1 = db.begin_txn();
        t1.insert(tid, vec![Value::Int64(1)]).unwrap();
        let ts1 = t1.commit().unwrap();
        (tid, ts1)
    };
    // Plant a *valid* chunk for TxnId(999) and then explicitly abort that transaction.
    {
        let payload = production_delta_chunk_payload(&dir.join("wal.log"));
        let wal = WalManager::open_or_create(dir.join("wal.log"), true).unwrap();
        wal.append(
            TxnId(999),
            WalRecord::LogicalDeltaChunk {
                seq: 0,
                is_last: true,
                payload,
            },
        )
        .unwrap();
        wal.append(TxnId(999), WalRecord::TxnAbort { txn_id: TxnId(999) })
            .unwrap();
        wal.flush_sync().unwrap();
    }

    let db2 = Database::open(&dir, cfg).unwrap();
    // A legitimate commit *after* the aborted transaction's chunk.
    let mut t2 = db2.begin_txn();
    t2.insert(tid, vec![Value::Int64(2)]).unwrap();
    let ts2 = t2.commit().unwrap();
    assert!(ts2 > ts1, "the later commit must order after ts1");

    let mut r = db2.open_cdc_reader(ts1, Some(vec![tid])).unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = r.next_batch().unwrap() {
        batches.push(batch);
    }
    let seen: Vec<u64> = batches.iter().map(|b| b.commit_ts).collect();
    assert_eq!(
        seen,
        vec![ts1, ts2],
        "the aborted transaction's frame must be absent and the later commit present, in order"
    );
    assert!(
        batches
            .iter()
            .all(|b| b.txn_id != fdb::TxnId(999) && !b.entries.is_empty()),
        "no frame may be attributed to the aborted transaction: {batches:?}"
    );
    drop(r);
    drop(db2);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Crash Cases C2, C3 and C5: a torn `.clog` tail plus a torn `manifest.*.tmp` are repaired on
/// open, and the lost frame is re-projected from the WAL tail.
///
/// C2/C3 are a single fixture because tearing the active segment is what forces the truncated
/// frame to be rebuilt from `wal.log`; C5 rides along because the stray `.tmp` manifest must be
/// swept by the very same open. The pre-reopen assertion pins the truncation point so the case
/// cannot silently degenerate into "nothing was torn at all".
#[test]
fn cdc_crash_c2_c3_c5_torn_clog_tail_and_manifest_tmp_are_repaired() {
    use fdb::cdc::manifest::MANIFEST_CURRENT_FILE;
    use fdb::cdc::segment::SegmentReader;

    let cfg = cdc_crash_matrix_config();
    let dir = test_dir("cdc_c2_c3_c5_torn");
    let (tid, ts1, ts2) = {
        let db = open_cdc_all_tables(&dir, cfg.clone());
        let tid = db
            .create_table("c3", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut t1 = db.begin_txn();
        t1.insert(tid, vec![Value::Int64(10)]).unwrap();
        let ts1 = t1.commit().unwrap();
        let mut t2 = db.begin_txn();
        t2.insert(tid, vec![Value::Int64(20)]).unwrap();
        let ts2 = t2.commit().unwrap();
        (tid, ts1, ts2)
    };
    // Truncate the last few bytes of the active `.clog` segment to tear ts2's frame!
    let seg_path = dir.join("cdc").join("seg_0000000000000001.clog");
    let orig_len = std::fs::metadata(&seg_path).unwrap().len();
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(&seg_path)
        .unwrap();
    f.set_len(orig_len - 5).unwrap();
    f.sync_data().unwrap();
    drop(f);

    // Pin the tear *before* reopening: the segment must now stop at ts1 and the bytes after it
    // must be unreadable. Without this, a truncation that silently stopped tearing would leave
    // the rest of the case asserting nothing (F-023d).
    {
        let torn_len = std::fs::metadata(&seg_path).unwrap().len();
        assert_eq!(torn_len, orig_len - 5, "the fixture must have torn 5 bytes");
        let mut reader = SegmentReader::open(seg_path.clone(), 1, false, torn_len).unwrap();
        let mut on_disk = Vec::new();
        let tail = loop {
            match reader.next_frame() {
                Ok(Some(frame)) => on_disk.push(frame.commit_ts),
                Ok(None) => break None,
                Err(e) => break Some(e),
            }
        };
        assert!(
            !on_disk.contains(&ts2),
            "ts2={ts2} must have been torn out of the segment, found {on_disk:?}"
        );
        assert_eq!(
            on_disk.last().copied(),
            Some(ts1),
            "the last intact frame on disk must be ts1={ts1}, got {on_disk:?}"
        );
        assert!(
            tail.is_some(),
            "the torn ts2 frame must make the next read fail; it read cleanly instead"
        );
    }

    // Also plant a torn `manifest.9999.tmp` (Crash Case C5) alongside `manifest.current`!
    let torn_tmp = dir.join("cdc").join("manifest.9999.tmp");
    let mut tf = std::fs::File::create(&torn_tmp).unwrap();
    tf.write_all(b"FDBM_torn_manifest").unwrap();
    tf.sync_all().unwrap();
    drop(tf);

    let db2 = Database::open(&dir, cfg).unwrap();
    assert!(!torn_tmp.exists(), "C5: torn .tmp manifest must be swept");
    assert!(dir.join("cdc").join(MANIFEST_CURRENT_FILE).exists());
    let mut r = db2.open_cdc_reader(ts1, Some(vec![tid])).unwrap();
    let b1 = r.next_batch().unwrap().unwrap();
    let b2 = r.next_batch().unwrap().unwrap();
    assert!(r.next_batch().unwrap().is_none());
    assert_eq!(b1.commit_ts, ts1);
    assert_eq!(b2.commit_ts, ts2);
    drop(r);
    drop(db2);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Crash Case C4: `checkpoint()` flushes the CDC log before truncating `wal.log`, so the stream
/// stays seamless across the checkpoint boundary after a crash.
///
/// Commits straddle the `checkpoint()` call; after reopening without a clean shutdown the
/// reader must still see the CREATE TABLE frame plus both transactions in `commit_ts` order.
#[test]
fn cdc_crash_c4_checkpoint_keeps_the_stream_seamless_across_wal_truncation() {
    use fdb::{CdcDdlEvent, CdcEntry};

    let cfg = cdc_crash_matrix_config();
    let dir = test_dir("cdc_c4_checkpoint");
    let (tid, ts1, ts2) = {
        let db = open_cdc_all_tables(&dir, cfg.clone());
        let tid = db
            .create_table("c4", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut t1 = db.begin_txn();
        t1.insert(tid, vec![Value::Int64(100)]).unwrap();
        let ts1 = t1.commit().unwrap();
        db.checkpoint().unwrap(); // truncates wal.log after syncing cdc/
        let mut t2 = db.begin_txn();
        t2.insert(tid, vec![Value::Int64(200)]).unwrap();
        let ts2 = t2.commit().unwrap();
        (tid, ts1, ts2)
    };
    let db2 = Database::open(&dir, cfg).unwrap();
    let mut r = db2.open_cdc_reader(1, Some(vec![tid])).unwrap();
    let ddl = r.next_batch().unwrap().unwrap();
    assert!(matches!(
        ddl.entries[0],
        CdcEntry::Ddl(CdcDdlEvent::CreateTable { .. })
    ));
    let b1 = r.next_batch().unwrap().unwrap();
    let b2 = r.next_batch().unwrap().unwrap();
    assert!(r.next_batch().unwrap().is_none());
    assert_eq!(b1.commit_ts, ts1);
    assert_eq!(b2.commit_ts, ts2);
    drop(r);
    drop(db2);
    run_pax_inspect_verify(&dir);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Crash Case C6: with `cdc/` lost entirely, recovery rebuilds every DDL frame from `wal.log`.
///
/// Proves CREATE TABLE / ADD COLUMN / DROP TABLE are all recoverable from the WAL tail alone,
/// in strict `commit_ts` order, when no checkpoint ever published them to the CDC log.
#[test]
fn cdc_crash_c6_ddl_stream_is_reconstructed_from_the_wal() {
    use fdb::{CdcDdlEvent, CdcEntry};

    let cfg = cdc_crash_matrix_config();
    let dir = test_dir("cdc_c6_ddl_recovery");
    let tid = {
        let db = open_cdc_all_tables(&dir, cfg.clone());
        let tid = db
            .create_table("c6", vec![ColumnDef::new("a", DataType::Int64, false)])
            .unwrap();
        db.alter_table_add_column(tid, ColumnDef::new("b", DataType::Int64, true))
            .unwrap();
        db.drop_table("c6").unwrap();
        tid
    };
    // Wipe cdc/ completely to force full DDL reconstruction from WAL!
    std::fs::remove_dir_all(dir.join("cdc")).unwrap();
    let db2 = Database::open(&dir, cfg).unwrap();
    let mut r = db2.open_cdc_reader(1, Some(vec![tid])).unwrap();
    let b0 = r.next_batch().unwrap().unwrap();
    let b1 = r.next_batch().unwrap().unwrap();
    let b2 = r.next_batch().unwrap().unwrap();
    assert!(r.next_batch().unwrap().is_none());
    assert!(matches!(
        b0.entries[0],
        CdcEntry::Ddl(CdcDdlEvent::CreateTable { .. })
    ));
    assert!(matches!(
        b1.entries[0],
        CdcEntry::Ddl(CdcDdlEvent::AddColumn { .. })
    ));
    assert!(matches!(
        b2.entries[0],
        CdcEntry::Ddl(CdcDdlEvent::DropTable { .. })
    ));
    assert!(b0.commit_ts < b1.commit_ts && b1.commit_ts < b2.commit_ts);
    drop(r);
    drop(db2);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Regression for F-009 (R44): recovery used to clone *every* `LogicalDeltaChunk` payload in the
/// whole WAL into `raw_delta_chunks` and only filter at projection time, so recovery memory was
/// proportional to total WAL size rather than to the unprojected CDC tail — and `checkpoint()`
/// only truncates `wal.log` when no transaction is active, so chunks accumulate across
/// checkpoints. Recovery now materialises a chunk payload only when its `commit_ts` exceeds the
/// reopened `CdcLog`'s watermark, i.e. only when the projection loop would act on it.
#[test]
fn recovery_does_not_materialise_cdc_chunks_already_in_the_cdc_log() {
    let dir = test_dir("recovery_cdc_tail_floor");
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, last_ts) = {
        let db = open_cdc_all_tables(&dir, cfg.clone());
        let tid = db
            .create_table("ledger", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut last_ts = 0;
        for i in 0..8i64 {
            let mut tx = db.begin_txn();
            tx.insert(tid, vec![Value::Int64(i)]).unwrap();
            last_ts = tx.commit().unwrap();
        }
        (tid, last_ts)
    };

    // The chunks are still in `wal.log`: nothing truncated it, so this is exactly the state in
    // which recovery used to buffer all of them.
    let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    assert!(tail.is_none(), "no torn tail: {tail:?}");
    let wal_chunks = frames
        .iter()
        .filter(|f| matches!(&f.record, WalRecord::LogicalDeltaChunk { .. }))
        .count();
    assert_eq!(
        wal_chunks, 8,
        "every committed transaction must still have its logical chunk in wal.log"
    );

    let db2 = Database::open(&dir, cfg).unwrap();
    let rec = db2.last_recovery().expect("reopen must run recovery");
    assert_eq!(
        rec.recovered_cdc_frames.len(),
        0,
        "all {wal_chunks} chunks are already in the CDC log, so none may be materialised"
    );

    // The CDC stream itself is unaffected: the frames are readable from the log, not the WAL.
    let mut reader = db2.open_cdc_reader(1, Some(vec![tid])).unwrap();
    let mut seen = 0;
    while let Some(batch) = reader.next_batch().unwrap() {
        assert!(batch.commit_ts <= last_ts);
        seen += 1;
    }
    assert_eq!(
        seen, 9,
        "the CDC log still delivers the CREATE TABLE frame plus every transaction"
    );

    drop(reader);
    drop(db2);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A4 (`e82b170/F-043`): recovery streams the WAL frame by frame instead of reading the whole
/// file into memory. A multi-MB WAL with a torn tail recovers every committed row and drops the
/// torn frame.
#[test]
fn streaming_recovery_of_a_multi_megabyte_wal_with_a_torn_tail() {
    let dir = test_dir("a4_streaming_wal");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let memo = "x".repeat(160);
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "big",
                vec![
                    ColumnDef::new("seq", DataType::Int64, false),
                    ColumnDef::new("memo", DataType::VarChar, false),
                ],
            )
            .unwrap();
        for batch in 0..30i64 {
            let mut txn = db.begin_txn();
            for i in 0..1_000i64 {
                txn.insert(
                    tid,
                    vec![
                        Value::Int64(batch * 1_000 + i),
                        Value::VarChar(memo.clone()),
                    ],
                )
                .unwrap();
            }
            txn.commit().unwrap();
        }
        // Drop without a checkpoint: the WAL is the only copy of these rows.
    }
    let wal = dir.join("wal.log");
    let wal_len = std::fs::metadata(&wal).unwrap().len();
    assert!(
        wal_len > 4 * 1024 * 1024,
        "the WAL is only {wal_len} bytes; the test needs a multi-MB log"
    );
    {
        let mut f = OpenOptions::new().append(true).open(&wal).unwrap();
        f.write_all(b"torn partial frame header").unwrap();
        f.sync_all().unwrap();
    }

    let db = std::sync::Arc::new(Database::open(&dir, cfg).unwrap());
    let mut session = fdb::SqlSession::new(std::sync::Arc::clone(&db));
    let fdb::SqlResult::Query { rows, .. } = session
        .execute("SELECT COUNT(*), MIN(seq), MAX(seq) FROM big")
        .unwrap()
    else {
        panic!("expected rows");
    };
    assert_eq!(
        rows,
        vec![vec![
            Value::Int64(30_000),
            Value::Int64(0),
            Value::Int64(29_999)
        ]]
    );
    assert!(
        std::fs::metadata(&wal).unwrap().len() <= wal_len,
        "the torn tail survived recovery"
    );
    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scoped_pending_bootstrap_and_frameless_progress_survive_reopen() {
    use fdb::{CdcReadEvent, CdcSubscription, Error};
    let dir = test_dir("pending_cdc");
    let db = std::sync::Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let t = db
        .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let (slot, snap) = db
        .create_cdc_slot_with_snapshot("pending", CdcSubscription::AllTables)
        .unwrap();
    drop(snap);
    db.create_cdc_slot("s", slot.acked_commit_ts + 1, CdcSubscription::tables([t]))
        .unwrap();
    let mut tx = db.begin_txn();
    let id = tx.insert(t, vec![Value::Int64(1)]).unwrap();
    tx.delete(t, id).unwrap();
    let empty = tx.commit().unwrap();
    drop(db);
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    assert!(matches!(
        db.open_cdc_slot("pending"),
        Err(Error::CdcBootstrapPending(_))
    ));
    assert!(
        db.list_cdc_slots()
            .iter()
            .any(|s| s.bootstrap_pending && s.generation == slot.generation)
    );
    db.drop_cdc_slot("pending", slot.generation).unwrap();
    let mut reader = db.open_cdc_slot("s").unwrap();
    assert!(
        matches!(reader.next_event().unwrap(),Some(CdcReadEvent::Progress{through_commit_ts}) if through_commit_ts==empty)
    );
    reader.ack(empty).unwrap();
    db.checkpoint().unwrap();
    drop((db, reader));
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    assert_eq!(db.open_cdc_slot("s").unwrap().position(), empty);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn scoped_slot_never_certifies_checkpointed_segment_loss_or_an_idle_interval() {
    use fdb::{CdcSubscription, Error};
    let dir = test_dir("cdc_coverage");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    let old = db
        .create_cdc_slot("old", 1, CdcSubscription::AllTables)
        .unwrap();
    let insert = |db: &Database| {
        let mut tx = db.begin_txn();
        tx.insert(t, vec![Value::Int64(1)]).unwrap();
        tx.commit().unwrap()
    };
    insert(&db);
    db.checkpoint().unwrap();
    drop(db);
    for f in std::fs::read_dir(dir.join("cdc")).unwrap() {
        let path = f.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "clog") {
            std::fs::remove_file(path).unwrap();
        }
    }
    for _ in 0..2 {
        let db = Database::open(&dir, DbConfig::default()).unwrap();
        assert!(matches!(
            db.open_cdc_slot("old"),
            Err(Error::CdcSlotExpired { .. })
        ));
    }
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let recorded = insert(&db);
    db.drop_cdc_slot("old", old.generation).unwrap();
    let idle = insert(&db);
    assert!(matches!(
        db.create_cdc_slot("gap", recorded, CdcSubscription::AllTables),
        Err(Error::CdcSlotExpired { .. })
    ));
    db.create_cdc_slot("new", idle + 1, CdcSubscription::AllTables)
        .unwrap();
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Copy a live database directory, as a power loss would leave it, without its last WAL bytes.
fn copy_with_wal_prefix(from: &std::path::Path, to: &std::path::Path, wal_len: u64) {
    let _ = std::fs::remove_dir_all(to);
    std::fs::create_dir_all(to.join("cdc")).unwrap();
    for sub in ["", "cdc"] {
        for entry in std::fs::read_dir(from.join(sub)).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                std::fs::copy(&path, to.join(sub).join(path.file_name().unwrap())).unwrap();
            }
        }
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(to.join("wal.log"))
        .unwrap()
        .set_len(wal_len)
        .unwrap();
}

/// With `sync_on_commit = false` a rotation or checkpoint can make `.clog` frames durable before
/// the WAL records of the same commits. After a power loss the database no longer has those
/// commits, so neither may the log: their timestamps are handed out again.
#[test]
fn cdc_frames_ahead_of_the_recovered_wal_are_discarded_before_their_timestamps_are_reused() {
    use fdb::{CdcReadEvent, CdcSubscription};
    let dir = test_dir("cdc_ahead_live");
    let crashed = test_dir("cdc_ahead_crashed");
    for segment_size_bytes in [4096, 64 * 1024 * 1024] {
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            sync_on_commit: false,
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.update_cdc_config(|cdc| cdc.segment_size_bytes = segment_size_bytes)
            .unwrap();
        let t = db
            .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        db.create_cdc_slot("s", db.latest_commit_ts() + 1, CdcSubscription::tables([t]))
            .unwrap();
        let insert = |db: &Database, v: i64| {
            let mut tx = db.begin_txn();
            for _ in 0..16 {
                tx.insert(t, vec![Value::Int64(v)]).unwrap();
            }
            tx.commit().unwrap()
        };
        let mut kept = 0;
        for v in 0..20 {
            kept = insert(&db, v);
        }
        let wal_len = std::fs::metadata(dir.join("wal.log")).unwrap().len();
        for v in 100..140 {
            insert(&db, v);
        }
        copy_with_wal_prefix(&dir, &crashed, wal_len);
        drop(db);

        for reopen in 0..2 {
            let db = Database::open(&crashed, cfg.clone()).unwrap();
            assert_eq!(db.latest_commit_ts(), kept + reopen);
            assert_eq!(db.cdc_stats().last_commit_ts, kept + reopen);
            assert!(db.cdc_degradation().is_none());
            let reused = insert(&db, 7);
            assert_eq!(reused, kept + reopen + 1);
            let mut reader = db.open_cdc_slot("s").unwrap();
            let mut seen = Vec::new();
            while let Some(event) = reader.next_event().unwrap() {
                let CdcReadEvent::Batch(batch) = event else {
                    panic!("every commit matches the slot")
                };
                let fdb::CdcEntry::ZSetDelta { delta, .. } = &batch.entries[0] else {
                    panic!()
                };
                let col = delta.batch.column(0);
                let col: &arrow_array::Int64Array = col.as_any().downcast_ref().unwrap();
                seen.push((batch.commit_ts, col.value(0)));
            }
            let mut want: Vec<_> = (0..20).map(|v| (kept - 19 + v as u64, v)).collect();
            want.extend((0..=reopen).map(|i| (kept + 1 + i, 7)));
            assert_eq!(seen, want);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&crashed);
}

/// A destination that acknowledged commits the database lost cannot be continued by any tail.
#[test]
fn a_slot_acknowledged_past_the_recovered_wal_is_removed_and_reported() {
    use fdb::{CdcSubscription, Error};
    let dir = test_dir("cdc_ack_ahead_live");
    let crashed = test_dir("cdc_ack_ahead_crashed");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    for name in ["ahead", "behind"] {
        db.create_cdc_slot(name, 1, CdcSubscription::AllTables)
            .unwrap();
    }
    let insert = |db: &Database| {
        let mut tx = db.begin_txn();
        tx.insert(t, vec![Value::Int64(1)]).unwrap();
        tx.commit().unwrap()
    };
    let kept = insert(&db);
    let wal_len = std::fs::metadata(dir.join("wal.log")).unwrap().len();
    insert(&db);
    let mut ahead = db.open_cdc_slot("ahead").unwrap();
    while ahead.next_event().unwrap().is_some() {}
    ahead.ack(kept + 1).unwrap();
    copy_with_wal_prefix(&dir, &crashed, wal_len);
    drop((ahead, db));

    let db = std::sync::Arc::new(Database::open(&crashed, DbConfig::default()).unwrap());
    assert_eq!(db.latest_commit_ts(), kept);
    assert!(matches!(
        db.open_cdc_slot("ahead"),
        Err(Error::CdcSlotNotFound(_))
    ));
    let degradation = db.cdc_degradation().unwrap();
    assert!(!degradation.retryable);
    assert!(degradation.reason.contains("ahead"), "{degradation:?}");
    // Commits are still recorded, and the other slot sees the replacement commit.
    assert_eq!(insert(&db), kept + 1);
    let mut behind = db.open_cdc_slot("behind").unwrap();
    while behind.next_event().unwrap().is_some() {}
    assert_eq!(behind.position(), kept + 1);
    let (slot, _) = db
        .create_cdc_slot_with_snapshot("ahead", CdcSubscription::AllTables)
        .unwrap();
    assert!(slot.generation > 2);
    drop((behind, db));
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&crashed);
}

/// Losing synced WAL must leave a view slot and its committed output available for diagnosis.
#[test]
fn durable_view_output_ahead_of_the_recovered_wal_stops_every_open() {
    use fdb::cdc::manifest::CdcManifest;
    use fdb::{CdcReadEvent, Error, ViewRefreshMode};

    let dir = test_dir("view_output_ahead");
    let mut cfg = DbConfig::default();
    cfg.exec.view_checkpoint_delta_bytes = 0;
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("x", DataType::Int64, false)])
        .unwrap();
    let id = db
        .create_materialized_view("v", "SELECT x FROM t", ViewRefreshMode::Sync)
        .unwrap()
        .view_id();
    let (slot, snapshot) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    snapshot.scan(|_| panic!()).unwrap().complete().unwrap();
    let head = db.latest_commit_ts();
    let wal = dir.join("wal.log");
    let prefix = std::fs::metadata(&wal).unwrap().len();

    let mut tx = db.begin_txn();
    tx.insert(t, vec![Value::Int64(1)]).unwrap();
    let ts = tx.commit().unwrap();
    let mut reader = db.open_cdc_slot("s").unwrap();
    let event = reader
        .next_event_blocking(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    assert!(matches!(event, Some(CdcReadEvent::Batch(b)) if b.commit_ts == ts));
    reader.ack(ts).unwrap();
    let slots = db.list_cdc_slots();
    assert_eq!(slots[0].acked_commit_ts, ts);
    drop((reader, db));

    // Keep the checkpoint at the recovered head and lose only the last commit's WAL.
    let epoch = dir.join(format!(
        "views/v_{}/cdc/e_{}",
        id.0,
        slot.view_epoch.unwrap()
    ));
    let manifest = epoch.join("manifest.current");
    let segment = epoch.join(format!("seg_{ts}.vclog"));
    let output = std::fs::read(&manifest).unwrap();
    let bytes = std::fs::read(&segment).unwrap();
    let base = dir.join("cdc/manifest.current");
    OpenOptions::new()
        .write(true)
        .open(wal)
        .unwrap()
        .set_len(prefix)
        .unwrap();

    for _ in 0..2 {
        let err = match Database::open(&dir, cfg.clone()) {
            Ok(_) => panic!("accepted view output past the recovered head"),
            Err(err) => err,
        };
        let Error::CdcCorrupt {
            path,
            offset,
            reason,
        } = err
        else {
            panic!("expected inconsistent view output, got {err:?}");
        };
        assert_eq!(path, manifest);
        assert_eq!(offset, 0);
        assert!(
            reason.contains(&format!("slot 's' acknowledged {ts}")),
            "{reason}"
        );
        assert!(
            reason.contains(&format!("output {ts}..={ts}, committed head {head}")),
            "{reason}"
        );
        let recovered = CdcManifest::decode(&std::fs::read(&base).unwrap(), &base).unwrap();
        assert_eq!(recovered.slots, slots);
        assert_eq!(std::fs::read(&manifest).unwrap(), output);
        assert_eq!(std::fs::read(&segment).unwrap(), bytes);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// A permanent gap in CDC history stays lost for every slot below it, even after further crashes,
/// while a slot created past it works.
#[test]
fn scoped_slots_never_cross_a_permanently_skipped_frame() {
    use fdb::{CdcSubscription, Error};
    let dir = test_dir("cdc_permanent_gap");
    let cfg = DbConfig::default();
    let db = open_cdc_all_tables(&dir, cfg.clone());
    let t = db
        .create_table("t", vec![ColumnDef::new("v", DataType::VarBytes, false)])
        .unwrap();
    let mut tx = db.begin_txn();
    for _ in 0..32 {
        tx.insert(t, vec![Value::VarBytes(vec![1; 4096])]).unwrap();
    }
    let big = tx.commit().unwrap();
    // Checkpoint truncates `wal.log` after syncing `cdc/`; wiping `cdc/` then creates a
    // permanent gap through `big` that no reopen can project back.
    db.checkpoint().unwrap();
    drop(db);
    std::fs::remove_dir_all(dir.join("cdc")).unwrap();
    for _ in 0..3 {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        for from in [1, big] {
            assert!(matches!(
                db.create_cdc_slot("s", from, CdcSubscription::AllTables),
                Err(Error::CdcSlotExpired { .. })
            ));
        }
        let slot = db
            .create_cdc_slot("s", big + 1, CdcSubscription::AllTables)
            .unwrap();
        assert!(
            db.open_cdc_slot("s")
                .unwrap()
                .next_event()
                .unwrap()
                .is_none()
        );
        db.drop_cdc_slot("s", slot.generation).unwrap();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn view_output_verifies_committed_extents_and_repairs_only_unpublished_suffix() {
    use fdb::{CdcReadEvent, Error, ViewRefreshMode};
    let dir = test_dir("view_output_extent");
    let mut cfg = DbConfig::default();
    cfg.exec.target_batch_size = 4;
    cfg.exec.view_checkpoint_delta_bytes = 0;
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("x", DataType::Int64, false)])
        .unwrap();
    let id = db
        .create_materialized_view("v", "SELECT x FROM t", ViewRefreshMode::Sync)
        .unwrap()
        .view_id();
    let (slot, snapshot) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    snapshot.scan(|_| panic!()).unwrap().complete().unwrap();
    let epoch = dir.join(format!("views/v_{}/cdc/e_{}", id.0, slot.generation));
    let manifest = epoch.join("manifest.current");
    let initial = std::fs::read(&manifest).unwrap();
    let mut tx = db.begin_txn();
    for i in 0..100 {
        tx.insert(t, vec![Value::Int64(i)]).unwrap();
    }
    let ts = tx.commit().unwrap();
    let mut reader = db.open_cdc_slot("s").unwrap();
    assert!(
        matches!(reader.next_event_blocking(Some(std::time::Duration::from_secs(5))).unwrap(),Some(CdcReadEvent::Batch(b)) if b.commit_ts==ts)
    );
    assert!(reader.stats().blocks_decoded > 1);
    let path = epoch.join(format!("seg_{ts}.vclog"));
    let bytes = std::fs::read(&path).unwrap();
    let mut damaged = bytes.clone();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&path, &damaged).unwrap();
    let mut retry = db.open_cdc_slot("s").unwrap();
    assert!(matches!(retry.next_event(), Err(Error::CdcCorrupt { .. })));
    assert_eq!(retry.position(), slot.acked_commit_ts);
    std::fs::write(&path, &bytes).unwrap();
    assert!(matches!(retry.next_event().unwrap(),Some(CdcReadEvent::Batch(b)) if b.commit_ts==ts));
    drop(db);
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"torn next commit")
        .unwrap();
    let db = Database::open(&dir, cfg.clone()).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    drop(db);
    std::fs::write(&path, &damaged[..damaged.len() - 1]).unwrap();
    assert!(matches!(
        Database::open(&dir, cfg.clone()),
        Err(Error::CdcCorrupt { .. })
    ));
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        bytes.len() as u64 - 1
    );
    // Crash before rename. Even a complete newer temp manifest cannot promote
    // the torn file. The checkpoint and base log reproduce the original delta.
    std::fs::rename(&manifest, epoch.join("manifest.tmp")).unwrap();
    std::fs::write(&manifest, initial).unwrap();
    for _ in 0..2 {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert_eq!(db.stats().view_recovery.base_scans, 0);
        let mut reader = db.open_cdc_slot("s").unwrap();
        assert!(
            matches!(reader.next_event().unwrap(),Some(CdcReadEvent::Batch(b)) if b.commit_ts==ts)
        );
        assert!(reader.next_event().unwrap().is_none());
    }
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.checkpoint().unwrap();
    drop(db);
    std::fs::remove_file(manifest).unwrap();
    assert!(matches!(
        Database::open(&dir, cfg),
        Err(Error::CdcCorrupt { .. })
    ));
}

#[test]
fn missing_view_checkpoint_expires_unproven_cancelling_history() {
    use fdb::{Error, ViewRefreshMode};
    let dir = test_dir("view_output_missing_checkpoint");
    let mut cfg = DbConfig::default();
    cfg.exec.view_checkpoint_delta_bytes = 0;
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("x", DataType::Int64, false)])
        .unwrap();
    let id = db
        .create_materialized_view("v", "SELECT x FROM t", ViewRefreshMode::Sync)
        .unwrap()
        .view_id();
    let (slot, snapshot) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    snapshot.scan(|_| panic!()).unwrap().complete().unwrap();
    let root = dir.join(format!("views/v_{}", id.0));
    let manifest = root.join(format!("cdc/e_{}/manifest.current", slot.generation));
    let initial = std::fs::read(&manifest).unwrap();
    let mut tx = db.begin_txn();
    let id = tx.insert(t, vec![Value::Int64(8)]).unwrap();
    tx.commit().unwrap();
    let mut tx = db.begin_txn();
    tx.delete(t, id).unwrap();
    tx.commit().unwrap();
    drop(db);
    std::fs::write(&manifest, initial).unwrap();
    std::fs::remove_file(root.join("manifest.current")).unwrap();
    for _ in 0..2 {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert!(matches!(
            db.open_cdc_slot("s"),
            Err(Error::CdcSlotExpired { .. })
        ));
        assert!(db.drop_view("v").is_err());
    }
}

#[test]
fn truncate_table_wal_replay_and_reopen_durability() {
    use fdb::{SqlResult, SqlSession};
    use std::sync::Arc;

    let dir = test_dir("truncate_wal_replay");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 32,
        sync_on_commit: true,
        ..Default::default()
    };

    // 1. Insert rows (including overflow varlen payloads + PK + secondary index),
    //    TRUNCATE without checkpointing (pure WAL replay path), then insert post-truncate rows.
    {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, tag INT NOT NULL, blob VARCHAR)")
            .unwrap();
        s.execute("CREATE INDEX t_tag_idx ON t (tag)").unwrap();

        let big_blob = "B".repeat(3000); // forces overflow pages on 8 KiB leaves
        let tid = db.table_id("t").unwrap();
        let mut tx = db.begin_txn();
        for i in 1..=60i64 {
            tx.insert(
                tid,
                vec![
                    Value::Int64(i),
                    Value::Int32((i % 5) as i32),
                    Value::VarChar(format!("{i}:{big_blob}")),
                ],
            )
            .unwrap();
        }
        tx.commit().unwrap();

        // Truncate without checkpointing so recovery replays pre-truncate InsertSlot + TruncateTable.
        s.execute("TRUNCATE TABLE t").unwrap();

        // Insert new rows after TRUNCATE (also uncheckpointed).
        s.execute("INSERT INTO t VALUES (100, 1, 'after1'), (200, 2, 'after2')")
            .unwrap();
    }

    // 2. Reopen (replaying full WAL through TruncateTable + post-truncate inserts) and verify.
    {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        let SqlResult::Query { rows, .. } = s
            .execute("SELECT _row_id, id, tag, blob FROM t ORDER BY id")
            .unwrap()
        else {
            panic!("expected query");
        };
        assert_eq!(
            rows,
            vec![
                vec![
                    Value::UInt64(1),
                    Value::Int64(100),
                    Value::Int32(1),
                    Value::VarChar("after1".into()),
                ],
                vec![
                    Value::UInt64(2),
                    Value::Int64(200),
                    Value::Int32(2),
                    Value::VarChar("after2".into()),
                ],
            ]
        );
        // Secondary index must reflect only post-truncate rows.
        let SqlResult::Query { rows: idx_rows, .. } = s
            .execute("SELECT id FROM t WHERE tag = 1 ORDER BY id")
            .unwrap()
        else {
            panic!("expected query");
        };
        assert_eq!(idx_rows, vec![vec![Value::Int64(100)]]);

        // Truncate again and close immediately without inserting anything or checkpointing.
        s.execute("TRUNCATE TABLE t").unwrap();
    }

    // 3. Reopen after empty TRUNCATE, verify empty + clean reinsert + checkpoint.
    {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        let SqlResult::Query { rows, .. } = s.execute("SELECT COUNT(*) FROM t").unwrap() else {
            panic!("expected query");
        };
        assert_eq!(rows, vec![vec![Value::Int64(0)]]);
        let SqlResult::Query { rows: ins, .. } = s
            .execute("INSERT INTO t VALUES (7, 7, 'fresh') RETURNING _row_id, id")
            .unwrap()
        else {
            panic!("expected query");
        };
        assert_eq!(ins, vec![vec![Value::UInt64(1), Value::Int64(7)]]);
        db.checkpoint().unwrap();
    }

    // 4. Final reopen after checkpoint.
    {
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        let SqlResult::Query { rows, .. } = s.execute("SELECT id, blob FROM t").unwrap() else {
            panic!("expected query");
        };
        assert_eq!(
            rows,
            vec![vec![Value::Int64(7), Value::VarChar("fresh".into())]]
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn nested_array_ctas_checkpoint_and_wal_survive_rename_and_reopen() {
    use fdb::{CdcDdlEvent, CdcEntry, CdcSubscription, SqlResult, SqlSession};
    use std::sync::Arc;
    let dir = test_dir("array_rename");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 16,
        ..Default::default()
    };
    let query = "SELECT flags,nums,words,deep,extra FROM saved ORDER BY id";
    let (id, expected) = {
        let db = Arc::new(open_cdc_all_tables(&dir, cfg.clone()));
        let mut s = SqlSession::new(db.clone());
        s.execute_batch("CREATE TABLE a (id BIGINT PRIMARY KEY, flags BOOLEAN[] NOT NULL,nums BIGINT[][], words TEXT[][][], deep BIGINT[][][][]);
            BEGIN;
            INSERT INTO a VALUES (1,ARRAY[true,NULL,false,true], ARRAY[ARRAY[1,NULL],ARRAY[3]], ARRAY[ARRAY[ARRAY['x','a longer string',NULL]]], ARRAY[ARRAY[ARRAY[ARRAY[42]]]]);
            UPDATE a SET nums=ARRAY[ARRAY[5,6],ARRAY[]::BIGINT[]] WHERE id=1;
            COMMIT;
            ALTER TABLE a ADD COLUMN extra BIGINT[] DEFAULT ARRAY[3,4];
            CREATE TABLE copy AS SELECT * FROM a").unwrap();
        let id = db.table_id("a").unwrap();
        db.create_cdc_slot("arrays", 1, CdcSubscription::tables([id]))
            .unwrap();
        db.checkpoint().unwrap();
        let p = s.prepare("SELECT * FROM a").unwrap();
        assert!(s.execute("ALTER TABLE a RENAME TO copy").is_err());
        s.execute("ALTER TABLE a RENAME TO saved").unwrap();
        assert!(s.execute_prepared(&p, &[]).is_err());
        s.execute("INSERT INTO saved SELECT 2, ARRAY[]::BOOLEAN[], NULL::BIGINT[][], NULL::TEXT[][][],
           ARRAY[ARRAY[ARRAY[ARRAY(SELECT x FROM generate_series(1,3000) AS g(x) ORDER BY x)]]],NULL::BIGINT[]").unwrap();
        let result = s.execute(query).unwrap();
        let SqlResult::Query { ref rows, .. } = result else {
            panic!()
        };
        assert_eq!(rows.len(), 2);
        let SqlResult::Query { rows: copy, .. } = s
            .execute("SELECT flags,nums,words,deep,extra FROM copy")
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(rows[0], copy[0]);
        (id, rows.clone())
    };
    for _ in 0..2 {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        assert_eq!(db.table_id("saved").unwrap(), id);
        assert!(db.table_id("a").is_err());
        let mut s = SqlSession::new(db.clone());
        let SqlResult::Query { rows, .. } = s.execute(query).unwrap() else {
            panic!()
        };
        assert_eq!(rows, expected);
        let SqlResult::Query { rows, .. } = s
            .execute("SELECT deep[1][1][1][3000] FROM saved WHERE _row_id=2")
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(rows, vec![vec![Value::Int64(3000)]]);
        let mut reader = db.open_cdc_reader(1, Some(vec![id])).unwrap();
        let mut renamed = false;
        while let Some(b) = reader.next_batch().unwrap() {
            for e in b.entries {
                if let CdcEntry::Ddl(CdcDdlEvent::RenameTable {
                    old_name,
                    new_name,
                    schema_version,
                    ..
                }) = e
                {
                    assert_eq!(
                        (old_name, new_name, schema_version),
                        ("a".into(), "saved".into(), 3)
                    );
                    renamed = true;
                }
            }
        }
        assert!(renamed);
        db.open_cdc_slot("arrays").unwrap();
        db.checkpoint().unwrap();
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn session_files_unlink_on_drop_and_only_valid_orphans_are_swept_on_open() {
    use std::sync::Arc;
    let dir = test_dir("temp_cleanup");
    let path = {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = fdb::SqlSession::new(db.clone());
        s.execute("CREATE TEMP TABLE private_data AS SELECT ARRAY[1,NULL] AS a")
            .unwrap();
        db.checkpoint().unwrap();
        let path = std::fs::read_dir(db.spill_manager().dir())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|s| s == "pax"))
            .unwrap();
        assert!(db.memory_manager().used_bytes() > 0);
        drop(s);
        assert!(!path.exists());
        assert_eq!(db.memory_manager().used_bytes(), 0);
        assert_eq!(db.spill_manager().active_spill_bytes(), 0);
        path
    };
    std::fs::write(&path, b"abandoned session").unwrap();
    let unrelated = path.with_file_name("t_a_2.pax");
    std::fs::write(&unrelated, b"unrelated").unwrap();
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    assert!(!db.table_exists("private_data"));
    assert!(!path.exists());
    assert!(unrelated.exists());
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn materialized_view_preserves_nested_arrays_on_seed_update_and_reopen() {
    use fdb::{SqlResult, SqlSession};
    use std::sync::Arc;
    let dir = test_dir("array_view");
    let check = |s: &mut SqlSession| {
        let SqlResult::Query { rows, .. } =
            s.execute("SELECT a FROM projected ORDER BY id").unwrap()
        else {
            panic!()
        };
        let SqlResult::Query { rows: expected, .. } =
            s.execute("SELECT a FROM source_data ORDER BY id").unwrap()
        else {
            panic!()
        };
        assert_eq!(rows, expected);
    };
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(db.clone());
        s.execute_batch(
            "CREATE TABLE source_data(id BIGINT, a TEXT[][]);
            INSERT INTO source_data VALUES (1, ARRAY[ARRAY['x',NULL]]);
            CREATE MATERIALIZED VIEW projected AS SELECT id, a FROM source_data",
        )
        .unwrap();
        check(&mut s);
        s.execute_batch(
            "UPDATE source_data SET a=ARRAY[ARRAY['a','b'], ARRAY[]::TEXT[]];
            INSERT INTO source_data VALUES (2,NULL)",
        )
        .unwrap();
        check(&mut s);
        db.checkpoint().unwrap();
    }
    {
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        check(&mut SqlSession::new(db));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// FI-27: continuous overlapping read snapshots (`SqlBatchStream` + `OwnedTransaction`) do not
/// block WAL truncation during `checkpoint()`, keeping `wal.log` bounded across sustained writes
/// while preserving exact MVCC visibility.
#[test]
fn overlapping_read_snapshots_do_not_block_wal_truncation() {
    use fdb::{SqlResult, SqlSession};
    use std::sync::Arc;

    let dir = test_dir("fi27_wal_dos");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "events",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("pad", DataType::VarChar, false),
            ],
        )
        .unwrap();

    let reader_sess = SqlSession::new(Arc::clone(&db));
    let mut held_ro = db.begin_owned_txn();
    let mut next_id = 0i64;
    let payload = "x".repeat(512);

    for round in 0..20 {
        // Keep an overlapping half-consumed SqlBatchStream AND an explicit read-only transaction
        // open across each batch of writes + checkpoint.
        let mut stream = if next_id > 0 {
            let mut s = reader_sess
                .execute_stream("SELECT id, pad FROM events")
                .unwrap();
            assert!(s.next_batch().unwrap().is_ok());
            Some(s)
        } else {
            None
        };
        let expected_ro_count = next_id;
        // Start a new overlapping read txn before closing the older one so at least one read
        // snapshot is ALWAYS active at every instant.
        let next_ro = db.begin_owned_txn();
        assert_eq!(
            held_ro
                .scan_all_arrow(tid, None)
                .unwrap()
                .iter()
                .map(|b| b.filter_visible().unwrap().num_rows())
                .sum::<usize>() as i64,
            if round == 0 {
                0
            } else {
                expected_ro_count - 100
            }
        );
        held_ro.finish_readonly().unwrap();
        held_ro = next_ro;

        for _ in 0..100 {
            let mut tx = db.begin_txn();
            tx.insert(
                tid,
                vec![Value::Int64(next_id), Value::VarChar(payload.clone())],
            )
            .unwrap();
            tx.commit().unwrap();
            next_id += 1;
        }

        let outcome = db.checkpoint_with_outcome().unwrap();
        assert!(
            outcome.wal_truncated,
            "round {round}: read-only snapshots must not prevent WAL truncation"
        );
        let wal_len = std::fs::metadata(dir.join("wal.log")).unwrap().len();
        assert!(
            wal_len < 64 * 1024,
            "round {round}: wal.log should stay small after truncating checkpoint, got {wal_len} bytes"
        );
        drop(stream.take());
    }

    // Verify MVCC visibility of `held_ro` (from before the last 100 inserts) vs latest state.
    let ro_rows: usize = held_ro
        .scan_all_arrow(tid, None)
        .unwrap()
        .iter()
        .map(|b| b.filter_visible().unwrap().num_rows())
        .sum();
    assert_eq!(ro_rows as i64, next_id - 100);
    held_ro.finish_readonly().unwrap();

    let mut verify_sess = SqlSession::new(Arc::clone(&db));
    let SqlResult::Query { rows, .. } = verify_sess.execute("SELECT COUNT(*) FROM events").unwrap()
    else {
        panic!();
    };
    assert_eq!(rows, vec![vec![Value::Int64(next_id)]]);
    drop(verify_sess);
    drop(reader_sess);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// FI-27: a transaction that starts read-only, survives a truncating checkpoint, and then upgrades
/// to a writer recovers cleanly on both commit-then-crash and crash-before-commit.
#[test]
fn read_then_write_upgrade_across_wal_truncation_recovers_cleanly() {
    use std::process::Command;

    for commit_after_upgrade in [true, false] {
        let dir = test_dir(&format!("fi27_upgrade_{commit_after_upgrade}"));
        let cfg = DbConfig {
            sync_on_commit: true,
            ..Default::default()
        };
        let tid = {
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db
                .create_table(
                    "t",
                    vec![
                        ColumnDef::new("id", DataType::Int64, false),
                        ColumnDef::new("v", DataType::VarChar, false),
                    ],
                )
                .unwrap();
            let mut seed = db.begin_txn();
            seed.insert(tid, vec![Value::Int64(1), Value::VarChar("seed".into())])
                .unwrap();
            seed.commit().unwrap();

            // 1. Begin txn read-only.
            let mut upgrader = db.begin_txn();
            assert_eq!(upgrader.scan_all_arrow(tid, None).unwrap().len(), 1);

            // 2. Checkpoint truncates WAL while `upgrader` is still read-only.
            let ck1 = db.checkpoint_with_outcome().unwrap();
            assert!(ck1.wal_truncated);

            // 3. Upgrade `upgrader` to a writer after WAL truncation.
            upgrader
                .insert(
                    tid,
                    vec![Value::Int64(2), Value::VarChar("upgraded".into())],
                )
                .unwrap();

            // Now `upgrader` IS an active writer: checkpoint must NOT truncate WAL.
            let ck2 = db.checkpoint_with_outcome().unwrap();
            assert!(!ck2.wal_truncated);

            if commit_after_upgrade {
                upgrader.commit().unwrap();
                // Simulate crash right after commit (no post-commit checkpoint).
                drop(db);
            } else {
                // Simulate crash BEFORE `upgrader` commits by copying files while `upgrader` is
                // still active and uncommitted (without calling Drop/abort on the copy).
                let crash_dir = test_dir("fi27_upgrade_crash_copy");
                std::fs::create_dir_all(&crash_dir).unwrap();
                for entry in std::fs::read_dir(&dir).unwrap() {
                    let entry = entry.unwrap();
                    let name = entry.file_name();
                    if name == "fdb.lock" || entry.file_type().unwrap().is_dir() {
                        continue;
                    }
                    std::fs::copy(entry.path(), crash_dir.join(name)).unwrap();
                }
                upgrader.abort().unwrap();
                drop(db);
                // Reopen the crashed snapshot and verify uncommitted write is rolled back.
                let recovered = Database::open(&crash_dir, cfg.clone()).unwrap();
                let r = recovered.begin_txn();
                let rows: usize = r
                    .scan_all_arrow(tid, None)
                    .unwrap()
                    .iter()
                    .map(|b| b.filter_visible().unwrap().num_rows())
                    .sum();
                assert_eq!(rows, 1, "uncommitted upgraded write must not survive crash");
                drop(r);
                recovered.checkpoint().unwrap();
                drop(recovered);
                let out = Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
                    .args([crash_dir.to_str().unwrap(), "verify"])
                    .output()
                    .unwrap();
                assert!(
                    out.status.success(),
                    "{}",
                    String::from_utf8_lossy(&out.stderr)
                );
                std::fs::remove_dir_all(&crash_dir).unwrap();
                std::fs::remove_dir_all(&dir).unwrap();
                continue;
            }
            tid
        };

        // Reopen committed crash copy: upgraded row MUST be durably present.
        let recovered = Database::open(&dir, cfg.clone()).unwrap();
        let r = recovered.begin_txn();
        let rows: usize = r
            .scan_all_arrow(tid, None)
            .unwrap()
            .iter()
            .map(|b| b.filter_visible().unwrap().num_rows())
            .sum();
        assert_eq!(rows, 2, "committed upgraded write must survive crash");
        drop(r);
        recovered.checkpoint().unwrap();
        drop(recovered);
        let out = Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
            .args([dir.to_str().unwrap(), "verify"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// FI-27: deferred `drop_index`, `drop_table` (with overflow pages + secondary indexes), and
/// `drop_subscription(..., OnDrop::Drop)` succeed while read snapshots and unrelated writers are
/// open, pass `pax-inspect verify` before and after crash recovery, and leak zero pages.
#[test]
fn deferred_drops_recover_and_reclaim_without_leaks() {
    use fdb::{DatabaseSource, OnDrop, ReplicationScope, SubscriptionOptions};
    use std::process::Command;
    use std::sync::Arc;

    let dir = test_dir("fi27_deferred_drops");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };

    // --- 1. Deferred drop_index + deferred drop_table with overflow pages + crash before reclaim ---
    let crash_dir = test_dir("fi27_deferred_crash");
    {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let (t1, _) = db
            .create_table_with_indexes(
                "t1",
                vec![
                    ColumnDef::new("id", DataType::Int64, false),
                    ColumnDef::new("k", DataType::Int64, false),
                    ColumnDef::new("blob", DataType::VarChar, false),
                ],
                vec![
                    ("t1_pk".into(), vec![0], true, true),
                    ("t1_k".into(), vec![1], false, false),
                ],
            )
            .unwrap();
        let t2 = db
            .create_table("t2", vec![ColumnDef::new("id", DataType::Int64, false)])
            .unwrap();

        // Populate enough overflow varlen rows so t1 and its indexes occupy many pages.
        let big = "z".repeat(12_000);
        {
            let mut tx = db.begin_txn();
            for i in 0..40i64 {
                tx.insert(
                    t1,
                    vec![
                        Value::Int64(i),
                        Value::Int64(i % 7),
                        Value::VarChar(big.clone()),
                    ],
                )
                .unwrap();
            }
            tx.insert(t2, vec![Value::Int64(1)]).unwrap();
            tx.commit().unwrap();
        }
        let allocated_before = db.stats().total_pages_allocated;
        assert!(allocated_before > 20);

        // Open a read snapshot AND an active writer on UNRELATED table `t2`.
        let reader = db.begin_owned_txn();
        let mut unrelated_writer = db.begin_owned_txn();
        unrelated_writer.insert(t2, vec![Value::Int64(2)]).unwrap();

        // Both `drop_index` and `drop_table` succeed immediately despite open reader & t2 writer!
        db.drop_index("t1_k").unwrap();
        assert!(!db.index_exists("t1_k"));
        db.drop_table("t1").unwrap();
        assert!(!db.table_exists("t1"));
        // Physical pages are still deferred while `reader` is open.
        assert_eq!(db.stats().size.free_data_bytes, 0);

        // Unrelated writer commits; checkpoint truncates WAL even though `pending_drops` is
        // persisted on Page 1 (because `reader` is still open).
        unrelated_writer.commit().unwrap();
        let ck = db.checkpoint_with_outcome().unwrap();
        assert!(ck.wal_truncated);

        // Snapshot files for crash-before-reclaim verification while `reader` is STILL active.
        std::fs::create_dir_all(&crash_dir).unwrap();
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name();
            if name == "fdb.lock" || entry.file_type().unwrap().is_dir() {
                continue;
            }
            std::fs::copy(entry.path(), crash_dir.join(name)).unwrap();
        }
        // `pax-inspect verify` recognizes `pending_drops` cleanly even BEFORE reopen!
        let pre_out = Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
            .args([crash_dir.to_str().unwrap(), "verify"])
            .output()
            .unwrap();
        assert!(
            pre_out.status.success(),
            "pax-inspect verify failed before reopen: {}",
            String::from_utf8_lossy(&pre_out.stderr)
        );

        // In the live DB, closing `reader` + checkpoint reclaims every page of `t1` and its indexes!
        reader.finish_readonly().unwrap();
        db.checkpoint().unwrap();
        let free_after = db.stats().size.free_data_bytes;
        assert!(
            free_after >= (allocated_before as u64 - 4) * 8192,
            "expected almost all pages freed, got free_data_bytes={free_after} of {} pages",
            allocated_before
        );
        drop(db);
    }

    // Reopen the crashed snapshot (before reclamation): `Database::open` reclaims all pending drops!
    {
        let recovered = Database::open(&crash_dir, cfg.clone()).unwrap();
        assert!(!recovered.table_exists("t1"));
        assert!(recovered.table_exists("t2"));
        assert!(
            recovered.stats().size.free_data_bytes > 10 * 8192,
            "Database::open must reclaim persisted pending_drops immediately"
        );
        // Simulate a SECOND crash right after reopen reclamation (before checkpoint) and reopen again!
        drop(recovered);
    }
    {
        let recovered2 = Database::open(&crash_dir, cfg.clone()).unwrap();
        assert!(!recovered2.table_exists("t1"));
        assert!(recovered2.table_exists("t2"));
        recovered2.checkpoint().unwrap();
        drop(recovered2);
    }
    for check_dir in [&dir, &crash_dir] {
        let out = Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
            .args([check_dir.to_str().unwrap(), "verify"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "pax-inspect verify failed on {}: {}",
            check_dir.display(),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    std::fs::remove_dir_all(&crash_dir).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();

    // --- 2. `drop_subscription(..., OnDrop::Drop)` succeeds with active read snapshots ---
    let src_dir = test_dir("fi27_sub_src");
    let dst_dir = test_dir("fi27_sub_dst");
    {
        let src = Arc::new(Database::open(&src_dir, cfg.clone()).unwrap());
        let st = src
            .create_table(
                "join_tmp",
                vec![ColumnDef::new("id", DataType::Int64, false)],
            )
            .unwrap();
        let mut tx = src.begin_txn();
        tx.insert(st, vec![Value::Int64(42)]).unwrap();
        tx.commit().unwrap();

        let dst = Arc::new(Database::open(&dst_dir, cfg.clone()).unwrap());
        let other = dst
            .create_table(
                "other_space",
                vec![ColumnDef::new("id", DataType::Int64, false)],
            )
            .unwrap();
        let mut tx = dst.begin_txn();
        tx.insert(other, vec![Value::Int64(1)]).unwrap();
        tx.commit().unwrap();

        let sub = dst
            .create_subscription(
                "join_sub",
                Box::new(DatabaseSource::new(Arc::clone(&src))),
                SubscriptionOptions::new(ReplicationScope::AllTables),
            )
            .unwrap();
        drop(sub);

        // Hold an active read snapshot AND an active writer on `other_space`: dropping the
        // subscription with `OnDrop::Drop` succeeds immediately without retries!
        let ro = dst.begin_owned_txn();
        let mut other_w = dst.begin_owned_txn();
        other_w.insert(other, vec![Value::Int64(2)]).unwrap();

        dst.drop_subscription("join_sub", OnDrop::Drop).unwrap();
        assert!(!dst.table_exists("join_tmp"));

        other_w.commit().unwrap();
        ro.finish_readonly().unwrap();
        dst.checkpoint().unwrap();
        drop(dst);
        drop(src);
    }
    std::fs::remove_dir_all(&src_dir).unwrap();
    std::fs::remove_dir_all(&dst_dir).unwrap();
}
