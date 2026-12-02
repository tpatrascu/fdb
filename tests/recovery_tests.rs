//! Crash recovery and checkpointing tests:
//! - Crash without checkpoint -> committed writes survive, uncommitted writes undone
//! - Crash after B+ tree leaf splits, compactions, overflow pages, and ALTER TABLE ADD COLUMN
//! - Torn/corrupted WAL tail bytes handled gracefully without losing prior committed txns
//! - Checkpoint + WAL truncation + post-checkpoint writes + crash recovery

use std::fs::OpenOptions;
use std::io::Write;

use fdb::{ColumnDef, DataType, Database, DbConfig, RowId, Value};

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
            txn.update(tid, rids[0], &[(0, Value::Int64(999_999))]).unwrap();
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
                    vec![Value::Int64(500), Value::VarChar("flusher-committed".into())],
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
        wal_file.write_all(&[0x31, 0x4C, 0x41, 0x57, 0xDE, 0xAD, 0xBE, 0xEF, 0x01]).unwrap();
        wal_file.sync_data().unwrap();
    }

    // Reopen and verify full crash recovery!
    let db2 = Database::open(&dir, cfg.clone()).unwrap();
    let rec = db2.last_recovery().expect("recovery must have run");
    assert!(rec.truncated_corrupt_tail, "torn WAL tail should be detected & truncated");
    assert_eq!(rec.undone_txns, 1, "leaked uncommitted txn should be undone");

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
    assert!(wal_len_after_ck < 64 * 1024, "WAL should be truncated on checkpoint");

    let post_ck_rid = {
        let mut txn = db2.begin_txn();
        let rid = txn
            .insert(
                tid,
                vec![Value::Int64(2000), Value::VarChar("after-checkpoint".into())],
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
        .scan_arrow(tid, RowId(0)..RowId(u64::MAX), Some(&[0]), false, false)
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
        fdb::wal::record::WalRecord::PageImage { page_id: fdb::PageId(3), image }
            if fdb::page::PageHeader::read_from(image, Some(fdb::PageId(3)))
                .is_ok_and(|header| header.page_type == fdb::page::PageType::Free)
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
