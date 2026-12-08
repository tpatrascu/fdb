//! End-to-end integration tests for Layer 2: Pure Z-Set Logical CDC Log (`src/cdc/`).
//!
//! Covers:
//! 1. Pure Feldera-style Z-set semantics (INSERT/UPDATE/DELETE, self-cancellation,
//!    same-txn folding, multi-table commits, `total_cmp` floats, NULLs, overflow varlen)
//! 2. Chunked large transactions (> `wal_chunk_rows`) & crash recovery without checkpoint
//! 3. DDL events (`CreateTable`, `AddColumn`, `DropTable`), `normalize_delta_to_schema`,
//!    and decoding historical deltas after `DROP TABLE` + reopen
//! 4. Concurrent group-commit writers + blocking `CdcReader::next_batch_blocking` tailers
//!    + clean wakeup on `Database` drop
//! 5. Gap-free `create_cdc_slot_with_snapshot` + live tail equivalence under concurrent writers
//! 6. Segment rotation, sparse timestamp seek, GC decoupled from `VACUUM`, `ack_cdc_slot`
//!    reclamation, and `max_retention_bytes` eviction -> `Error::CdcSlotExpired`

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use fdb::cdc::codec::normalize_delta_to_schema;
use fdb::dbsp::AbelianGroup;
use fdb::{
    ArrowZSetBatch, CdcBatch, CdcConfig, CdcDdlEvent, CdcEntry, ColumnDef, DataType, Database,
    DbConfig, Error, GroupCommitConfig, RowTuple, TableId, Value, ZSet, values_to_tuple,
};

fn test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_cdc_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn delta_to_zset(batch: &fdb::ExecBatch) -> ZSet<RowTuple> {
    let az = ArrowZSetBatch::new(batch.batch.clone(), batch.weights.clone().unwrap()).unwrap();
    az.to_zset().unwrap()
}

fn snapshot_table_zset(db: &Database, tid: TableId) -> ZSet<RowTuple> {
    let txn = db.begin_txn();
    let mut z = ZSet::new();
    for b in txn.scan_all_arrow(tid, None).unwrap() {
        z.add_assign(
            &ArrowZSetBatch::from_unweighted(b.into_record_batch())
                .to_zset()
                .unwrap(),
        );
    }
    z
}

#[test]
fn pure_zset_semantics_cancellation_folding_floats_nulls_and_overflow() {
    let dir = test_dir("pure_zset_semantics");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();

    let t1 = db
        .create_table(
            "items",
            vec![
                ColumnDef::new("f", DataType::Float64, true),
                ColumnDef::new("s", DataType::VarChar, true),
                ColumnDef::new("b", DataType::VarBytes, true),
            ],
        )
        .unwrap();
    let t2 = db
        .create_table("aux", vec![ColumnDef::new("k", DataType::Int64, false)])
        .unwrap();

    let big_str = "S".repeat(2048); // forces overflow pages (> 8192 / 8)
    let big_bin = vec![0xCDu8; 2500];

    // Txn 1: INSERT with -0.0, +0.0, NaN, NULL, and overflow VarChar/VarBytes
    let (r_neg_zero, r_big, r_cancel_later) = {
        let mut tx = db.begin_txn();
        let r1 = tx
            .insert(
                t1,
                vec![
                    Value::Float64(-0.0),
                    Value::Null,
                    Value::VarBytes(vec![1, 2]),
                ],
            )
            .unwrap();
        tx.insert(
            t1,
            vec![
                Value::Float64(0.0),
                Value::Null,
                Value::VarBytes(vec![1, 2]),
            ],
        )
        .unwrap();
        tx.insert(
            t1,
            vec![
                Value::Float64(f64::NAN),
                Value::VarChar(big_str.clone()),
                Value::VarBytes(big_bin.clone()),
            ],
        )
        .unwrap();
        let r_big = tx
            .insert(
                t1,
                vec![
                    Value::Null,
                    Value::VarChar(big_str.clone()),
                    Value::VarBytes(big_bin.clone()),
                ],
            )
            .unwrap();
        let r_c = tx.insert(t2, vec![Value::Int64(10)]).unwrap();
        tx.commit().unwrap();
        (r1, r_big, r_c)
    };

    // Txn 2: UPDATE + same-txn INSERT+UPDATE folding + same-txn INSERT+DELETE self-cancellation
    {
        let mut tx = db.begin_txn();
        // Update existing -0.0 row to 42.5 -> emits (-1, -0.0) and (+1, 42.5)
        tx.update(t1, r_neg_zero, &[(0, Value::Float64(42.5))])
            .unwrap();
        // Insert then update in same txn -> folds to ONLY (+1, new_val)
        let r_fold = tx
            .insert(
                t1,
                vec![
                    Value::Float64(1.0),
                    Value::VarChar("before".into()),
                    Value::Null,
                ],
            )
            .unwrap();
        tx.update(t1, r_fold, &[(1, Value::VarChar("after".into()))])
            .unwrap();
        // Insert then delete in same txn -> cancels completely to 0!
        let r_ghost = tx
            .insert(
                t1,
                vec![
                    Value::Float64(999.0),
                    Value::VarChar("ghost".into()),
                    Value::Null,
                ],
            )
            .unwrap();
        tx.delete(t1, r_ghost).unwrap();
        // Delete overflow row
        tx.delete(t1, r_big).unwrap();
        // Delete from t2 -> multi-table commit
        tx.delete(t2, r_cancel_later).unwrap();
        tx.commit().unwrap();
    }

    // Txn 3: Pure self-cancelling transaction -> should emit NO CDC batch at all!
    let ts_cancel = {
        let mut tx = db.begin_txn();
        let r = tx.insert(t2, vec![Value::Int64(777)]).unwrap();
        tx.delete(t2, r).unwrap();
        tx.commit().unwrap()
    };

    // Txn 4: Aborted transaction -> must NOT appear in CDC
    {
        let mut tx = db.begin_txn();
        tx.insert(t2, vec![Value::Int64(888)]).unwrap();
        tx.abort().unwrap();
    }

    // Read full CDC stream and reconstruct both tables purely by summing Z-set deltas!
    let mut reader = db.open_cdc_reader(1, None).unwrap();
    let mut batches = Vec::new();
    while let Some(b) = reader.next_batch().unwrap() {
        batches.push(b);
    }

    // Strict monotonic commit_ts, and self-cancelling txn emitted no frame.
    for w in batches.windows(2) {
        assert!(w[0].commit_ts < w[1].commit_ts);
    }
    assert!(!batches.iter().any(|b| b.commit_ts == ts_cancel));

    // Verify 2 CreateTable DDLs + 2 data batches = 4 total frames
    assert_eq!(batches.len(), 4);
    assert!(matches!(
        &batches[0].entries[0],
        CdcEntry::Ddl(CdcDdlEvent::CreateTable { table_id, .. }) if *table_id == t1
    ));
    assert!(matches!(
        &batches[1].entries[0],
        CdcEntry::Ddl(CdcDdlEvent::CreateTable { table_id, .. }) if *table_id == t2
    ));

    // Check Txn 2 folded delta directly: no "before", no "ghost", no zero weights!
    let txn2_t1 = match &batches[3].entries[0] {
        CdcEntry::ZSetDelta {
            table_id, delta, ..
        } => {
            assert_eq!(*table_id, t1);
            // Column names preserved, no `_row_id` or `_weight` column in RecordBatch
            assert_eq!(delta.num_columns(), 3);
            assert_eq!(delta.batch.schema().field(0).name(), "f");
            assert_eq!(delta.batch.schema().field(1).name(), "s");
            assert_eq!(delta.batch.schema().field(2).name(), "b");
            assert!(!delta.weights_slice().unwrap().contains(&0));
            delta_to_zset(delta)
        }
        other => panic!("expected ZSetDelta, got {other:?}"),
    };
    assert_eq!(
        txn2_t1.weight(&values_to_tuple(&[
            Value::Float64(1.0),
            Value::VarChar("before".into()),
            Value::Null,
        ])),
        0
    );
    assert_eq!(
        txn2_t1.weight(&values_to_tuple(&[
            Value::Float64(1.0),
            Value::VarChar("after".into()),
            Value::Null,
        ])),
        1
    );
    assert_eq!(
        txn2_t1.weight(&values_to_tuple(&[
            Value::Float64(999.0),
            Value::VarChar("ghost".into()),
            Value::Null,
        ])),
        0
    );

    // Sum all CDC ZSetDeltas per table and assert exact equality with full MVCC snapshot!
    let mut recon_t1 = ZSet::new();
    let mut recon_t2 = ZSet::new();
    for b in &batches {
        for e in &b.entries {
            if let CdcEntry::ZSetDelta {
                table_id, delta, ..
            } = e
            {
                if *table_id == t1 {
                    recon_t1.add_assign(&delta_to_zset(delta));
                } else if *table_id == t2 {
                    recon_t2.add_assign(&delta_to_zset(delta));
                }
            }
        }
    }
    assert_eq!(recon_t1, snapshot_table_zset(&db, t1));
    assert_eq!(recon_t2, snapshot_table_zset(&db, t2));

    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn chunked_large_transaction_coalesces_and_survives_crash_recovery() {
    let dir = test_dir("chunked_large_txn");
    let cfg = DbConfig {
        page_size: 16_384,
        sync_on_commit: true,
        cdc: CdcConfig {
            wal_chunk_rows: 1024,
            ..Default::default()
        },
        ..Default::default()
    };

    const TOTAL_ROWS: i64 = 10_500; // 11 LogicalDeltaChunk records in WAL
    let tid = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "big",
                vec![
                    ColumnDef::new("id", DataType::Int64, false),
                    ColumnDef::new("tag", DataType::VarChar, false),
                ],
            )
            .unwrap();
        let mut tx = db.begin_txn();
        for i in 0..TOTAL_ROWS {
            tx.insert(tid, vec![Value::Int64(i), Value::VarChar(format!("r{i}"))])
                .unwrap();
        }
        tx.commit().unwrap();

        // Read back live: chunks must coalesce into a single ZSetDelta of 10,500 rows.
        let mut reader = db.open_cdc_reader(1, Some(vec![tid])).unwrap();
        let ddl = reader.next_batch().unwrap().unwrap();
        assert!(matches!(ddl.entries[0], CdcEntry::Ddl(_)));
        let data = reader.next_batch().unwrap().unwrap();
        assert_eq!(data.entries.len(), 1);
        match &data.entries[0] {
            CdcEntry::ZSetDelta { delta, .. } => {
                assert_eq!(delta.num_rows(), TOTAL_ROWS as usize);
                assert_eq!(
                    delta.weights_slice().unwrap().iter().sum::<i64>(),
                    TOTAL_ROWS
                );
            }
            other => panic!("expected ZSetDelta, got {other:?}"),
        }
        // Drop without checkpoint so reopen exercises WAL recovery too.
        tid
    };

    let db2 = Database::open(&dir, cfg).unwrap();
    let mut reader = db2.open_cdc_reader(1, Some(vec![tid])).unwrap();
    let _ddl = reader.next_batch().unwrap().unwrap();
    let data = reader.next_batch().unwrap().unwrap();
    assert_eq!(data.entries.len(), 1);
    match &data.entries[0] {
        CdcEntry::ZSetDelta { delta, .. } => {
            assert_eq!(delta.num_rows(), TOTAL_ROWS as usize);
            assert_eq!(delta_to_zset(delta), snapshot_table_zset(&db2, tid));
        }
        other => panic!("expected ZSetDelta, got {other:?}"),
    }

    drop(reader);
    drop(db2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ddl_events_schema_evolution_normalization_and_post_drop_history() {
    let dir = test_dir("ddl_and_drop_history");
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, v2_schema) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "evolving",
                vec![ColumnDef::new("id", DataType::Int64, false)],
            )
            .unwrap();
        let mut t1 = db.begin_txn();
        t1.insert(tid, vec![Value::Int64(1)]).unwrap();
        t1.commit().unwrap();

        let v2 = db
            .alter_table_add_column(
                tid,
                ColumnDef::new("label", DataType::VarChar, false)
                    .with_default(Value::VarChar("default_lbl".into())),
            )
            .unwrap();
        assert_eq!(v2, 2);
        let v2_schema = db.table_schema(tid).unwrap();

        let mut t2 = db.begin_txn();
        t2.insert(tid, vec![Value::Int64(2), Value::VarChar("custom".into())])
            .unwrap();
        t2.commit().unwrap();

        db.drop_table("evolving").unwrap();
        (tid, v2_schema)
    };

    // Reopen AFTER DROP TABLE: table is gone from CatalogData, yet every historical
    // DDL and ZSetDelta frame must still decode cleanly!
    let db2 = Database::open(&dir, cfg).unwrap();
    assert!(!db2.table_exists("evolving"));

    let mut reader = db2.open_cdc_reader(1, Some(vec![tid])).unwrap();
    let mut batches: Vec<CdcBatch> = Vec::new();
    while let Some(b) = reader.next_batch().unwrap() {
        batches.push(b);
    }

    // Expected sequence: CreateTable -> Insert(v1) -> AddColumn(v2) -> Insert(v2) -> DropTable
    assert_eq!(batches.len(), 5);
    assert!(matches!(
        &batches[0].entries[0],
        CdcEntry::Ddl(CdcDdlEvent::CreateTable { table_id, .. }) if *table_id == tid
    ));
    let v1_delta = match &batches[1].entries[0] {
        CdcEntry::ZSetDelta {
            schema_version,
            delta,
            ..
        } => {
            assert_eq!(*schema_version, 1);
            assert_eq!(delta.num_columns(), 1);
            // Local DDL name cache from CreateTable preserved column name "id"!
            assert_eq!(delta.batch.schema().field(0).name(), "id");
            delta.clone()
        }
        other => panic!("expected v1 delta, got {other:?}"),
    };
    assert!(matches!(
        &batches[2].entries[0],
        CdcEntry::Ddl(CdcDdlEvent::AddColumn {
            table_id,
            schema_version: 2,
            ..
        }) if *table_id == tid
    ));
    let v2_delta = match &batches[3].entries[0] {
        CdcEntry::ZSetDelta {
            schema_version,
            delta,
            ..
        } => {
            assert_eq!(*schema_version, 2);
            assert_eq!(delta.num_columns(), 2);
            assert_eq!(delta.batch.schema().field(1).name(), "label");
            delta.clone()
        }
        other => panic!("expected v2 delta, got {other:?}"),
    };
    assert!(matches!(
        &batches[4].entries[0],
        CdcEntry::Ddl(CdcDdlEvent::DropTable { table_id }) if *table_id == tid
    ));

    // Normalize v1 delta up to v2 schema and combine with v2 delta.
    let norm_v1 = normalize_delta_to_schema(v1_delta, &v2_schema).unwrap();
    let mut combined = delta_to_zset(&norm_v1);
    combined.add_assign(&delta_to_zset(&v2_delta));
    assert_eq!(
        combined.weight(&values_to_tuple(&[
            Value::Int64(1),
            Value::VarChar("default_lbl".into()),
        ])),
        1
    );
    assert_eq!(
        combined.weight(&values_to_tuple(&[
            Value::Int64(2),
            Value::VarChar("custom".into()),
        ])),
        1
    );

    // Reading starting mid-stream (skipping CreateTable) after DROP TABLE still decodes
    // self-describingly using positional names c0, c1.
    let mut mid_reader = db2
        .open_cdc_reader(batches[3].commit_ts, Some(vec![tid]))
        .unwrap();
    let mid_batch = mid_reader.next_batch().unwrap().unwrap();
    match &mid_batch.entries[0] {
        CdcEntry::ZSetDelta { delta, .. } => {
            assert_eq!(delta.num_columns(), 2);
            assert_eq!(delta.batch.schema().field(0).name(), "c0");
            assert_eq!(delta.batch.schema().field(1).name(), "c1");
        }
        other => panic!("expected ZSetDelta, got {other:?}"),
    }

    drop(mid_reader);
    drop(reader);
    drop(db2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_group_commit_writers_blocking_tailers_and_drop_wakeup() {
    let dir = test_dir("blocking_tailers");
    let cfg = DbConfig {
        page_size: 16_384,
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: true,
            max_delay_us: 150,
            max_batch_size: 16,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let tid = db
        .create_table(
            "stream",
            vec![
                ColumnDef::new("writer", DataType::Int32, false),
                ColumnDef::new("seq", DataType::Int64, false),
            ],
        )
        .unwrap();

    const WRITERS: usize = 4;
    const PER_WRITER: i64 = 40;
    const EXPECTED_TXNS: usize = WRITERS * PER_WRITER as usize;

    let start_ts = db.latest_commit_ts() + 1;
    let mut tailer_handles = Vec::new();
    for _ in 0..2 {
        let mut reader = db.open_cdc_reader(start_ts, Some(vec![tid])).unwrap();
        tailer_handles.push(thread::spawn(move || {
            let mut count = 0usize;
            let mut last_ts = 0u64;
            let mut total = ZSet::new();
            while let Some(batch) = reader
                .next_batch_blocking(Some(Duration::from_secs(10)))
                .unwrap()
            {
                assert!(batch.commit_ts > last_ts, "non-monotonic commit_ts");
                last_ts = batch.commit_ts;
                for entry in &batch.entries {
                    if let CdcEntry::ZSetDelta { delta, .. } = entry {
                        total.add_assign(&delta_to_zset(delta));
                    }
                }
                count += 1;
                if count == EXPECTED_TXNS {
                    break;
                }
            }
            (count, total, reader)
        }));
    }

    // Spawn 1 extra tailer that blocks indefinitely with timeout=None to verify clean wakeup on DB drop!
    let mut drop_waiter = db
        .open_cdc_reader(start_ts + EXPECTED_TXNS as u64 + 100, None)
        .unwrap();
    let drop_waiter_handle = thread::spawn(move || {
        // Blocks with timeout=None until Database is dropped!
        drop_waiter.next_batch_blocking(None).unwrap()
    });

    let barrier = Arc::new(Barrier::new(WRITERS));
    let mut writer_handles = Vec::new();
    for w in 0..WRITERS {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        writer_handles.push(thread::spawn(move || {
            barrier.wait();
            for seq in 0..PER_WRITER {
                let mut tx = db.begin_txn();
                tx.insert(tid, vec![Value::Int32(w as i32), Value::Int64(seq)])
                    .unwrap();
                tx.commit().unwrap();
            }
        }));
    }

    for h in writer_handles {
        h.join().unwrap();
    }
    let expected = snapshot_table_zset(&db, tid);
    for h in tailer_handles {
        let (cnt, z, _r) = h.join().unwrap();
        assert_eq!(cnt, EXPECTED_TXNS);
        assert_eq!(z, expected);
    }

    // Drop the last Arc<Database> -> Database::drop calls cdc.close() -> drop_waiter wakes and returns Ok(None)!
    drop(db);
    assert!(drop_waiter_handle.join().unwrap().is_none());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn gap_free_snapshot_plus_cdc_slot_tail_under_live_writes() {
    let dir = test_dir("snapshot_plus_tail");
    let cfg = DbConfig {
        page_size: 16_384,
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
            "ledger",
            vec![
                ColumnDef::new("acct", DataType::Int32, false),
                ColumnDef::new("delta", DataType::Int64, false),
            ],
        )
        .unwrap();

    // Seed some initial rows before concurrent traffic starts.
    for i in 0..20i64 {
        let mut tx = db.begin_txn();
        tx.insert(
            tid,
            vec![Value::Int32((i % 5) as i32), Value::Int64(i * 10)],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    let writers_done = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..4usize {
        let db = Arc::clone(&db);
        writers.push(thread::spawn(move || {
            let mut owned_rids = Vec::new();
            for step in 0..35i64 {
                let mut tx = db.begin_txn();
                let rid = tx
                    .insert(
                        tid,
                        vec![
                            Value::Int32((w as i32 + step as i32) % 7),
                            Value::Int64(step),
                        ],
                    )
                    .unwrap();
                if step % 3 == 0
                    && let Some(old_rid) = owned_rids.pop()
                {
                    let _ = tx.update(tid, old_rid, &[(1, Value::Int64(step * 100))]);
                } else if step % 5 == 0
                    && let Some(del_rid) = owned_rids.pop()
                {
                    let _ = tx.delete(tid, del_rid);
                } else {
                    owned_rids.push(rid);
                }
                tx.commit().unwrap();
            }
        }));
    }

    // Mid-flight: atomically take snapshot + create aligned CDC slot!
    thread::sleep(Duration::from_millis(5));
    let (slot, snap_txn) = db
        .create_cdc_slot_with_snapshot("sync_consumer", Some(vec![tid]))
        .unwrap();
    assert_eq!(slot.acked_commit_ts, snap_txn.read_ts());

    // Scan the consistent MVCC snapshot while writers keep mutating the table.
    let mut reconstructed = ZSet::new();
    for b in snap_txn.scan_all_arrow(tid, None).unwrap() {
        reconstructed.add_assign(
            &ArrowZSetBatch::from_unweighted(b.into_record_batch())
                .to_zset()
                .unwrap(),
        );
    }
    snap_txn.finish_readonly().unwrap();

    // Wait for all live writers to complete, then drain the CDC slot from `snap.read_ts() + 1`.
    for h in writers {
        h.join().unwrap();
    }
    writers_done.store(true, Ordering::Release);

    let mut reader = db.open_cdc_slot("sync_consumer").unwrap();
    while let Some(batch) = reader.next_batch().unwrap() {
        assert!(batch.commit_ts > slot.acked_commit_ts);
        for entry in &batch.entries {
            if let CdcEntry::ZSetDelta { delta, .. } = entry {
                reconstructed.add_assign(&delta_to_zset(delta));
            }
        }
    }

    let final_state = snapshot_table_zset(&db, tid);
    assert_eq!(
        reconstructed, final_state,
        "snapshot(read_ts) + sum(cdc_deltas > read_ts) must equal final table state exactly!"
    );

    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn segment_rotation_sparse_seek_vacuum_decoupling_gc_and_slot_expiration() {
    let dir = test_dir("rotation_gc_expiry");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        cdc: CdcConfig {
            enabled: true,
            segment_size_bytes: 2048,
            max_retention_bytes: 20_480,
            wal_chunk_rows: 4096,
            sync_on_append: false,
        },
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let tid = db
        .create_table(
            "logs",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("payload", DataType::VarChar, false),
            ],
        )
        .unwrap();

    // Register a pinning slot before writing so we can test GC decoupling from VACUUM!
    let slot = db.create_cdc_slot("pin", 1, Some(vec![tid])).unwrap();
    assert_eq!(slot.acked_commit_ts, 0);

    // Write enough commits to force multiple segment rotations, and delete half of them.
    let mut commit_timestamps = Vec::new();
    for i in 0..40i64 {
        let mut tx = db.begin_txn();
        let rid = tx
            .insert(tid, vec![Value::Int64(i), Value::VarChar("p".repeat(300))])
            .unwrap();
        let ts = tx.commit().unwrap();
        commit_timestamps.push(ts);

        if i % 2 == 0 {
            let mut del = db.begin_txn();
            del.delete(tid, rid).unwrap();
            let dts = del.commit().unwrap();
            commit_timestamps.push(dts);
        }
    }

    let stats_before_vacuum = db.cdc_stats();
    assert!(
        stats_before_vacuum.segments >= 4,
        "expected multiple rotated segments, got {}",
        stats_before_vacuum.segments
    );

    // 1. VACUUM reclaims dead B+ tree slots immediately even while CDC slot "pin" lags at ts=0!
    let vac = db.vacuum(tid).unwrap();
    assert!(
        vac.slots_reclaimed > 0,
        "VACUUM must reclaim dead B+ tree slots regardless of lagging CDC slot"
    );

    // 2. Sparse timestamp seek: open ad-hoc reader at a middle commit_ts and verify exact suffix.
    let mid_idx = commit_timestamps.len() / 2;
    let mid_ts = commit_timestamps[mid_idx];
    let mut mid_reader = db.open_cdc_reader(mid_ts, Some(vec![tid])).unwrap();
    let mut seen_ts = Vec::new();
    while let Some(b) = mid_reader.next_batch().unwrap() {
        seen_ts.push(b.commit_ts);
    }
    assert_eq!(seen_ts, commit_timestamps[mid_idx..]);

    // 3. Advancing `ack_cdc_slot` deletes sealed segments <= acked_commit_ts!
    let last_ts = *commit_timestamps.last().unwrap();
    db.ack_cdc_slot("pin", last_ts).unwrap();
    let stats_after_ack = db.cdc_stats();
    assert!(
        stats_after_ack.segments < stats_before_vacuum.segments,
        "ack_cdc_slot must GC sealed segments"
    );
    assert!(stats_after_ack.segments_gc_deleted > 0);

    // 4. Test `max_retention_bytes` eviction -> abandoned slot receives `Error::CdcSlotExpired`!
    let abandoned_ts = db.latest_commit_ts() + 1;
    db.create_cdc_slot("abandoned", abandoned_ts, Some(vec![tid]))
        .unwrap();
    // Write far more than `max_retention_bytes` (20 KiB) without acking "abandoned".
    for i in 100..220i64 {
        let mut tx = db.begin_txn();
        tx.insert(tid, vec![Value::Int64(i), Value::VarChar("z".repeat(400))])
            .unwrap();
        tx.commit().unwrap();
    }
    let stats_capped = db.cdc_stats();
    assert!(
        stats_capped.min_available_commit_ts > abandoned_ts,
        "max_retention_bytes must evict oldest sealed segments"
    );
    assert!(matches!(
        db.open_cdc_slot("abandoned"),
        Err(Error::CdcSlotExpired { slot, .. }) if slot == "abandoned"
    ));

    // Drop slots and verify persistence across reopen.
    db.drop_cdc_slot("abandoned").unwrap();
    db.drop_cdc_slot("pin").unwrap();
    assert!(db.list_cdc_slots().is_empty());

    drop(mid_reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
