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

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use fdb::cdc::codec::{decode_cdc_entry, normalize_delta_to_schema};
use fdb::dbsp::AbelianGroup;
use fdb::wal::{manager::WalManager, record::WalRecord};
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
    const CHUNK_ROWS: usize = 4096;
    const TOTAL_ROWS: i64 = 15_000; // 4 LogicalDeltaChunk records: 4096 * 3 + 2712
    const EXPECTED_CHUNKS: usize = 4;
    const LAST_CHUNK_ROWS: usize = TOTAL_ROWS as usize - 3 * CHUNK_ROWS; // 2712
    let cfg = DbConfig {
        page_size: 16_384,
        sync_on_commit: true,
        cdc: CdcConfig {
            wal_chunk_rows: CHUNK_ROWS,
            // Pinned high on purpose: `wal_chunk_bytes` is enforced alongside `wal_chunk_rows`
            // and would halve chunks further if it bound first, making the exact chunk count
            // below hostage to an unrelated default. These rows are tiny, so the row bound is
            // the binding one and the chunk count is a direct assertion about `wal_chunk_rows`.
            wal_chunk_bytes: fdb::MAX_FRAME_PAYLOAD_LEN,
            ..Default::default()
        },
        ..Default::default()
    };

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

        // Read back live: chunks must coalesce into a single ZSetDelta of 15,000 rows.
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
        drop(reader);
        tid
    };

    // The coalescing assertions above hold identically for 1 chunk and for 11 --
    // `unpack_frame_entries` merges consecutive same-`(table_id, schema_version)` chunks, so
    // they cannot see whether chunking happened at all. Assert on the WAL records themselves.
    let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    assert!(tail.is_none(), "no torn tail: {tail:?}");
    let chunks: Vec<(u32, bool, &Vec<u8>)> = frames
        .iter()
        .filter_map(|frame| match &frame.record {
            WalRecord::LogicalDeltaChunk {
                seq,
                is_last,
                payload,
            } => Some((*seq, *is_last, payload)),
            _ => None,
        })
        .collect();
    assert_eq!(
        chunks.len(),
        EXPECTED_CHUNKS,
        "{TOTAL_ROWS} rows at wal_chunk_rows={CHUNK_ROWS} must split into \
         {EXPECTED_CHUNKS} LogicalDeltaChunk records"
    );
    for (i, (seq, is_last, _)) in chunks.iter().enumerate() {
        assert_eq!(*seq as usize, i, "LogicalDeltaChunk seq must be contiguous");
        assert_eq!(
            *is_last,
            i + 1 == EXPECTED_CHUNKS,
            "is_last must be set on chunk {} only",
            EXPECTED_CHUNKS - 1
        );
    }
    // Decode each chunk independently: the row split, not just the record count, is the
    // behaviour `wal_chunk_rows` promises.
    let chunk_rows: Vec<usize> = chunks
        .iter()
        .map(|(seq, _, payload)| {
            let mut input = payload.as_slice();
            match decode_cdc_entry(&mut input, |_, _| None).unwrap() {
                CdcEntry::ZSetDelta { delta, .. } => {
                    assert!(input.is_empty(), "chunk {seq} has trailing bytes");
                    delta.num_rows()
                }
                other => panic!("chunk {seq} must hold a ZSetDelta, got {other:?}"),
            }
        })
        .collect();
    assert_eq!(
        chunk_rows,
        vec![CHUNK_ROWS, CHUNK_ROWS, CHUNK_ROWS, LAST_CHUNK_ROWS],
        "every chunk but the last must be exactly wal_chunk_rows rows"
    );
    assert_eq!(chunk_rows.iter().sum::<usize>(), TOTAL_ROWS as usize);

    // Crash-recovery half. A clean drop + reopen no longer exercises chunk reassembly at all:
    // recovery materialises a frame only when its `commit_ts` is above the reopened `CdcLog`'s
    // watermark, and a clean reopen finds every frame already in `cdc/`. Deleting `cdc/` is what
    // forces the `wal.log` logical tail to be re-projected, so `recover()` really has to
    // reassemble the 4 chunks. (It also discards durable slots -- this test registers none.)
    std::fs::remove_dir_all(dir.join("cdc")).unwrap();

    let db2 = Database::open(&dir, cfg).unwrap();
    let rec = db2.last_recovery().expect("reopen must run recovery");
    let txn_frame_chunk_counts: Vec<usize> = rec
        .recovered_cdc_frames
        .iter()
        .filter_map(|f| match f {
            fdb::wal::recovery::RecoveredCdcFrame::Txn { chunks, .. } => Some(chunks.len()),
            fdb::wal::recovery::RecoveredCdcFrame::Ddl { .. } => None,
        })
        .collect();
    assert_eq!(
        txn_frame_chunk_counts,
        vec![EXPECTED_CHUNKS],
        "recovery must reassemble the transaction from its {EXPECTED_CHUNKS} chunks"
    );
    assert!(!db2.cdc_stats().degraded, "re-projection must succeed");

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
    // The CreateTable frame carries the v1 schema the v1 delta was recorded under, which is
    // exactly what `normalize_delta_to_schema` needs as `recorded_schema` below -- taken from
    // the stream itself rather than a local, since the table no longer exists in the catalog.
    let v1_schema = match &batches[0].entries[0] {
        CdcEntry::Ddl(CdcDdlEvent::CreateTable { table_id, schema }) => {
            assert_eq!(*table_id, tid);
            assert_eq!(schema.version, 1);
            schema.clone()
        }
        other => panic!("expected CreateTable, got {other:?}"),
    };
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
    let norm_v1 = normalize_delta_to_schema(v1_delta, &v1_schema, &v2_schema).unwrap();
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

/// The `seg_*.clog` files actually present in `<db_dir>/cdc`, sorted. GC progress counters are
/// in-memory, so only this can prove bytes really left the filesystem.
fn on_disk_segments(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join("cdc"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("seg_") && n.ends_with(".clog"))
        .collect();
    names.sort();
    names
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
            wal_chunk_bytes: fdb::DEFAULT_CDC_WAL_CHUNK_BYTES,
            max_txn_frame_bytes: fdb::MAX_FRAME_PAYLOAD_LEN,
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
    let disk_before_vacuum = on_disk_segments(&dir);
    assert_eq!(
        disk_before_vacuum.len(),
        stats_before_vacuum.segments,
        "cdc_stats().segments must match the files on disk"
    );

    // 1. VACUUM reclaims dead B+ tree slots immediately even while CDC slot "pin" lags at ts=0!
    let vac = db.vacuum(tid).unwrap();
    assert!(
        vac.slots_reclaimed > 0,
        "VACUUM must reclaim dead B+ tree slots regardless of lagging CDC slot"
    );
    // ...and must leave the CDC segments the lagging slot pins completely alone. Without the
    // on-disk comparison this half of "GC is decoupled from VACUUM" was never checked.
    let stats_after_vacuum = db.cdc_stats();
    assert_eq!(
        stats_after_vacuum.segments, stats_before_vacuum.segments,
        "VACUUM must not GC pinned CDC segments"
    );
    assert_eq!(
        stats_after_vacuum.segments_gc_deleted, stats_before_vacuum.segments_gc_deleted,
        "VACUUM must not delete any CDC segment (the retention cap already evicted {} \
         before this point)",
        stats_before_vacuum.segments_gc_deleted
    );
    assert_eq!(
        on_disk_segments(&dir),
        disk_before_vacuum,
        "VACUUM must leave the pinned .clog files byte-for-byte in place"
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
    let disk_before_ack = on_disk_segments(&dir);
    let gc_deleted_before_ack = db.cdc_stats().segments_gc_deleted;
    let last_ts = *commit_timestamps.last().unwrap();
    db.ack_cdc_slot("pin", last_ts).unwrap();
    let stats_after_ack = db.cdc_stats();
    assert!(
        stats_after_ack.segments < stats_before_vacuum.segments,
        "ack_cdc_slot must GC sealed segments"
    );
    assert!(stats_after_ack.segments_gc_deleted > 0);
    // The counters above are in-memory and advance even if every unlink failed, so name the
    // specific files that had to leave the filesystem (F-008).
    let disk_after_ack = on_disk_segments(&dir);
    let unlinked: Vec<&String> = disk_before_ack
        .iter()
        .filter(|n| !disk_after_ack.contains(n))
        .collect();
    assert!(
        !unlinked.is_empty(),
        "ack_cdc_slot must remove .clog files from disk, not just advance a counter \
         (before {disk_before_ack:?}, after {disk_after_ack:?})"
    );
    for name in &unlinked {
        assert!(
            !dir.join("cdc").join(name).exists(),
            "{name} must be gone from the filesystem"
        );
    }
    assert_eq!(
        disk_after_ack.len(),
        stats_after_ack.segments,
        "the surviving files on disk must match cdc_stats().segments"
    );
    assert_eq!(
        (stats_after_ack.segments_gc_deleted - gc_deleted_before_ack) as usize,
        unlinked.len(),
        "segments_gc_deleted must advance by exactly the number of files that left disk"
    );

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
    // Retention eviction must also really unlink, not just drop manifest entries.
    let disk_capped = on_disk_segments(&dir);
    assert!(
        disk_after_ack.iter().any(|n| !disk_capped.contains(n)),
        "max_retention_bytes must remove evicted .clog files from disk \
         (after ack {disk_after_ack:?}, capped {disk_capped:?})"
    );
    assert_eq!(
        disk_capped.len(),
        stats_capped.segments,
        "the surviving files on disk must match cdc_stats().segments"
    );
    assert!(matches!(
        db.open_cdc_slot("abandoned"),
        Err(Error::CdcSlotExpired { slot, .. }) if slot == "abandoned"
    ));

    // Drop slots and verify persistence across reopen.
    db.drop_cdc_slot("abandoned").unwrap();
    db.drop_cdc_slot("pin").unwrap();
    assert!(db.list_cdc_slots().is_empty());
    assert_eq!(
        db.cdc_stats().segments_gc_unlink_failures,
        0,
        "every GC unlink in this test must have actually succeeded"
    );
    assert_eq!(
        on_disk_segments(&dir).len(),
        db.cdc_stats().segments,
        "manifest and filesystem must still agree after dropping both slots"
    );

    drop(mid_reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------------------------
// 7. Byte-bounded logical-delta path (`wal_chunk_bytes`) and non-fatal CDC projection.
// ---------------------------------------------------------------------------------------------

fn wide_table(db: &Database, name: &str) -> TableId {
    db.create_table(
        name,
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("blob", DataType::VarBytes, false),
        ],
    )
    .unwrap()
}

/// `prepare_commit_deltas` runs before `execute_commit_stages`, so a transaction whose packed
/// `.clog` frame exceeds `cdc.max_txn_frame_bytes` must fail *pre-commit*: nothing reaches
/// `wal.log`, nothing becomes visible, and the database stays openable and non-degraded.
#[test]
fn oversized_transaction_fails_cleanly_pre_commit_and_the_database_reopens() {
    let dir = test_dir("oversized_txn_pre_commit");
    const FRAME_LIMIT: usize = 64 * 1024;
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        cdc: CdcConfig {
            wal_chunk_bytes: fdb::MIN_CDC_WAL_CHUNK_BYTES,
            max_txn_frame_bytes: FRAME_LIMIT,
            ..Default::default()
        },
        ..Default::default()
    };

    let db = Database::open(&dir, cfg.clone()).unwrap();
    let tid = wide_table(&db, "wide");

    let mut seed = db.begin_txn();
    let seed_row = seed
        .insert(tid, vec![Value::Int64(-1), Value::VarBytes(vec![1, 2, 3])])
        .unwrap();
    seed.commit().unwrap();
    let base_ts = db.latest_commit_ts();

    // 64 x 4 KiB blobs pack to ~256 KiB, four times the configured frame ceiling.
    let mut tx = db.begin_txn();
    let mut rejected_rows = Vec::new();
    for i in 0..64i64 {
        rejected_rows.push(
            tx.insert(
                tid,
                vec![Value::Int64(i), Value::VarBytes(vec![i as u8; 4096])],
            )
            .unwrap(),
        );
    }
    match tx.commit() {
        Err(Error::Unsupported(msg)) => {
            assert!(msg.contains(&FRAME_LIMIT.to_string()), "{msg}");
            assert!(msg.contains("max_txn_frame_bytes"), "{msg}");
        }
        other => panic!("expected Error::Unsupported, got {other:?}"),
    }

    // Nothing was committed: no commit_ts was consumed and no row version is visible.
    assert_eq!(db.latest_commit_ts(), base_ts);
    {
        let snap = db.begin_txn();
        assert!(snap.get(tid, seed_row).unwrap().is_some());
        for rid in &rejected_rows {
            assert!(snap.get(tid, *rid).unwrap().is_none());
        }
    }
    assert!(!db.cdc_stats().degraded);
    drop(db);

    // Nothing was ever appended, so the reopen is clean rather than degraded.
    let reopened = Database::open(&dir, cfg).unwrap();
    assert!(!reopened.cdc_stats().degraded);
    assert!(reopened.cdc_degradation().is_none());
    let snap = reopened.begin_txn();
    assert!(snap.get(tid, seed_row).unwrap().is_some());
    for rid in &rejected_rows {
        assert!(snap.get(tid, *rid).unwrap().is_none());
    }
    drop(snap);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression for the Critical finding: a durably-committed transaction whose CDC frame cannot
/// be projected must no longer wedge `Database::open`. The frame is skipped, the CDC log is
/// marked permanently degraded, later frames still project, and the base table stays readable.
#[test]
fn durably_committed_oversized_frame_no_longer_wedges_open() {
    let dir = test_dir("oversized_frame_reopen");
    let generous = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, big_rows) = {
        let db = Database::open(&dir, generous).unwrap();
        let tid = wide_table(&db, "wide");
        let mut tx = db.begin_txn();
        let mut big_rows = Vec::new();
        for i in 0..64i64 {
            big_rows.push(
                tx.insert(
                    tid,
                    vec![Value::Int64(i), Value::VarBytes(vec![i as u8; 4096])],
                )
                .unwrap(),
            );
        }
        tx.commit().unwrap();

        // A later, small transaction: its frame must still be projected after the big one fails.
        let mut tail = db.begin_txn();
        tail.insert(tid, vec![Value::Int64(777), Value::VarBytes(vec![9, 9])])
            .unwrap();
        tail.commit().unwrap();
        (tid, big_rows)
    };

    // Simulate the pre-fix state: the transaction is durably committed in `wal.log` (no
    // checkpoint ran) but its frame never reached `cdc/`, exactly as when Stage 3 failed.
    std::fs::remove_dir_all(dir.join("cdc")).unwrap();

    const FRAME_LIMIT: usize = 64 * 1024;
    let strict = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        cdc: CdcConfig {
            max_txn_frame_bytes: FRAME_LIMIT,
            ..Default::default()
        },
        ..Default::default()
    };
    // Pre-fix this propagated out of `open()` and the database could never be opened again.
    let db = Database::open(&dir, strict).unwrap();

    let stats = db.cdc_stats();
    assert!(stats.degraded, "projection failure must mark CDC degraded");
    assert!(
        !stats.degraded_retryable,
        "an oversized frame is a permanent per-frame defect"
    );
    let degradation = db.cdc_degradation().unwrap();
    assert!(!degradation.retryable);
    assert!(
        degradation.reason.contains(&FRAME_LIMIT.to_string()),
        "{}",
        degradation.reason
    );
    assert!(
        degradation.reason.contains("max_txn_frame_bytes"),
        "{}",
        degradation.reason
    );

    // The base table is intact: the rows were durably committed and WAL redo replayed them.
    {
        let snap = db.begin_txn();
        for rid in &big_rows {
            assert!(snap.get(tid, *rid).unwrap().is_some());
        }
    }

    // The DDL frame before and the small transaction after the skipped frame still projected.
    let mut reader = db.open_cdc_reader(1, None).unwrap();
    let ddl = reader.next_batch().unwrap().unwrap();
    assert!(matches!(ddl.entries[0], CdcEntry::Ddl(_)));
    let tail = reader.next_batch().unwrap().unwrap();
    assert_eq!(tail.commit_ts, degradation.at_commit_ts + 1);
    match &tail.entries[0] {
        CdcEntry::ZSetDelta { delta, .. } => {
            assert_eq!(delta.num_rows(), 1);
            assert_eq!(delta.weights_slice().unwrap().iter().sum::<i64>(), 1);
        }
        other => panic!("expected ZSetDelta, got {other:?}"),
    }
    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `wal_chunk_bytes` must bound every `LogicalDeltaChunk`, not just `wal_chunk_rows`: a few
/// dozen wide rows would otherwise pack into one multi-hundred-KiB (ultimately multi-GiB) chunk.
#[test]
fn wal_chunk_byte_budget_bounds_every_logical_delta_chunk() {
    let dir = test_dir("chunk_byte_budget");
    const CHUNK_BYTES: usize = 64 * 1024;
    const TOTAL_ROWS: i64 = 96;
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        cdc: CdcConfig {
            wal_chunk_rows: 4096, // never binds: the byte budget must
            wal_chunk_bytes: CHUNK_BYTES,
            ..Default::default()
        },
        ..Default::default()
    };

    let db = Database::open(&dir, cfg.clone()).unwrap();
    let tid = db
        .create_table(
            "wide",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("blob", DataType::VarBytes, false),
                ColumnDef::new("txt", DataType::VarChar, false),
            ],
        )
        .unwrap();

    let mut tx = db.begin_txn();
    for i in 0..TOTAL_ROWS {
        tx.insert(
            tid,
            vec![
                Value::Int64(i),
                Value::VarBytes(vec![i as u8; 3000]),
                Value::VarChar(format!("{i}-{}", "X".repeat(2000))),
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();

    // The chunks still coalesce into one logical Z-set delta for consumers.
    {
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
                assert_eq!(delta_to_zset(delta), snapshot_table_zset(&db, tid));
            }
            other => panic!("expected ZSetDelta, got {other:?}"),
        }
    }
    drop(db);

    let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    assert!(tail.is_none());
    let chunks: Vec<(u32, bool, usize)> = frames
        .iter()
        .filter_map(|frame| match &frame.record {
            WalRecord::LogicalDeltaChunk {
                seq,
                is_last,
                payload,
            } => Some((*seq, *is_last, payload.len())),
            _ => None,
        })
        .collect();
    assert!(
        chunks.len() > 1,
        "the byte budget must split this transaction (got {} chunk(s))",
        chunks.len()
    );
    for (i, (seq, is_last, len)) in chunks.iter().enumerate() {
        assert_eq!(*seq as usize, i, "LogicalDeltaChunk seq must start at 0");
        assert!(
            *len <= CHUNK_BYTES,
            "chunk {seq} payload is {len} bytes, over the {CHUNK_BYTES} byte budget"
        );
        assert_eq!(*is_last, i + 1 == chunks.len());
    }

    // Reopening (no checkpoint ran) replays the same chunks through the projection path.
    let reopened = Database::open(&dir, cfg).unwrap();
    assert!(!reopened.cdc_stats().degraded);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A *retryable* CDC degradation leaves unprojected frames recoverable only from `wal.log`, so
/// `checkpoint()` must take the non-truncating branch until a reopen heals it.
#[test]
fn checkpoint_does_not_truncate_the_wal_while_retryably_degraded() {
    let dir = test_dir("retryable_degradation_checkpoint");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };

    let tid = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = wide_table(&db, "wide");
        let mut tx = db.begin_txn();
        tx.insert(tid, vec![Value::Int64(1), Value::VarBytes(vec![7; 64])])
            .unwrap();
        tx.commit().unwrap();
        tid
    };

    // Drop the projected segments so the WAL tail must be re-projected, then make the very
    // first segment creation fail with an `Error::Io`: the path `CdcLog` will try to create is
    // occupied by a directory. `CdcLog::open`'s orphan sweep uses `remove_file`, which cannot
    // unlink a directory, so the obstruction survives into the projection loop.
    std::fs::remove_dir_all(dir.join("cdc")).unwrap();
    let blocked_segment = dir.join("cdc").join(format!("seg_{:016}.clog", 1));
    std::fs::create_dir_all(&blocked_segment).unwrap();

    let db = Database::open(&dir, cfg.clone()).unwrap();
    let stats = db.cdc_stats();
    assert!(stats.degraded, "an I/O projection failure must degrade CDC");
    assert!(
        stats.degraded_retryable,
        "Error::Io must be classified retryable"
    );

    db.checkpoint().unwrap();
    let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    assert!(tail.is_none());
    assert!(
        frames
            .iter()
            .any(|f| matches!(f.record, WalRecord::LogicalDdl { .. })),
        "checkpoint truncated the WAL tail the retryable degradation still needs"
    );
    assert!(
        frames
            .iter()
            .any(|f| matches!(f.record, WalRecord::LogicalDeltaChunk { .. })),
        "checkpoint truncated the unprojected logical delta chunks"
    );
    drop(db);

    // Clearing the obstruction heals the degradation on reopen, and the checkpoint may then
    // truncate the WAL again.
    std::fs::remove_dir(&blocked_segment).unwrap();
    let healed = Database::open(&dir, cfg).unwrap();
    assert!(!healed.cdc_stats().degraded);
    assert!(healed.cdc_degradation().is_none());
    healed.checkpoint().unwrap();
    let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    assert!(tail.is_none());
    assert!(
        !frames
            .iter()
            .any(|f| matches!(f.record, WalRecord::LogicalDeltaChunk { .. })),
        "a healed CDC log must not block WAL truncation"
    );

    let mut reader = healed.open_cdc_reader(1, Some(vec![tid])).unwrap();
    let ddl = reader.next_batch().unwrap().unwrap();
    assert!(matches!(ddl.entries[0], CdcEntry::Ddl(_)));
    let data = reader.next_batch().unwrap().unwrap();
    match &data.entries[0] {
        CdcEntry::ZSetDelta { delta, .. } => assert_eq!(delta.num_rows(), 1),
        other => panic!("expected ZSetDelta, got {other:?}"),
    }
    drop(reader);
    drop(healed);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------------------------
// CDC open-path resilience (F-006 / F-026): a CDC-side fault must neither take the database
// offline nor silently destroy the CDC history.
// ---------------------------------------------------------------------------------------------

/// Sorted `seg_*.clog` file names currently present in `<dir>/cdc/`.
fn cdc_segment_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join("cdc"))
        .unwrap()
        .flatten()
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .filter(|n| n.starts_with("seg_") && n.ends_with(".clog"))
        .collect();
    names.sort();
    names
}

/// Every CDC batch for `tid` from `from_ts` on, as `(commit_ts, Some(zset))` for a data frame
/// and `(commit_ts, None)` for a DDL event.
fn drain_cdc_stream(
    db: &Database,
    tid: TableId,
    from_ts: u64,
) -> Vec<(u64, Option<ZSet<RowTuple>>)> {
    let mut reader = db.open_cdc_reader(from_ts, Some(vec![tid])).unwrap();
    let mut out = Vec::new();
    while let Some(batch) = reader.next_batch().unwrap() {
        let entry = match &batch.entries[0] {
            CdcEntry::ZSetDelta { delta, .. } => Some(delta_to_zset(delta)),
            CdcEntry::Ddl(_) => None,
        };
        out.push((batch.commit_ts, entry));
    }
    out
}

/// A database with `rows` single-row transactions in a rotating multi-segment CDC log, flushed
/// and checkpointed so the frames live *only* in `cdc/` and no WAL tail can refill them.
///
/// The history is held by a durable slot acked at 0. That is the *only* way to retain sealed
/// history: with no slot and no subscribed view nothing pins the log, so segment GC reclaims
/// each sealed segment as soon as `checkpoint()` flushes it, and this fixture would hand back an
/// already-expired stream.
fn cdc_history_fixture(
    dir: &Path,
    rows: i64,
) -> (DbConfig, TableId, Vec<(u64, Option<ZSet<RowTuple>>)>) {
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        cdc: CdcConfig {
            segment_size_bytes: 512,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Database::open(dir, cfg.clone()).unwrap();
    let tid = db
        .create_table(
            "hist",
            vec![
                ColumnDef::new("v", DataType::Int64, false),
                ColumnDef::new("s", DataType::VarChar, false),
            ],
        )
        .unwrap();
    db.create_cdc_slot("history_pin", 1, Some(vec![tid]))
        .unwrap();
    for i in 0..rows {
        let mut tx = db.begin_txn();
        tx.insert(
            tid,
            vec![Value::Int64(i), Value::VarChar(format!("row{i}"))],
        )
        .unwrap();
        tx.commit().unwrap();
    }
    let stream = drain_cdc_stream(&db, tid, 1);
    assert_eq!(stream.len() as i64, rows + 1, "DDL frame plus one per txn");
    // Truncate `wal.log`, so a lost CDC history can only be recovered from `cdc/` itself.
    db.checkpoint().unwrap();
    drop(db);
    assert!(
        cdc_segment_files(dir).len() > 1,
        "the fixture must rotate across several segments"
    );
    (cfg, tid, stream)
}

/// F-006: deleting `cdc/manifest.current` must rebuild the manifest from the segments on disk.
/// Pre-fix `load_manifest` returned an empty manifest, so `CdcLog::open`'s orphan sweep unlinked
/// every `seg_*.clog` file and the complete CDC history was silently and irreversibly lost.
#[test]
fn missing_manifest_current_rebuilds_from_the_segments_instead_of_deleting_the_history() {
    use fdb::cdc::manifest::MANIFEST_CURRENT_FILE;

    let dir = test_dir("manifest_current_missing");
    let (cfg, tid, before) = cdc_history_fixture(&dir, 12);
    let segments_before = cdc_segment_files(&dir);

    let current = dir.join("cdc").join(MANIFEST_CURRENT_FILE);
    assert!(current.exists());
    std::fs::remove_file(&current).unwrap();

    let db = Database::open(&dir, cfg).unwrap();
    assert_eq!(
        cdc_segment_files(&dir),
        segments_before,
        "the orphan sweep deleted live CDC segments"
    );
    assert_eq!(
        drain_cdc_stream(&db, tid, 1),
        before,
        "the rebuilt manifest must expose the identical frame sequence"
    );
    let degradation = db
        .cdc_degradation()
        .expect("a rebuilt manifest must be reported");
    assert!(!degradation.retryable);
    assert!(db.cdc_stats().degraded);
    assert!(
        degradation.reason.contains("rebuilt"),
        "{}",
        degradation.reason
    );
    assert!(
        degradation.reason.contains("slot"),
        "the lost durable slot state must be named: {}",
        degradation.reason
    );
    // The rebuilt manifest is persisted, so a second reopen is clean again.
    drop(db);
    assert!(current.exists(), "the rebuilt manifest must be persisted");
    let healed = Database::open(
        &dir,
        DbConfig {
            page_size: 8192,
            sync_on_commit: true,
            cdc: CdcConfig {
                segment_size_bytes: 512,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    assert!(
        !healed.cdc_stats().degraded,
        "the rebuild must heal on reopen"
    );
    assert_eq!(drain_cdc_stream(&healed, tid, 1), before);
    drop(healed);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-006: a corrupt `manifest.current` must fall back to a verifying `manifest.*.tmp`.
/// Pre-fix every `.tmp` was swept *before* `manifest.current` was read, so the only alternative
/// copy was destroyed and the corrupt manifest propagated out of `Database::open` forever.
#[test]
fn corrupt_manifest_current_adopts_the_verifying_tmp_copy_and_promotes_it() {
    use fdb::cdc::manifest::{CdcManifest, MANIFEST_CURRENT_FILE};

    let dir = test_dir("manifest_current_tmp_fallback");
    let (cfg, tid, before) = cdc_history_fixture(&dir, 10);
    let segments_before = cdc_segment_files(&dir);

    // A valid `.tmp` copy alongside a `manifest.current` corrupted inside its CRC-covered body.
    let current = dir.join("cdc").join(MANIFEST_CURRENT_FILE);
    let tmp = dir.join("cdc").join("manifest.4242.tmp");
    std::fs::copy(&current, &tmp).unwrap();
    let mut bytes = std::fs::read(&current).unwrap();
    bytes[12] ^= 0xFF;
    std::fs::write(&current, &bytes).unwrap();
    assert!(
        CdcManifest::decode(&bytes, &current).is_err(),
        "setup must corrupt the manifest"
    );

    let db = Database::open(&dir, cfg).unwrap();
    let degradation = db
        .cdc_degradation()
        .expect("adopting a .tmp copy must be reported");
    assert!(!degradation.retryable);
    assert!(
        degradation.reason.contains("manifest.4242.tmp"),
        "the adopted candidate must be named: {}",
        degradation.reason
    );
    assert_eq!(cdc_segment_files(&dir), segments_before);
    assert_eq!(
        drain_cdc_stream(&db, tid, 1),
        before,
        "the adopted manifest must expose the identical frame sequence"
    );

    // The adopted copy was promoted: `manifest.current` decodes again and the `.tmp` is swept.
    let promoted = std::fs::read(&current).unwrap();
    CdcManifest::decode(&promoted, &current).expect("manifest.current must be valid again");
    assert!(
        !tmp.exists(),
        "the adopted .tmp must be swept after promotion"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-006: a one-byte corruption of `manifest.current` with no `.tmp` to adopt must still open,
/// via the segment-scan rebuild. Pre-fix the CRC failure propagated out of `Database::open`.
#[test]
fn corrupt_manifest_current_without_a_tmp_opens_via_the_segment_rebuild() {
    use fdb::cdc::manifest::MANIFEST_CURRENT_FILE;

    let dir = test_dir("manifest_current_corrupt_rebuild");
    let (cfg, tid, before) = cdc_history_fixture(&dir, 9);
    let segments_before = cdc_segment_files(&dir);

    let current = dir.join("cdc").join(MANIFEST_CURRENT_FILE);
    let mut bytes = std::fs::read(&current).unwrap();
    bytes[20] ^= 0x01;
    std::fs::write(&current, &bytes).unwrap();
    assert!(
        std::fs::read_dir(dir.join("cdc"))
            .unwrap()
            .flatten()
            .all(|e| !e.file_name().to_str().unwrap().ends_with(".tmp")),
        "this case must have no .tmp candidate at all"
    );

    let db = Database::open(&dir, cfg).unwrap();
    assert!(db.cdc_stats().degraded);
    assert!(
        db.cdc_degradation().unwrap().reason.contains("rebuilt"),
        "{}",
        db.cdc_degradation().unwrap().reason
    );
    assert_eq!(
        cdc_segment_files(&dir),
        segments_before,
        "a corrupt manifest must never cost the segment files"
    );
    assert_eq!(drain_cdc_stream(&db, tid, 1), before);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-026 shared body: losing the active `.clog` segment entirely is a *truncated tail*.
/// `Database::open` must succeed, report the loss, keep the base table readable, let the
/// still-untruncated `wal.log` refill the frames, and keep streaming new commits afterwards.
fn active_segment_loss_is_a_truncated_tail(name: &str, wipe: impl Fn(&Path)) {
    let dir = test_dir(name);
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, rows, before) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table("events", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        let mut rows = Vec::new();
        for i in 0..5i64 {
            let mut tx = db.begin_txn();
            rows.push(tx.insert(tid, vec![Value::Int64(i)]).unwrap());
            tx.commit().unwrap();
        }
        let before = drain_cdc_stream(&db, tid, 1);
        (tid, rows, before)
        // Dropped without a checkpoint, so `wal.log` still holds the whole logical tail.
    };

    wipe(&dir);

    // Pre-fix this returned `Err(CdcCorrupt)` (zero-length) or `Err(Io)` (missing) forever.
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let stats = db.cdc_stats();
    assert!(stats.degraded, "a dropped segment tail must be reported");
    assert!(
        !stats.degraded_retryable,
        "a lost segment file is permanent"
    );
    let degradation = db.cdc_degradation().unwrap();
    assert!(
        degradation.reason.contains("truncated tail"),
        "{}",
        degradation.reason
    );

    // The base table is intact: those rows were durably committed and WAL redo replayed them.
    {
        let snap = db.begin_txn();
        for rid in &rows {
            assert!(snap.get(tid, *rid).unwrap().is_some());
        }
    }

    // The WAL logical tail refilled every frame, and the stream keeps going afterwards.
    let mut tx = db.begin_txn();
    tx.insert(tid, vec![Value::Int64(99)]).unwrap();
    let new_ts = tx
        .commit()
        .expect("a reconciled open must not wedge commits");
    let after = drain_cdc_stream(&db, tid, 1);
    assert_eq!(
        after[..before.len()],
        before[..],
        "the WAL tail projection must restore the identical frame sequence"
    );
    assert_eq!(after.len(), before.len() + 1);
    let (ts, zset) = after.last().unwrap();
    assert_eq!(*ts, new_ts);
    assert_eq!(
        zset.as_ref().unwrap().clone(),
        {
            let mut z = ZSet::new();
            z.insert(values_to_tuple(&[Value::Int64(99)]), 1);
            z
        },
        "the post-reopen commit must stream correctly"
    );
    drop(db);

    // A reopen now heals completely: nothing is left to reconcile.
    let healed = Database::open(&dir, cfg).unwrap();
    assert!(!healed.cdc_stats().degraded);
    assert_eq!(drain_cdc_stream(&healed, tid, 1), after);
    drop(healed);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-026 (a): the active segment truncated to zero bytes.
#[test]
fn zero_length_active_segment_opens_as_a_truncated_tail() {
    active_segment_loss_is_a_truncated_tail("zero_length_active_segment", |dir| {
        let seg = cdc_segment_files(dir).pop().unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.join("cdc").join(seg))
            .unwrap()
            .set_len(0)
            .unwrap();
    });
}

/// F-026 (b): the active segment unlinked entirely.
#[test]
fn missing_active_segment_opens_as_a_truncated_tail() {
    active_segment_loss_is_a_truncated_tail("missing_active_segment", |dir| {
        let seg = cdc_segment_files(dir).pop().unwrap();
        std::fs::remove_file(dir.join("cdc").join(seg)).unwrap();
    });
}

/// Regression for F-038: on a database whose earlier runs had `cdc.enabled = false`,
/// `min_available_commit_ts` stayed 0, so `create_cdc_slot(name, 1, ..)` was accepted and the
/// consumer silently received a stream beginning long after commit 1. `min_available_commit_ts`
/// now means "the oldest `commit_ts` this log can actually serve", so the request is refused.
#[test]
fn a_slot_below_the_first_recorded_commit_is_refused_not_silently_started_late() {
    let dir = test_dir("slot_below_history");

    // Phase 1: commits with CDC switched off -- nothing is recorded anywhere.
    let disabled = DbConfig {
        sync_on_commit: true,
        cdc: CdcConfig {
            enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };
    let tid = {
        let db = Database::open(&dir, disabled).unwrap();
        let tid = db
            .create_table("t", vec![ColumnDef::new("v", DataType::Int64, false)])
            .unwrap();
        for i in 0..8i64 {
            let mut tx = db.begin_txn();
            tx.insert(tid, vec![Value::Int64(i)]).unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(
            db.cdc_stats().min_available_commit_ts,
            0,
            "nothing was recorded, so the log can serve nothing"
        );
        tid
    };

    // Phase 2: reopen with CDC on and keep committing. The stream starts here, not at commit 1.
    let enabled = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };
    let db = Database::open(&dir, enabled).unwrap();
    let mut recorded_ts = Vec::new();
    for i in 100..105i64 {
        let mut tx = db.begin_txn();
        tx.insert(tid, vec![Value::Int64(i)]).unwrap();
        recorded_ts.push(tx.commit().unwrap());
    }
    let first_available = db.cdc_stats().min_available_commit_ts;
    assert_eq!(
        first_available, recorded_ts[0],
        "the first frame ever recorded is the floor"
    );
    assert!(
        first_available > 1,
        "the pre-CDC commits are not in the log"
    );

    // A slot that asks for the whole history must be refused, not quietly started late.
    match db.create_cdc_slot("from_the_top", 1, Some(vec![tid])) {
        Err(Error::CdcSlotExpired {
            slot,
            requested_ts,
            min_available_ts,
        }) => {
            assert_eq!(slot, "from_the_top");
            assert_eq!(requested_ts, 1);
            assert_eq!(min_available_ts, first_available);
        }
        other => panic!("expected CdcSlotExpired, got {other:?}"),
    }

    // A slot at the real floor succeeds and delivers every recorded commit from there.
    let slot = db
        .create_cdc_slot("from_the_floor", first_available, Some(vec![tid]))
        .unwrap();
    assert_eq!(slot.acked_commit_ts, first_available - 1);
    let mut reader = db.open_cdc_slot("from_the_floor").unwrap();
    let mut seen = Vec::new();
    while let Some(batch) = reader.next_batch().unwrap() {
        seen.push(batch.commit_ts);
    }
    assert_eq!(
        seen, recorded_ts,
        "the stream is complete from the floor on"
    );

    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
