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
//! 6. Segment rotation, sparse timestamp seek, GC decoupled from `VACUUM`, `reader.ack`
//!    reclamation, and `max_retention_bytes` eviction -> `Error::CdcSlotExpired`

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use fdb::cdc::codec::{decode_cdc_entry, normalize_delta_to_schema};
use fdb::dbsp::AbelianGroup;
use fdb::wal::{manager::WalManager, record::WalRecord};
use fdb::{
    ArrowZSetBatch, CdcBatch, CdcCaptureMode, CdcConfig, CdcDdlEvent, CdcEntry, CdcRecordingScope,
    CdcRetentionOverride, ColumnDef, DataType, Database, DbConfig, Error, GroupCommitConfig,
    MAX_FRAME_PAYLOAD_LEN, MIN_CDC_WAL_CHUNK_BYTES, RowTuple, TableId, Value, ViewRefreshMode,
    ZSet, values_to_tuple,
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
fn default_config_skips_cdc_recording_and_preserves_rows_after_reopen() {
    let dir = test_dir("default_cdc_disabled");
    let cfg = DbConfig::default();

    let db = Database::open(&dir, cfg.clone()).unwrap();
    assert_eq!(db.cdc_config().capture, CdcCaptureMode::Auto);
    assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
    let tid = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();
    let mut tx = db.begin_txn();
    let row_id = tx.insert(tid, vec![Value::Int64(42)]).unwrap();
    tx.commit().unwrap();
    assert_eq!(db.cdc_stats().total_batches_appended, 0);
    assert!(
        db.open_cdc_reader(1, None)
            .unwrap()
            .next_batch()
            .unwrap()
            .is_none()
    );

    drop(db);
    let (wal_frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    assert!(tail.is_none());
    assert!(wal_frames.iter().all(|frame| !matches!(
        &frame.record,
        WalRecord::LogicalDeltaChunk { .. } | WalRecord::LogicalDdl { .. }
    )));
    let reopened = Database::open(&dir, cfg).unwrap();
    let reader = reopened.begin_txn();
    assert_eq!(
        reader.get(tid, row_id).unwrap().unwrap().values,
        vec![Value::Int64(42)]
    );
    assert_eq!(reopened.cdc_stats().total_batches_appended, 0);
    drop(reader);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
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
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();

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

    // Txn 1 and Txn 2 both touch `t1` and `t2`, so each is a single multi-table frame carrying
    // exactly two `ZSetDelta` entries ordered by ascending `TableId` (`prepare_commit_deltas`
    // sorts the table ids). Every `entries[0] == t1` assertion below depends on that order, so
    // assert the count and the order explicitly instead of letting them ride on it.
    assert!(t1 < t2, "table ids are handed out in creation order");
    for (i, b) in [(2usize, &batches[2]), (3usize, &batches[3])] {
        let tids: Vec<TableId> = b
            .entries
            .iter()
            .map(|e| match e {
                CdcEntry::ZSetDelta { table_id, .. } => *table_id,
                other => panic!("frame {i}: expected ZSetDelta, got {other:?}"),
            })
            .collect();
        assert_eq!(
            b.entries.len(),
            2,
            "frame {i} is a multi-table commit: one frame, two ZSetDelta entries"
        );
        assert_eq!(
            tids,
            vec![t1, t2],
            "frame {i}: multi-table entries must be ordered by ascending TableId"
        );
    }

    // Txn 1 is pure INSERTs: assert the +1 weights *directly*, per row, rather than inferring
    // them from the global `recon == snapshot` identity (which cannot localise a sign error).
    let txn1_t1 = match &batches[2].entries[0] {
        CdcEntry::ZSetDelta { delta, .. } => delta_to_zset(delta),
        other => panic!("expected ZSetDelta, got {other:?}"),
    };
    let r_neg_zero_vals = [
        Value::Float64(-0.0),
        Value::Null,
        Value::VarBytes(vec![1, 2]),
    ];
    let r_pos_zero_vals = [
        Value::Float64(0.0),
        Value::Null,
        Value::VarBytes(vec![1, 2]),
    ];
    let r_nan_vals = [
        Value::Float64(f64::NAN),
        Value::VarChar(big_str.clone()),
        Value::VarBytes(big_bin.clone()),
    ];
    let r_big_vals = [
        Value::Null,
        Value::VarChar(big_str.clone()),
        Value::VarBytes(big_bin.clone()),
    ];
    for vals in [&r_neg_zero_vals, &r_pos_zero_vals, &r_nan_vals, &r_big_vals] {
        assert_eq!(
            txn1_t1.weight(&values_to_tuple(vals)),
            1,
            "INSERT must appear with weight exactly +1: {vals:?}"
        );
    }
    // `-0.0` and `+0.0` are *distinct* Z-set keys: `OrdValue` orders `Float64` by IEEE-754
    // `total_cmp`, under which `-0.0 < +0.0`. Two rows differing only in the sign of zero
    // therefore stay two keys at +1 each and never fold into one key at +2 -- which is exactly
    // what the two +1 weights above plus this row count pin down.
    assert_eq!(
        txn1_t1.len(),
        4,
        "4 inserted rows must stay 4 distinct keys (-0.0 and +0.0 included): {txn1_t1:?}"
    );
    let txn1_t2 = match &batches[2].entries[1] {
        CdcEntry::ZSetDelta { delta, .. } => delta_to_zset(delta),
        other => panic!("expected ZSetDelta, got {other:?}"),
    };
    assert_eq!(txn1_t2.weight(&values_to_tuple(&[Value::Int64(10)])), 1);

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
    // UPDATE is a retraction + an insertion in the *same* frame: the old tuple at -1 and the
    // new tuple at +1. The -1 lands on the `-0.0` key, never on the `+0.0` row that differs
    // only in the sign of zero.
    assert_eq!(
        txn2_t1.weight(&values_to_tuple(&r_neg_zero_vals)),
        -1,
        "UPDATE must retract the old tuple at exactly -1"
    );
    assert_eq!(
        txn2_t1.weight(&values_to_tuple(&[
            Value::Float64(42.5),
            Value::Null,
            Value::VarBytes(vec![1, 2]),
        ])),
        1,
        "UPDATE must insert the new tuple at exactly +1 in the same frame"
    );
    assert_eq!(
        txn2_t1.weight(&values_to_tuple(&r_pos_zero_vals)),
        0,
        "the +0.0 row was never touched by Txn 2"
    );
    // DELETE is a bare retraction at -1.
    assert_eq!(
        txn2_t1.weight(&values_to_tuple(&r_big_vals)),
        -1,
        "DELETE must appear with weight exactly -1"
    );
    let txn2_t2 = match &batches[3].entries[1] {
        CdcEntry::ZSetDelta {
            table_id, delta, ..
        } => {
            assert_eq!(*table_id, t2);
            delta_to_zset(delta)
        }
        other => panic!("expected ZSetDelta, got {other:?}"),
    };
    assert_eq!(
        txn2_t2.weight(&values_to_tuple(&[Value::Int64(10)])),
        -1,
        "DELETE must appear with weight exactly -1"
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
        ..Default::default()
    };

    let tid = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.update_cdc_config(|cdc| {
            cdc.capture = CdcCaptureMode::AllTables;
            cdc.wal_chunk_rows = CHUNK_ROWS;
            // Pinned high on purpose: `wal_chunk_bytes` is enforced alongside `wal_chunk_rows`
            // and would halve chunks further if it bound first, making the exact chunk count
            // below hostage to an unrelated default. These rows are tiny, so the row bound is
            // the binding one and the chunk count is a direct assertion about `wal_chunk_rows`.
            cdc.wal_chunk_bytes = fdb::MAX_FRAME_PAYLOAD_LEN;
        })
        .unwrap();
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
        db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
            .unwrap();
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
        CdcEntry::Ddl(CdcDdlEvent::CreateTable {
            table_id,
            schema,
            primary_key,
        }) => {
            assert_eq!(*table_id, tid);
            assert!(primary_key.is_empty());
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
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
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
    // The `timeout=None` wait is the property under test, so it stays unbounded *inside* the
    // reader (a timeout expiry and a close are both `Ok(None)` and would be indistinguishable).
    // The bound goes on the test's side of the handshake instead: the result travels over a
    // channel, and a missed wakeup trips `recv_timeout` with a clear message rather than
    // deadlocking `join()` for the lifetime of the CI job.
    let (drop_tx, drop_rx) = mpsc::channel();
    let drop_waiter_handle = thread::spawn(move || {
        // Blocks with timeout=None until Database is dropped!
        let got = drop_waiter.next_batch_blocking(None).unwrap();
        let _ = drop_tx.send(got);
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
    let woken = drop_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("Database::drop must wake the unbounded next_batch_blocking(None) tailer");
    assert!(woken.is_none());
    drop_waiter_handle.join().unwrap();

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
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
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

    // Deterministic writer/consumer overlap, with no `sleep` anywhere: `pre_gate` releases the
    // main thread only once every writer has committed its first transaction (so the snapshot is
    // genuinely taken mid-flight), and the writers then wait on `post_gate` until the aligned
    // slot exists (so every one of their remaining commits is guaranteed to land in the slot's
    // tail rather than the snapshot). Writers block *between* transactions, so none is in flight
    // across `create_cdc_slot_with_snapshot`.
    const WRITERS: usize = 4;
    const STEPS: i64 = 35;
    let pre_gate = Arc::new(Barrier::new(WRITERS + 1));
    let post_gate = Arc::new(Barrier::new(WRITERS + 1));
    let mut writers = Vec::new();
    for w in 0..WRITERS {
        let db = Arc::clone(&db);
        let pre_gate = Arc::clone(&pre_gate);
        let post_gate = Arc::clone(&post_gate);
        writers.push(thread::spawn(move || {
            let mut owned_rids = Vec::new();
            for step in 0..STEPS {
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
                if step == 0 {
                    pre_gate.wait();
                    post_gate.wait();
                }
            }
        }));
    }

    // Mid-flight: every writer has committed exactly once and is parked. Atomically take the
    // snapshot + create the aligned CDC slot, then release the writers so the rest of their
    // traffic must arrive through the tail.
    pre_gate.wait();
    let (slot, snap_txn) = db
        .create_cdc_slot_with_snapshot("sync_consumer", fdb::CdcSubscription::tables([tid]))
        .unwrap();
    assert_eq!(slot.acked_commit_ts, snap_txn.read_ts());
    post_gate.wait();

    // Scan the consistent MVCC snapshot while writers keep mutating the table.
    let mut reconstructed = ZSet::new();
    snap_txn
        .scan(|id, b| {
            assert_eq!(id, tid);
            reconstructed.add_assign(&delta_to_zset(&b));
            Ok(())
        })
        .unwrap()
        .complete()
        .unwrap();
    let snapshot_only = reconstructed.clone();

    // Wait for all live writers to complete, then drain the CDC slot from `snap.read_ts() + 1`.
    for h in writers {
        h.join().unwrap();
    }

    let mut reader = db.open_cdc_slot("sync_consumer").unwrap();
    let mut tailed_deltas = 0usize;
    while let Some(batch) = reader.next_matching().unwrap() {
        assert!(batch.commit_ts > slot.acked_commit_ts);
        for entry in &batch.entries {
            if let CdcEntry::ZSetDelta { delta, .. } = entry {
                tailed_deltas += 1;
                reconstructed.add_assign(&delta_to_zset(delta));
            }
        }
    }

    // The overlap really happened, so the identity below cannot pass vacuously: each writer
    // still had `STEPS - 1` commits to make when the slot was created, and every one of those
    // commits inserts a row and therefore records a `ZSetDelta` for `tid`.
    let min_tailed = WRITERS * (STEPS as usize - 1);
    assert!(
        tailed_deltas >= min_tailed,
        "the tail must carry every post-snapshot commit: {tailed_deltas} deltas < {min_tailed}"
    );

    let final_state = snapshot_table_zset(&db, tid);
    assert_ne!(
        snapshot_only, final_state,
        "the snapshot alone must NOT already equal the final state, else the tail contributed \
         nothing and the gap-free identity below proves nothing"
    );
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
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.set_cdc_config(CdcConfig {
        capture: CdcCaptureMode::AllTables,
        segment_size_bytes: 2048,
        max_retention_bytes: 40_960,
        wal_chunk_rows: 4096,
        wal_chunk_bytes: fdb::DEFAULT_CDC_WAL_CHUNK_BYTES,
        max_txn_frame_bytes: fdb::MAX_FRAME_PAYLOAD_LEN,
        max_txn_delta_rows: fdb::DEFAULT_CDC_MAX_TXN_DELTA_ROWS,
        max_txn_delta_bytes: fdb::DEFAULT_CDC_MAX_TXN_DELTA_BYTES,
        sync_on_append: false,
        ..Default::default()
    })
    .unwrap();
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
    let slot = db
        .create_cdc_slot("pin", 1, fdb::CdcSubscription::tables([tid]))
        .unwrap();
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

    // 3. Advancing `reader.ack` deletes sealed segments <= acked_commit_ts!
    let disk_before_ack = on_disk_segments(&dir);
    let gc_deleted_before_ack = db.cdc_stats().segments_gc_deleted;
    let last_ts = *commit_timestamps.last().unwrap();
    let mut pin = db.open_cdc_slot("pin").unwrap();
    while pin.next_event().unwrap().is_some() {}
    pin.ack(last_ts).unwrap();
    let stats_after_ack = db.cdc_stats();
    assert!(
        stats_after_ack.segments < stats_before_vacuum.segments,
        "reader.ack must GC sealed segments"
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
        "reader.ack must remove .clog files from disk, not just advance a counter \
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
    let abandoned = db
        .create_cdc_slot(
            "abandoned",
            abandoned_ts,
            fdb::CdcSubscription::tables([tid]),
        )
        .unwrap();
    let expired = db.open_cdc_slot("abandoned").unwrap();
    // Write far more than `max_retention_bytes` (40 KiB) without acking "abandoned".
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

    assert!(matches!(
        expired.ack(db.latest_commit_ts()),
        Err(Error::CdcSlotExpired { .. })
    ));
    // Dropping both slots leaves the manifest and the filesystem in agreement. (Slot
    // durability across a reopen is covered by `a_durable_slot_and_its_ack_survive_a_reopen`.)
    db.drop_cdc_slot("abandoned", abandoned.generation).unwrap();
    db.drop_cdc_slot("pin", slot.generation).unwrap();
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
        ..Default::default()
    };

    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.update_cdc_config(|cdc| {
        cdc.capture = CdcCaptureMode::AllTables;
        cdc.wal_chunk_bytes = fdb::MIN_CDC_WAL_CHUNK_BYTES;
        cdc.max_txn_frame_bytes = FRAME_LIMIT;
    })
    .unwrap();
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

/// Regression for the Critical finding + Phase 6D projection guarantee:
/// 1. Lowering the soft `max_txn_frame_bytes` cap after committing a large WAL frame never breaks
///    crash projection (projection is bounded only by hard `MAX_FRAME_PAYLOAD_LEN`).
/// 2. A durably-committed transaction whose WAL logical payload is genuinely unprojectable
///    (non-retryable defect) must never wedge `Database::open`: the frame is skipped, the CDC log
///    is marked permanently degraded, later frames still project, and the base table stays readable.
#[test]
fn durably_committed_oversized_frame_no_longer_wedges_open() {
    use fdb::wal::record::encode_wal_frame;

    let dir = test_dir("oversized_frame_reopen");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, big_rows, big_txn_id) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
            .unwrap();
        let tid = wide_table(&db, "wide");
        let mut tx = db.begin_txn();
        let big_txn_id = tx.txn_id();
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

        // Lowering the soft `max_txn_frame_bytes` after committing the large frame must not break
        // crash projection on reopen.
        db.update_cdc_config(|c| c.max_txn_frame_bytes = 64 * 1024)
            .unwrap();

        // A later, small transaction: its frame must still be projected after the big one fails.
        let mut tail = db.begin_txn();
        tail.insert(tid, vec![Value::Int64(777), Value::VarBytes(vec![9, 9])])
            .unwrap();
        tail.commit().unwrap();
        (tid, big_rows, big_txn_id)
    };

    // Part 1: Drop `cdc/` so the WAL tail must be re-projected with the lowered soft limit.
    // Phase 6D bounds crash projection by hard `MAX_FRAME_PAYLOAD_LEN`, so projection succeeds.
    std::fs::remove_dir_all(dir.join("cdc")).unwrap();
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert!(
            !db.cdc_stats().degraded,
            "lowering soft max_txn_frame_bytes must not break WAL crash projection"
        );
        let mut reader = db.open_cdc_reader(1, None).unwrap();
        let ddl = reader.next_batch().unwrap().unwrap();
        assert!(matches!(ddl.entries[0], CdcEntry::Ddl(_)));
        let big = reader.next_batch().unwrap().unwrap();
        assert_eq!(big.txn_id, big_txn_id);
        let tail = reader.next_batch().unwrap().unwrap();
        assert_eq!(tail.commit_ts, big.commit_ts + 1);
    }

    // Part 2: Inject a permanent non-IO payload defect into the big transaction's WAL
    // `LogicalDeltaChunk` (re-framed with a valid WAL CRC so physical WAL redo still succeeds)
    // and remove `cdc/` to force re-projection.
    std::fs::remove_dir_all(dir.join("cdc")).unwrap();
    let wal_path = dir.join("wal.log");
    let (frames, tail) = WalManager::inspect_file(&wal_path).unwrap();
    assert!(tail.is_none());
    let mut rewritten = Vec::new();
    let mut mutated_chunk = false;
    for mut frame in frames {
        if frame.txn_id == big_txn_id
            && let WalRecord::LogicalDeltaChunk { payload, .. } = &mut frame.record
        {
            *payload = vec![0xFF]; // invalid CDC entry tag -> non-retryable CdcCorrupt on projection
            mutated_chunk = true;
        }
        encode_wal_frame(frame.lsn, frame.txn_id, &frame.record, &mut rewritten).unwrap();
    }
    assert!(
        mutated_chunk,
        "must locate big txn LogicalDeltaChunk in WAL"
    );
    std::fs::write(&wal_path, &rewritten).unwrap();

    // Must not wedge `Database::open`: skips the defective frame, marks CDC permanently degraded,
    // preserves the base table, and projects the later small transaction.
    let db = Database::open(&dir, cfg).unwrap();

    let stats = db.cdc_stats();
    assert!(stats.degraded, "projection failure must mark CDC degraded");
    assert!(
        !stats.degraded_retryable,
        "a corrupt logical payload is a permanent per-frame defect"
    );
    let degradation = db.cdc_degradation().unwrap();
    assert!(!degradation.retryable);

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
        ..Default::default()
    };

    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.update_cdc_config(|cdc| {
        cdc.capture = CdcCaptureMode::AllTables;
        cdc.wal_chunk_rows = 4096; // never binds: the byte budget must
        cdc.wal_chunk_bytes = CHUNK_BYTES;
    })
    .unwrap();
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
        db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
            .unwrap();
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
            CdcEntry::Ddl(_) | CdcEntry::ViewZSetDelta { .. } => None,
        };
        out.push((batch.commit_ts, entry));
    }
    out
}
type CdcHistory = Vec<(u64, Option<ZSet<RowTuple>>)>;

/// A database with `rows` single-row transactions in a rotating multi-segment CDC log, flushed
/// and checkpointed so the frames live *only* in `cdc/` and no WAL tail can refill them.
///
/// The history is held by a durable slot acked at 0. That is the *only* way to retain sealed
/// history: with no slot and no subscribed view nothing pins the log, so segment GC reclaims
/// each sealed segment as soon as `checkpoint()` flushes it, and this fixture would hand back an
/// already-expired stream.
fn cdc_history_fixture(dir: &Path, rows: i64) -> (DbConfig, TableId, CdcHistory) {
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };
    let db = Database::open(dir, cfg.clone()).unwrap();
    db.update_cdc_config(|cdc| {
        cdc.capture = CdcCaptureMode::AllTables;
        cdc.segment_size_bytes = 512;
    })
    .unwrap();
    let tid = db
        .create_table(
            "hist",
            vec![
                ColumnDef::new("v", DataType::Int64, false),
                ColumnDef::new("s", DataType::VarChar, false),
            ],
        )
        .unwrap();
    db.create_cdc_slot("history_pin", 1, fdb::CdcSubscription::tables([tid]))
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
        db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
            .unwrap();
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

    // Phase 1: commits with CDC in default Auto mode -- nothing is recorded anywhere.
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };
    let tid = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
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

    // Phase 2: reopen, switch capture to AllTables, and keep committing. The stream starts here,
    // not at commit 1.
    let db = Database::open(&dir, cfg).unwrap();
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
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
    match db.create_cdc_slot("from_the_top", 1, fdb::CdcSubscription::tables([tid])) {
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
        .create_cdc_slot(
            "from_the_floor",
            first_available,
            fdb::CdcSubscription::tables([tid]),
        )
        .unwrap();
    assert_eq!(slot.acked_commit_ts, first_available - 1);
    let mut reader = db.open_cdc_slot("from_the_floor").unwrap();
    let mut seen = Vec::new();
    while let Some(batch) = reader.next_matching().unwrap() {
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

/// Regression for F-015: a transaction that begins while nothing can consume logical deltas
/// skips buffering them, so the monotonic arming latch must be set *before* a new consumer
/// becomes visible. With `cdc.enabled = false` and no view, creating a durable slot arms it, and
/// every transaction that begins afterwards records a frame the slot's reader can see.
#[test]
fn a_durable_slot_arms_delta_recording_for_later_transactions() {
    let dir = test_dir("slot_arms_recording");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();

    // Committed before the slot exists: deltas were dropped, so nothing may be delivered.
    let mut early = db.begin_txn();
    early.insert(tid, vec![Value::Int64(1)]).unwrap();
    early.commit().unwrap();

    let from_ts = db.latest_commit_ts() + 1;
    db.create_cdc_slot("s", from_ts, fdb::CdcSubscription::tables([tid]))
        .unwrap();

    // Begins strictly after the slot was published, so its deltas must be recorded.
    let mut late = db.begin_txn();
    let row = late.insert(tid, vec![Value::Int64(2)]).unwrap();
    let updated = late.insert(tid, vec![Value::Int64(3)]).unwrap();
    let ts_late = late.commit().unwrap();

    let mut mutating = db.begin_txn();
    assert!(
        mutating
            .update(tid, updated, &[(0, Value::Int64(4))])
            .unwrap()
    );
    assert!(mutating.delete(tid, row).unwrap());
    let ts_mut = mutating.commit().unwrap();

    let mut reader = db.open_cdc_slot("s").unwrap();
    let first = reader
        .next_matching()
        .unwrap()
        .expect("the insert-only transaction must be delivered");
    assert_eq!(first.commit_ts, ts_late);
    let mut inserted = ZSet::new();
    for entry in &first.entries {
        if let CdcEntry::ZSetDelta { delta, .. } = entry {
            inserted.add_assign(&delta_to_zset(delta));
        }
    }
    assert_eq!(inserted.weight(&values_to_tuple(&[Value::Int64(2)])), 1);
    assert_eq!(inserted.weight(&values_to_tuple(&[Value::Int64(3)])), 1);

    let second = reader
        .next_matching()
        .unwrap()
        .expect("the update + delete transaction must be delivered");
    assert_eq!(second.commit_ts, ts_mut);
    let mut changed = ZSet::new();
    for entry in &second.entries {
        if let CdcEntry::ZSetDelta { delta, .. } = entry {
            changed.add_assign(&delta_to_zset(delta));
        }
    }
    assert_eq!(changed.weight(&values_to_tuple(&[Value::Int64(3)])), -1);
    assert_eq!(changed.weight(&values_to_tuple(&[Value::Int64(4)])), 1);
    assert_eq!(changed.weight(&values_to_tuple(&[Value::Int64(2)])), -1);
    assert!(reader.next_matching().unwrap().is_none());

    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression for F-015: registering a materialized view also arms logical-delta recording, so a
/// view registered while `cdc.enabled = false` is still maintained incrementally by the
/// transactions that follow it.
#[test]
fn registering_a_view_arms_delta_recording_for_later_transactions() {
    let dir = test_dir("view_arms_recording");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();

    let mut seed = db.begin_txn();
    let seeded = seed.insert(tid, vec![Value::Int64(1)]).unwrap();
    seed.commit().unwrap();

    let view = db
        .create_materialized_view("v", "SELECT DISTINCT n FROM t", ViewRefreshMode::Sync)
        .unwrap();
    let rows_set = |v: &fdb::MaterializedView| -> Vec<Vec<Value>> {
        let mut r = v.materialize_rows().unwrap();
        r.sort_by_key(|row| values_to_tuple(row));
        r
    };
    assert_eq!(rows_set(&view), vec![vec![Value::Int64(1)]]);

    let mut txn = db.begin_txn();
    let added = txn.insert(tid, vec![Value::Int64(2)]).unwrap();
    assert!(txn.update(tid, seeded, &[(0, Value::Int64(9))]).unwrap());
    txn.commit().unwrap();

    assert_eq!(
        rows_set(&view),
        vec![vec![Value::Int64(2)], vec![Value::Int64(9)]]
    );

    let mut txn = db.begin_txn();
    assert!(txn.delete(tid, added).unwrap());
    txn.commit().unwrap();
    assert_eq!(rows_set(&view), vec![vec![Value::Int64(9)]]);

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression for F-015 preserving F-004: a transaction that began while nothing could consume
/// deltas has already dropped them, so if a consumer is registered before it commits it can no
/// longer emit a correct frame. Committing anyway would publish a `commit_ts` that is in neither
/// the consumer's snapshot nor its tail — exactly the lost commit F-004 closed. It must fail
/// closed with `Error::CdcConsumerRaced`, publish nothing, and the retry must be recorded.
#[test]
fn a_consumer_registered_mid_transaction_fails_the_commit_closed() {
    let dir = test_dir("consumer_race_fails_closed");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let tid = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();
    let mut seed = db.begin_txn();
    let seeded = seed.insert(tid, vec![Value::Int64(1)]).unwrap();
    seed.commit().unwrap();
    let base_ts = db.latest_commit_ts();

    // Latch unarmed: this transaction drops its deltas.
    let mut racer = db.begin_txn();
    let raced_row = racer.insert(tid, vec![Value::Int64(2)]).unwrap();
    assert!(racer.update(tid, seeded, &[(0, Value::Int64(3))]).unwrap());

    // The consumer appears while the transaction is still open.
    db.create_cdc_slot("late", base_ts + 1, fdb::CdcSubscription::tables([tid]))
        .unwrap();

    match racer.commit() {
        Err(Error::CdcConsumerRaced { .. }) => {}
        other => panic!("expected Error::CdcConsumerRaced, got {other:?}"),
    }

    // Nothing was published and nothing is durable: no commit_ts was consumed, the writes were
    // undone, and the new slot has no frame to deliver for the rejected transaction.
    assert_eq!(db.latest_commit_ts(), base_ts);
    {
        let snap = db.begin_txn();
        assert!(snap.get(tid, raced_row).unwrap().is_none());
        assert_eq!(
            snap.get(tid, seeded).unwrap().unwrap().values,
            vec![Value::Int64(1)],
            "the rejected update must have been undone"
        );
    }
    assert!(!db.cdc_stats().degraded);
    {
        let mut reader = db.open_cdc_slot("late").unwrap();
        assert!(
            reader.next_matching().unwrap().is_none(),
            "the rejected transaction must not have emitted a frame"
        );
    }

    // The retry begins with the latch armed, so it records its deltas and lands in the tail.
    let mut retry = db.begin_txn();
    let retried_row = retry.insert(tid, vec![Value::Int64(2)]).unwrap();
    assert!(retry.update(tid, seeded, &[(0, Value::Int64(3))]).unwrap());
    let ts_retry = retry.commit().unwrap();

    let mut reader = db.open_cdc_slot("late").unwrap();
    let batch = reader
        .next_matching()
        .unwrap()
        .expect("the retry must be delivered by the slot tail");
    assert_eq!(batch.commit_ts, ts_retry);
    let mut z = ZSet::new();
    for entry in &batch.entries {
        if let CdcEntry::ZSetDelta { delta, .. } = entry {
            z.add_assign(&delta_to_zset(delta));
        }
    }
    assert_eq!(z.weight(&values_to_tuple(&[Value::Int64(2)])), 1);
    assert_eq!(z.weight(&values_to_tuple(&[Value::Int64(3)])), 1);
    assert_eq!(z.weight(&values_to_tuple(&[Value::Int64(1)])), -1);
    assert!(reader.next_matching().unwrap().is_none());
    drop(reader);

    let snap = db.begin_txn();
    assert!(snap.get(tid, retried_row).unwrap().is_some());
    drop(snap);
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    assert!(!reopened.cdc_stats().degraded);
    let snap = reopened.begin_txn();
    assert!(snap.get(tid, raced_row).unwrap().is_none());
    assert!(snap.get(tid, retried_row).unwrap().is_some());
    drop(snap);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression for F-015: `pending_deltas` had no cap at any configuration, so a large enough
/// transaction died by OOM instead of failing cleanly. Both bounds are enforced at the mutation
/// that breaches them — pre-commit, so nothing is durable — and transactions under the cap are
/// untouched.
#[test]
fn per_transaction_delta_caps_fail_cleanly_pre_commit() {
    let dir = test_dir("txn_delta_caps");
    const ROW_CAP: usize = 8;
    const BYTE_CAP: usize = 64 * 1024;

    let row_capped = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, row_capped).unwrap();
    db.update_cdc_config(|cdc| {
        cdc.capture = CdcCaptureMode::AllTables;
        cdc.max_txn_delta_rows = ROW_CAP;
    })
    .unwrap();
    let tid = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();
    let base_ts = db.latest_commit_ts();

    // Exactly at the cap still commits.
    let mut under = db.begin_txn();
    let mut under_rows = Vec::new();
    for i in 0..ROW_CAP as i64 {
        under_rows.push(under.insert(tid, vec![Value::Int64(i)]).unwrap());
    }
    under.commit().unwrap();
    let after_under = db.latest_commit_ts();
    assert!(after_under > base_ts);

    // One delta row past it fails at the mutation that breaches it.
    let mut over = db.begin_txn();
    let mut over_rows = Vec::new();
    let mut breach = None;
    for i in 0..(ROW_CAP as i64 + 4) {
        match over.insert(tid, vec![Value::Int64(1000 + i)]) {
            Ok(rid) => over_rows.push(rid),
            Err(err) => {
                breach = Some(err);
                break;
            }
        }
    }
    match breach.expect("the row cap must reject a mutation") {
        Error::Unsupported(msg) => {
            assert!(msg.contains("cdc.max_txn_delta_rows"), "{msg}");
            assert!(msg.contains(&ROW_CAP.to_string()), "{msg}");
        }
        other => panic!("expected Error::Unsupported, got {other:?}"),
    }
    // The transaction is abort-only and must not commit.
    assert!(matches!(over.commit(), Err(Error::TxnNeedsAbort(_))));
    assert_eq!(db.latest_commit_ts(), after_under);
    {
        let snap = db.begin_txn();
        for rid in &under_rows {
            assert!(snap.get(tid, *rid).unwrap().is_some());
        }
        for rid in &over_rows {
            assert!(snap.get(tid, *rid).unwrap().is_none());
        }
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);

    // The byte bound catches wide rows that the row count alone never would.
    let byte_capped = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, byte_capped.clone()).unwrap();
    db.update_cdc_config(|cdc| {
        cdc.capture = CdcCaptureMode::AllTables;
        cdc.max_txn_delta_bytes = BYTE_CAP;
    })
    .unwrap();
    let tid = wide_table(&db, "wide");

    let mut under = db.begin_txn();
    let narrow = under
        .insert(tid, vec![Value::Int64(0), Value::VarBytes(vec![7; 1024])])
        .unwrap();
    under.commit().unwrap();
    let after_under = db.latest_commit_ts();

    let mut over = db.begin_txn();
    let mut over_rows = Vec::new();
    let mut breach = None;
    for i in 0..64i64 {
        match over.insert(
            tid,
            vec![Value::Int64(i), Value::VarBytes(vec![i as u8; 8 * 1024])],
        ) {
            Ok(rid) => over_rows.push(rid),
            Err(err) => {
                breach = Some(err);
                break;
            }
        }
    }
    match breach.expect("the byte cap must reject a mutation") {
        Error::Unsupported(msg) => {
            assert!(msg.contains("cdc.max_txn_delta_bytes"), "{msg}");
            assert!(msg.contains(&BYTE_CAP.to_string()), "{msg}");
        }
        other => panic!("expected Error::Unsupported, got {other:?}"),
    }
    assert!(
        over_rows.len() < 64,
        "the cap must bite before the loop ends"
    );
    assert!(matches!(over.commit(), Err(Error::TxnNeedsAbort(_))));
    assert_eq!(db.latest_commit_ts(), after_under);
    drop(db);

    // Nothing the rejected transaction wrote is durable.
    let reopened = Database::open(&dir, byte_capped).unwrap();
    assert!(!reopened.cdc_stats().degraded);
    let snap = reopened.begin_txn();
    assert!(snap.get(tid, narrow).unwrap().is_some());
    for rid in &over_rows {
        assert!(snap.get(tid, *rid).unwrap().is_none());
    }
    drop(snap);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-018: Stage 1 buffers the pre-encoded `LogicalDeltaChunk`s **by reference** (no
/// `Vec<WalRecord>` clone) and defers the auto-spill `write(2)` until after
/// `commit_assign_lock` is released. That is a pure hold-time change, so what has to be proven
/// is that the bytes it produces are unchanged: the same chunk count, the same per-chunk row
/// split, and a `.clog` frame that decodes to exactly what the WAL chunks say -- checked by
/// deleting `cdc/` and forcing the frame to be rebuilt from the `wal.log` logical tail, which
/// must yield an identical stream.
#[test]
fn multi_chunk_commit_buffers_by_reference_and_replays_identically() {
    let dir = test_dir("multi_chunk_borrowed_stage1");
    const CHUNK_ROWS: usize = 64;
    const ROWS_A: usize = 300; // 5 chunks: 64 * 4 + 44
    const ROWS_B: usize = 150; // 3 chunks: 64 * 2 + 22
    const EXPECTED_CHUNKS: usize = 8;
    let cfg = DbConfig {
        page_size: 16_384,
        sync_on_commit: true,
        ..Default::default()
    };

    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.update_cdc_config(|cdc| {
        cdc.capture = CdcCaptureMode::AllTables;
        cdc.wal_chunk_rows = CHUNK_ROWS;
        // Pin the byte bound out of the way so the row bound is the binding one and the
        // chunk count below is a direct assertion about `wal_chunk_rows`.
        cdc.wal_chunk_bytes = fdb::MAX_FRAME_PAYLOAD_LEN;
    })
    .unwrap();
    let ta = db
        .create_table(
            "chunk_a",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("tag", DataType::VarChar, false),
            ],
        )
        .unwrap();
    let tb = db
        .create_table(
            "chunk_b",
            vec![ColumnDef::new("id", DataType::Int64, false)],
        )
        .unwrap();

    // One transaction spanning two tables, large enough to need several chunks per table.
    let mut tx = db.begin_txn();
    for i in 0..ROWS_A as i64 {
        tx.insert(ta, vec![Value::Int64(i), Value::VarChar(format!("a{i}"))])
            .unwrap();
    }
    for i in 0..ROWS_B as i64 {
        tx.insert(tb, vec![Value::Int64(i)]).unwrap();
    }
    let commit_ts = tx.commit().unwrap();

    let live = drain_frames(&db, 1);
    let live_data: Vec<&FrameSummary> = live.iter().filter(|(ts, _)| *ts == commit_ts).collect();
    assert_eq!(live_data.len(), 1, "exactly one frame for the commit");
    let live_entries = live_data[0].1.clone();
    assert_eq!(
        live_entries.len(),
        2,
        "both tables' deltas must land in the one frame: {live_entries:?}"
    );

    let state_a = snapshot_table_zset(&db, ta);
    let state_b = snapshot_table_zset(&db, tb);
    drop(db);

    // The WAL side: the borrowed records must still be the same records.
    let (frames, tail) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    assert!(tail.is_none(), "no torn tail: {tail:?}");
    let chunks: Vec<(u32, bool, Vec<u8>)> = frames
        .iter()
        .filter_map(|frame| match &frame.record {
            WalRecord::LogicalDeltaChunk {
                seq,
                is_last,
                payload,
            } => Some((*seq, *is_last, payload.clone())),
            _ => None,
        })
        .collect();
    // Option A atomicity: every chunk must sit *before* the `TxnCommit` that makes it
    // recoverable. The borrow-based buffer call appends `records` then the tail, in that order.
    let chunk_lsns: Vec<u64> = frames
        .iter()
        .filter(|f| matches!(f.record, WalRecord::LogicalDeltaChunk { .. }))
        .map(|f| f.lsn.0)
        .collect();
    let commit_lsn = frames
        .iter()
        .find(|f| matches!(f.record, WalRecord::TxnCommit { commit_ts: ts, .. } if ts == commit_ts))
        .expect("the commit marker must be in the WAL")
        .lsn
        .0;
    assert!(
        chunk_lsns.iter().all(|&l| l < commit_lsn),
        "every LogicalDeltaChunk must precede its TxnCommit: chunks {chunk_lsns:?}, \
         commit {commit_lsn}"
    );
    assert_eq!(
        chunk_lsns,
        (commit_lsn - chunks.len() as u64..commit_lsn).collect::<Vec<u64>>(),
        "the chunks must be the contiguous LSN run immediately before the commit marker"
    );
    assert_eq!(
        chunks.len(),
        EXPECTED_CHUNKS,
        "{ROWS_A} + {ROWS_B} rows at wal_chunk_rows={CHUNK_ROWS} must split into \
         {EXPECTED_CHUNKS} LogicalDeltaChunk records"
    );
    let mut chunk_rows = Vec::new();
    let mut from_wal_a = ZSet::new();
    let mut from_wal_b = ZSet::new();
    for (i, (seq, is_last, payload)) in chunks.iter().enumerate() {
        assert_eq!(*seq as usize, i, "LogicalDeltaChunk seq must be contiguous");
        assert_eq!(*is_last, i + 1 == EXPECTED_CHUNKS);
        let mut input = payload.as_slice();
        match decode_cdc_entry(&mut input, |_, _| None).unwrap() {
            CdcEntry::ZSetDelta {
                table_id, delta, ..
            } => {
                assert!(input.is_empty(), "chunk {seq} has trailing bytes");
                chunk_rows.push(delta.num_rows());
                let target = if table_id == ta {
                    &mut from_wal_a
                } else {
                    &mut from_wal_b
                };
                target.add_assign(&delta_to_zset(&delta));
            }
            other => panic!("chunk {seq} must hold a ZSetDelta, got {other:?}"),
        }
    }
    assert_eq!(chunk_rows, vec![64, 64, 64, 64, 44, 64, 64, 22]);
    assert_eq!(from_wal_a, state_a);
    assert_eq!(from_wal_b, state_b);

    // Force the frame to be re-projected from the WAL logical tail and compare streams.
    std::fs::remove_dir_all(dir.join("cdc")).unwrap();
    let db2 = Database::open(&dir, cfg).unwrap();
    assert!(!db2.cdc_stats().degraded, "re-projection must succeed");
    let replayed = drain_frames(&db2, 1);
    assert_eq!(
        replayed, live,
        "the WAL-reprojected stream must be identical to the directly appended one"
    );
    assert_eq!(snapshot_table_zset(&db2, ta), state_a);
    assert_eq!(snapshot_table_zset(&db2, tb), state_b);
    drop(db2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// One CDC frame reduced to `(commit_ts, [(table_id, zset)])`.
type FrameSummary = (u64, Vec<(TableId, ZSet<RowTuple>)>);

/// Every CDC frame from `from_ts` onward, with DDL frames reduced to an empty entry list so two
/// runs of the same history compare equal.
fn drain_frames(db: &Database, from_ts: u64) -> Vec<FrameSummary> {
    let mut reader = db.open_cdc_reader(from_ts, None).unwrap();
    let mut out = Vec::new();
    while let Some(batch) = reader.next_batch().unwrap() {
        let mut entries = Vec::new();
        for entry in &batch.entries {
            if let CdcEntry::ZSetDelta {
                table_id, delta, ..
            } = entry
            {
                entries.push((*table_id, delta_to_zset(delta)));
            }
        }
        out.push((batch.commit_ts, entries));
    }
    out
}

/// F-017 Half A: `create_cdc_slot_with_snapshot` releases `commit_publish_state` before
/// `create_slot_acked` fsyncs the manifest twice, so it no longer stalls the publish step of
/// every concurrent commit. `commit_ddl_gate.write()` is what makes the snapshot/tail hand-off
/// gap-free (F-004), not the sequencer, so the guarantee asserted here is unchanged: for a slot
/// created mid-flight, `snapshot(read_ts) + sum(tail deltas > read_ts)` must equal the final
/// table state exactly -- no commit may fall between the two.
#[test]
fn slot_creation_under_live_commits_stays_gap_free_without_the_sequencer_held() {
    let dir = test_dir("slot_creation_no_sequencer");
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
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
    let tid = db
        .create_table(
            "accts",
            vec![
                ColumnDef::new("k", DataType::Int32, false),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        )
        .unwrap();

    const SLOTS: usize = 4;
    let start = Arc::new(Barrier::new(SLOTS + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..SLOTS {
        let db = Arc::clone(&db);
        let start = Arc::clone(&start);
        let stop = Arc::clone(&stop);
        writers.push(thread::spawn(move || {
            start.wait();
            let mut step = 0i64;
            let mut owned = Vec::new();
            while !stop.load(Ordering::Acquire) {
                let mut tx = db.begin_txn();
                let rid = tx
                    .insert(tid, vec![Value::Int32(w as i32), Value::Int64(step)])
                    .unwrap();
                if step % 4 == 0
                    && let Some(old) = owned.pop()
                {
                    let _ = tx.update(tid, old, &[(1, Value::Int64(step * 7))]);
                } else if step % 7 == 0
                    && let Some(del) = owned.pop()
                {
                    let _ = tx.delete(tid, del);
                } else {
                    owned.push(rid);
                }
                tx.commit().unwrap();
                step += 1;
            }
        }));
    }

    // Create several snapshot-aligned slots while the writers keep publishing. Each creation
    // fsyncs the manifest twice; with the sequencer released first, concurrent commits keep
    // publishing through it.
    start.wait();
    let mut taken = Vec::new();
    for i in 0..SLOTS {
        let name = format!("consumer_{i}");
        let (slot, snap_txn) = db
            .create_cdc_slot_with_snapshot(&name, fdb::CdcSubscription::tables([tid]))
            .unwrap();
        assert_eq!(slot.acked_commit_ts, snap_txn.read_ts());
        let mut reconstructed = ZSet::new();
        snap_txn
            .scan(|id, b| {
                assert_eq!(id, tid);
                reconstructed.add_assign(&delta_to_zset(&b));
                Ok(())
            })
            .unwrap()
            .complete()
            .unwrap();
        taken.push((name, slot, reconstructed));
    }
    stop.store(true, Ordering::Release);
    for h in writers {
        h.join().unwrap();
    }

    let final_state = snapshot_table_zset(&db, tid);
    for (name, slot, mut reconstructed) in taken {
        let mut reader = db.open_cdc_slot(&name).unwrap();
        let mut prev = slot.acked_commit_ts;
        while let Some(batch) = reader.next_matching().unwrap() {
            assert!(
                batch.commit_ts > prev,
                "{name}: tail must be strictly ordered above the slot watermark"
            );
            prev = batch.commit_ts;
            for entry in &batch.entries {
                if let CdcEntry::ZSetDelta { delta, .. } = entry {
                    reconstructed.add_assign(&delta_to_zset(delta));
                }
            }
        }
        assert_eq!(
            reconstructed, final_state,
            "{name}: snapshot(read_ts) + sum(cdc_deltas > read_ts) must equal the final state"
        );
    }

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F-017 Half B: the segment rotation a commit forces is pre-paid by `CdcLog::prepare_append`
/// outside `commit_publish_state`, so its three-to-four fsyncs no longer stall every concurrent
/// publish. Rotation ordering is the risk, not latency: a segment may now be created on behalf
/// of one committer and receive an earlier committer's frame first. Assert that structurally,
/// under many rotations driven by 8 concurrent writers --
/// (a) the stream is complete, gap-free and strictly `commit_ts`-ordered,
/// (b) every segment's manifest `min_commit_ts`/`max_commit_ts` is ordered and non-overlapping
///     (the fields real readers seek on; the `.clog` header's `first_commit_ts` is write-only),
/// (c) a reopen replays the identical stream.
#[test]
fn concurrent_commits_across_many_rotations_stay_ordered_and_gap_free() {
    let dir = test_dir("pre_rotation_ordering");
    const WRITERS: usize = 8;
    const PER_WRITER: i64 = 40;
    let cfg = DbConfig {
        page_size: 16_384,
        sync_on_commit: false,
        group_commit: GroupCommitConfig {
            enabled: true,
            max_delay_us: 100,
            max_batch_size: 8,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    db.update_cdc_config(|cdc| {
        cdc.capture = CdcCaptureMode::AllTables;
        // Tiny segments: every few commits forces a rotation.
        cdc.segment_size_bytes = 4096;
    })
    .unwrap();
    let tid = db
        .create_table(
            "rot",
            vec![
                ColumnDef::new("w", DataType::Int32, false),
                ColumnDef::new("step", DataType::Int64, false),
                ColumnDef::new("pad", DataType::VarChar, false),
            ],
        )
        .unwrap();
    // A durable slot pins the history so GC cannot reclaim the rotated segments mid-test.
    db.create_cdc_slot("keeper", 1, fdb::CdcSubscription::AllTables)
        .unwrap();

    let start = Arc::new(Barrier::new(WRITERS));
    let mut writers = Vec::new();
    for w in 0..WRITERS {
        let db = Arc::clone(&db);
        let start = Arc::clone(&start);
        writers.push(thread::spawn(move || {
            start.wait();
            for step in 0..PER_WRITER {
                let mut tx = db.begin_txn();
                tx.insert(
                    tid,
                    vec![
                        Value::Int32(w as i32),
                        Value::Int64(step),
                        Value::VarChar(format!("{w}-{step}-{}", "p".repeat(48))),
                    ],
                )
                .unwrap();
                tx.commit().unwrap();
            }
        }));
    }
    for h in writers {
        h.join().unwrap();
    }

    let stats = db.cdc_stats();
    assert!(!stats.degraded, "no commit may degrade the log: {stats:?}");
    assert!(
        stats.segments > 4,
        "4 KiB segments must force many rotations, saw {} segments",
        stats.segments
    );

    let expected_commits = WRITERS as u64 * PER_WRITER as u64;
    let stream = drain_frames(&db, 1);
    let data_frames: Vec<&FrameSummary> = stream.iter().filter(|(_, e)| !e.is_empty()).collect();
    assert_eq!(
        data_frames.len() as u64,
        expected_commits,
        "every committed transaction must contribute exactly one frame"
    );
    // (a) strictly ordered, and gap-free: the data frames occupy a contiguous `commit_ts` run.
    let timestamps: Vec<u64> = data_frames.iter().map(|(ts, _)| *ts).collect();
    assert!(
        timestamps.windows(2).all(|p| p[1] > p[0]),
        "frames must be strictly `commit_ts`-ordered: {timestamps:?}"
    );
    let first = *timestamps.first().unwrap();
    assert_eq!(
        timestamps,
        (first..first + expected_commits).collect::<Vec<u64>>(),
        "no committed `commit_ts` may be missing from the stream"
    );
    let mut summed = ZSet::new();
    for (_, entries) in &data_frames {
        for (table_id, z) in entries {
            assert_eq!(*table_id, tid);
            summed.add_assign(z);
        }
    }
    let final_state = snapshot_table_zset(&db, tid);
    assert_eq!(
        summed, final_state,
        "the replayed stream must reconstruct the table exactly"
    );
    drop(db);

    // (b) the manifest describes each segment by the frames it actually received.
    let manifest = match fdb::cdc::manifest::load_manifest(&dir.join("cdc")).unwrap() {
        fdb::cdc::manifest::ManifestLoad::Verified { manifest, .. } => manifest,
        other => panic!("manifest must verify: {other:?}"),
    };
    let occupied: Vec<&fdb::cdc::manifest::CdcSegmentMeta> = manifest
        .segments
        .iter()
        .filter(|s| s.frame_count > 0)
        .collect();
    assert!(occupied.len() > 4, "expected many occupied segments");
    let mut prev_max = 0u64;
    for seg in &occupied {
        assert!(
            seg.min_commit_ts <= seg.max_commit_ts,
            "segment {} has an inverted range: {seg:?}",
            seg.seg_id
        );
        assert!(
            seg.min_commit_ts > prev_max,
            "segment {} overlaps the previous segment's range (prev max {prev_max}): {seg:?}",
            seg.seg_id
        );
        prev_max = seg.max_commit_ts;
    }

    // (c) a reopen replays everything.
    let db2 = Database::open(&dir, cfg).unwrap();
    assert!(!db2.cdc_stats().degraded);
    assert_eq!(
        drain_frames(&db2, 1),
        stream,
        "the reopened log must replay the identical stream"
    );
    assert_eq!(snapshot_table_zset(&db2, tid), final_state);
    drop(db2);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------------------------
// 11. Z-set key identity for NaN, durable-slot lifecycle surfaces, and `CdcConfig::validate`.
// ---------------------------------------------------------------------------------------------

/// Same-transaction NaN-identity consolidation. `consolidate_pending_deltas` folds by
/// `RowTuple`, whose `OrdValue` compares `Float64` with IEEE-754 `total_cmp`, under which a NaN
/// equals a bit-identical NaN. Two inserts of the same NaN-valued row in one transaction must
/// therefore fold to a *single* Z-set key at weight +2, not two keys at +1 (and not cancel).
#[test]
fn same_transaction_nan_rows_fold_to_one_key_at_weight_two() {
    let dir = test_dir("nan_identity_folding");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
    let tid = db
        .create_table(
            "nans",
            vec![
                ColumnDef::new("f", DataType::Float64, true),
                ColumnDef::new("tag", DataType::VarChar, true),
            ],
        )
        .unwrap();

    let from_ts = db.latest_commit_ts() + 1;
    {
        let mut tx = db.begin_txn();
        for _ in 0..2 {
            tx.insert(
                tid,
                vec![Value::Float64(f64::NAN), Value::VarChar("n".into())],
            )
            .unwrap();
        }
        // A `+0.0` row in the same transaction keeps the NaN key from being the only key, so
        // the row count below cannot pass by the delta being empty or degenerate.
        tx.insert(tid, vec![Value::Float64(0.0), Value::VarChar("z".into())])
            .unwrap();
        tx.commit().unwrap();
    }

    let mut reader = db.open_cdc_reader(from_ts, Some(vec![tid])).unwrap();
    let batch = reader.next_batch().unwrap().expect("one data frame");
    let delta = match &batch.entries[0] {
        CdcEntry::ZSetDelta {
            table_id, delta, ..
        } => {
            assert_eq!(*table_id, tid);
            delta
        }
        other => panic!("expected ZSetDelta, got {other:?}"),
    };
    // Two identical NaN rows collapsed into one emitted row: 3 inserts -> 2 rows.
    assert_eq!(
        delta.num_rows(),
        2,
        "the two identical NaN rows must be emitted as one consolidated row"
    );
    let z = delta_to_zset(delta);
    assert_eq!(z.len(), 2);
    assert_eq!(
        z.weight(&values_to_tuple(&[
            Value::Float64(f64::NAN),
            Value::VarChar("n".into()),
        ])),
        2,
        "two inserts of a bit-identical NaN row must fold to a single key at weight +2"
    );
    assert_eq!(
        z.weight(&values_to_tuple(&[
            Value::Float64(0.0),
            Value::VarChar("z".into()),
        ])),
        1
    );
    // The MVCC snapshot agrees: both physical rows exist and key to the same NaN tuple.
    assert_eq!(z, snapshot_table_zset(&db, tid));

    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A durable slot is manifest state, so it must survive a `Database` reopen with its
/// `acked_commit_ts` and `subscription` intact, and `open_cdc_slot` must resume at
/// `acked_commit_ts + 1` -- never re-delivering the acked prefix.
#[test]
fn a_durable_slot_and_its_ack_survive_a_reopen() {
    let dir = test_dir("slot_durability_reopen");
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, acked_ts, unacked_tss) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
            .unwrap();
        let tid = db
            .create_table("t", vec![ColumnDef::new("k", DataType::Int64, false)])
            .unwrap();
        let from_ts = db.latest_commit_ts() + 1;
        let slot = db
            .create_cdc_slot("durable", from_ts, fdb::CdcSubscription::tables([tid]))
            .unwrap();
        assert_eq!(slot.acked_commit_ts, from_ts - 1);

        let mut tss = Vec::new();
        for k in 0..6i64 {
            let mut tx = db.begin_txn();
            tx.insert(tid, vec![Value::Int64(k)]).unwrap();
            tss.push(tx.commit().unwrap());
        }
        let acked_ts = tss[2];
        let mut reader = db.open_cdc_slot("durable").unwrap();
        for _ in 0..3 {
            reader.next_event().unwrap().unwrap();
        }
        reader.ack(acked_ts).unwrap();
        assert_eq!(db.list_cdc_slots()[0].acked_commit_ts, acked_ts);
        drop(db);
        (tid, acked_ts, tss[3..].to_vec())
    };

    let db = Database::open(&dir, cfg).unwrap();
    let slots = db.list_cdc_slots();
    assert_eq!(slots.len(), 1, "the slot must survive the reopen");
    assert_eq!(slots[0].name, "durable");
    assert_eq!(
        slots[0].acked_commit_ts, acked_ts,
        "the acknowledged watermark must survive the reopen, not reset"
    );
    assert_eq!(slots[0].subscription, fdb::CdcSubscription::tables([tid]));
    assert_eq!(db.cdc_stats().min_available_commit_ts, 1);

    // Reading resumes exactly at `acked_commit_ts + 1`.
    let mut reader = db.open_cdc_slot("durable").unwrap();
    let mut seen = Vec::new();
    let mut z = ZSet::new();
    while let Some(b) = reader.next_matching().unwrap() {
        seen.push(b.commit_ts);
        for entry in &b.entries {
            if let CdcEntry::ZSetDelta { delta, .. } = entry {
                z.add_assign(&delta_to_zset(delta));
            }
        }
    }
    assert_eq!(
        seen, unacked_tss,
        "the reopened slot must resume at acked_commit_ts + 1 with no gaps and no replays"
    );
    assert_eq!(
        z,
        ZSet::from_pairs((3..6i64).map(|k| (values_to_tuple(&[Value::Int64(k)]), 1))),
        "the resumed tail must carry exactly the unacked commits"
    );

    // Acking past the end still works after the reopen and stays durable.
    let last = *unacked_tss.last().unwrap();
    reader.ack(last).unwrap();
    drop(reader);
    drop(db);
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    assert_eq!(db.list_cdc_slots()[0].acked_commit_ts, last);
    assert!(
        db.open_cdc_slot("durable")
            .unwrap()
            .next_event()
            .unwrap()
            .is_none(),
        "a fully acked slot resumes past the end of the stream"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The slot-name contract: every operation on a name that does not exist reports
/// `Error::CdcSlotNotFound`, and creating a name that already exists reports
/// `Error::CdcSlotAlreadyExists` instead of silently rebinding (and rewinding) the slot.
#[test]
fn missing_and_duplicate_cdc_slot_names_report_their_own_errors() {
    let dir = test_dir("slot_name_errors");
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                sync_on_commit: false,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
    let tid = db
        .create_table("t", vec![ColumnDef::new("k", DataType::Int64, false)])
        .unwrap();
    {
        let mut tx = db.begin_txn();
        tx.insert(tid, vec![Value::Int64(1)]).unwrap();
        tx.commit().unwrap();
    }

    for err in [
        db.open_cdc_slot("ghost").err(),
        db.drop_cdc_slot("ghost", 1).err(),
    ] {
        assert!(
            matches!(&err, Some(Error::CdcSlotNotFound(name)) if name == "ghost"),
            "expected CdcSlotNotFound(\"ghost\"), got {err:?}"
        );
    }

    let from_ts = db.latest_commit_ts() + 1;
    let slot = db
        .create_cdc_slot("dup", from_ts, fdb::CdcSubscription::tables([tid]))
        .unwrap();
    for err in [
        db.create_cdc_slot("dup", from_ts, fdb::CdcSubscription::AllTables)
            .err(),
        db.create_cdc_slot("dup", 1, fdb::CdcSubscription::tables([tid]))
            .err(),
        db.create_cdc_slot_with_snapshot("dup", fdb::CdcSubscription::AllTables)
            .err(),
    ] {
        assert!(
            matches!(&err, Some(Error::CdcSlotAlreadyExists(name)) if name == "dup"),
            "expected CdcSlotAlreadyExists(\"dup\"), got {err:?}"
        );
    }
    // The rejected re-creations left the original slot untouched.
    assert_eq!(db.list_cdc_slots().len(), 1);
    assert_eq!(db.list_cdc_slots()[0].acked_commit_ts, slot.acked_commit_ts);
    assert_eq!(
        db.list_cdc_slots()[0].subscription,
        fdb::CdcSubscription::tables([tid])
    );

    // Dropping frees the name (so the error was about the live binding, not a reserved word),
    // and the drop itself is not idempotent.
    db.drop_cdc_slot("dup", slot.generation).unwrap();
    assert!(matches!(
        db.drop_cdc_slot("dup",slot.generation),
        Err(Error::CdcSlotNotFound(name)) if name == "dup"
    ));
    db.create_cdc_slot("dup", from_ts, fdb::CdcSubscription::AllTables)
        .unwrap();
    assert_eq!(db.list_cdc_slots().len(), 1);

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every rejection branch of `CdcConfig::validate`, plus the accepting default. A config that
/// validates is the precondition for `Database::open`, so a branch that silently stops firing
/// turns an unopenable database into a corrupt one.
#[test]
fn cdc_config_validate_rejects_every_out_of_range_field() {
    assert!(CdcConfig::default().validate().is_ok());

    let check = |cfg: CdcConfig, needle: &str| match cfg.validate() {
        Err(Error::InvalidConfig(msg)) => assert!(
            msg.contains(needle),
            "expected InvalidConfig mentioning {needle:?}, got {msg:?}"
        ),
        other => panic!("expected InvalidConfig mentioning {needle:?}, got {other:?}"),
    };

    check(
        CdcConfig {
            segment_size_bytes: 511,
            ..Default::default()
        },
        "cdc.segment_size_bytes must be >= 512",
    );
    check(
        CdcConfig {
            segment_size_bytes: 4096,
            max_retention_bytes: 4095,
            ..Default::default()
        },
        "cdc.max_retention_bytes must be >= cdc.segment_size_bytes",
    );
    check(
        CdcConfig {
            wal_chunk_rows: 0,
            ..Default::default()
        },
        "cdc.wal_chunk_rows must be > 0",
    );
    check(
        CdcConfig {
            wal_chunk_bytes: MIN_CDC_WAL_CHUNK_BYTES - 1,
            ..Default::default()
        },
        "cdc.wal_chunk_bytes must be >=",
    );
    check(
        CdcConfig {
            wal_chunk_bytes: MAX_FRAME_PAYLOAD_LEN + 1,
            ..Default::default()
        },
        "cdc.wal_chunk_bytes must be <=",
    );
    check(
        CdcConfig {
            max_txn_frame_bytes: 0,
            ..Default::default()
        },
        "cdc.max_txn_frame_bytes must be > 0",
    );
    check(
        CdcConfig {
            max_txn_frame_bytes: MAX_FRAME_PAYLOAD_LEN + 1,
            ..Default::default()
        },
        "cdc.max_txn_frame_bytes must be <=",
    );

    // New Phase 6D retention & capture validation rules.
    check(
        CdcConfig {
            capture: CdcCaptureMode::Tables(vec![]),
            ..Default::default()
        },
        "Tables list must be nonempty",
    );
    check(
        CdcConfig {
            capture: CdcCaptureMode::Tables(vec![TableId(1), TableId(1)]),
            ..Default::default()
        },
        "contains duplicate table ID",
    );
    check(
        CdcConfig {
            min_retention_secs: 600,
            max_retention_secs: 300,
            ..Default::default()
        },
        "min_retention_secs",
    );
    check(
        CdcConfig {
            view_min_retention_secs: 600,
            view_max_retention_secs: 300,
            ..Default::default()
        },
        "view_min_retention_secs",
    );
    check(
        CdcConfig {
            table_retention: [(TableId(1), CdcRetentionOverride::default())]
                .into_iter()
                .collect(),
            ..Default::default()
        },
        "has no fields set",
    );
    check(
        CdcConfig {
            max_retention_secs: 100,
            table_retention: [(
                TableId(1),
                CdcRetentionOverride {
                    min_retention_secs: Some(200),
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        },
        "min_retention_secs",
    );
    check(
        CdcConfig {
            table_retention: [(
                TableId(1),
                CdcRetentionOverride {
                    max_retention_bytes: Some(0),
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        },
        "max_retention_bytes",
    );
    check(
        CdcConfig {
            view_retention: [(
                fdb::ViewId(1),
                CdcRetentionOverride {
                    max_retention_bytes: Some(0),
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        },
        "max_retention_bytes",
    );

    // The exact boundaries are accepted, so the comparisons are not off by one.
    assert!(
        CdcConfig {
            segment_size_bytes: 512,
            max_retention_bytes: 512,
            wal_chunk_rows: 1,
            wal_chunk_bytes: MIN_CDC_WAL_CHUNK_BYTES,
            max_txn_frame_bytes: MAX_FRAME_PAYLOAD_LEN,
            ..Default::default()
        }
        .validate()
        .is_ok()
    );
    // `Database::set_cdc_config` enforces validation and preserves the previous valid config.
    let dir = test_dir("cdc_config_rejected");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let err = db
        .set_cdc_config(CdcConfig {
            capture: CdcCaptureMode::AllTables,
            wal_chunk_rows: 0,
            ..Default::default()
        })
        .err();
    assert!(
        matches!(&err, Some(Error::InvalidConfig(msg)) if msg.contains("cdc.wal_chunk_rows")),
        "Database::set_cdc_config must refuse an invalid cdc config, got {err:?}"
    );
    assert_eq!(db.cdc_config(), CdcConfig::default());
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A scanned UPDATE or DELETE reads only the columns its expressions name, yet storage still sees
/// complete old and new rows: the CDC log rebuilds the table, the unique and secondary indexes and
/// the view follow, RETURNING reports the new image, and a constraint violation changes nothing.
#[test]
fn mapped_dml_scans_keep_complete_row_images() {
    use fdb::{SqlResult, SqlSession};

    let dir = test_dir("mapped_dml");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
    let mut s = SqlSession::new(Arc::clone(&db));
    for sql in [
        "CREATE TABLE m (id BIGINT NOT NULL UNIQUE, g INT, v BIGINT, doc VARCHAR NOT NULL, tag VARCHAR)",
        "CREATE INDEX m_g ON m (g)",
        "CREATE INDEX m_tag ON m (tag, v)",
        "CREATE MATERIALIZED VIEW mv AS SELECT g, COUNT(*) AS n, SUM(v) AS total FROM m GROUP BY g",
    ] {
        s.execute(sql).unwrap();
    }
    let tid = db.table_id("m").unwrap();
    let mut txn = db.begin_txn();
    for i in 0..200i64 {
        // Documents of every tenth row live in overflow pages.
        let width = if i % 10 == 0 { 9_000 } else { 40 };
        let tag = if i % 7 == 0 {
            Value::Null
        } else {
            Value::VarChar(format!("tag{}", i % 5))
        };
        txn.insert(
            tid,
            vec![
                Value::Int64(i),
                Value::Int32((i % 10) as i32),
                Value::Int64(i * 3),
                Value::VarChar(format!("{i:04}{}", "d".repeat(width))),
                tag,
            ],
        )
        .unwrap();
    }
    txn.commit().unwrap();

    let rows = |s: &mut SqlSession, sql: &str| match s.execute(sql).unwrap() {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("{sql}: {other:?}"),
    };
    let affected = |s: &mut SqlSession, sql: &str| match s.execute(sql).unwrap() {
        SqlResult::Mutation { rows_affected } => rows_affected,
        other => panic!("{sql}: {other:?}"),
    };
    assert_eq!(affected(&mut s, "UPDATE m SET v = v + 1 WHERE g = 3"), 20);
    assert_eq!(
        affected(&mut s, "UPDATE m SET v = 7, g = g + 100 WHERE g = 4"),
        20
    );
    // The predicate reads a column that neither the assignment nor RETURNING needs.
    let mut returned = rows(
        &mut s,
        "UPDATE m SET v = v * 2, tag = 'new' WHERE length(doc) > 8000 AND id < 30 RETURNING tag, id + v, v, _row_id",
    );
    returned.sort_by_key(|r| match r[2] {
        Value::Int64(v) => v,
        _ => unreachable!(),
    });
    let summary: Vec<_> = returned.iter().map(|r| r[..3].to_vec()).collect();
    let image = |id: i64| {
        vec![
            Value::VarChar("new".into()),
            Value::Int64(id + id * 6),
            Value::Int64(id * 6),
        ]
    };
    assert_eq!(summary, [image(0), image(10), image(20)]);
    assert_eq!(
        affected(&mut s, "DELETE FROM m WHERE g = 5 AND v > 300"),
        10
    );
    let gone = rows(
        &mut s,
        "DELETE FROM m WHERE g = 6 AND v < 100 RETURNING doc, id",
    );
    assert_eq!(gone.len(), 3);
    assert!(gone.iter().all(
        |r| matches!((&r[0], &r[1]), (Value::VarChar(d), Value::Int64(i)) if d.starts_with(&format!("{i:04}d")))
    ));

    // A unique violation on a later row undoes the whole statement.
    let before = snapshot_table_zset(&db, tid);
    assert!(s.execute("UPDATE m SET id = 1 WHERE g = 7").is_err());
    assert_eq!(snapshot_table_zset(&db, tid), before);
    // A NOT NULL column is validated even though its old value is not read.
    assert!(s.execute("UPDATE m SET doc = NULL WHERE g = 7").is_err());
    assert_eq!(snapshot_table_zset(&db, tid), before);

    // Index lookups agree with a predicate the index cannot use.
    for (indexed, scanned) in [
        ("g = 3", "g + 0 = 3"),
        ("g = 104", "g + 0 = 104"),
        ("g = 4", "g + 0 = 4"),
        ("tag = 'new'", "tag || '' = 'new'"),
        (
            "tag = 'tag1' AND v < 50",
            "tag || '' = 'tag1' AND v + 0 < 50",
        ),
        ("id = 105", "id + 0 = 105"),
    ] {
        let select = |pred: &str| format!("SELECT * FROM m WHERE {pred} ORDER BY id");
        assert_eq!(
            rows(&mut s, &select(indexed)),
            rows(&mut s, &select(scanned)),
            "{indexed}"
        );
    }
    assert_eq!(
        rows(&mut s, "SELECT * FROM mv ORDER BY g"),
        rows(
            &mut s,
            "SELECT g, COUNT(*), SUM(v) FROM m GROUP BY g ORDER BY g"
        )
    );

    // Replaying the log from the empty table gives the current rows.
    let mut replayed = ZSet::new();
    let mut reader = db.open_cdc_reader(1, None).unwrap();
    while let Some(batch) = reader.next_batch().unwrap() {
        for entry in batch.entries {
            if let CdcEntry::ZSetDelta {
                table_id, delta, ..
            } = entry
                && table_id == tid
            {
                replayed.add_assign(&delta_to_zset(&delta));
            }
        }
    }
    let live = snapshot_table_zset(&db, tid);
    assert_eq!(replayed, live);

    drop((reader, s));
    drop(db);
    let reopened = Database::open(&dir, cfg).unwrap();
    assert_eq!(snapshot_table_zset(&reopened, tid), live);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

trait MatchingEvents {
    fn next_matching(&mut self) -> fdb::Result<Option<fdb::CdcBatch>>;
}
impl MatchingEvents for fdb::CdcSlotReader {
    fn next_matching(&mut self) -> fdb::Result<Option<fdb::CdcBatch>> {
        while let Some(event) = self.next_event()? {
            if let fdb::CdcReadEvent::Batch(b) = event {
                return Ok(Some(b));
            }
        }
        Ok(None)
    }
}

fn scoped(table_id: TableId, predicate: &str) -> fdb::CdcSubscription {
    fdb::CdcSubscription::Tables(vec![fdb::CdcTableSubscription {
        table_id,
        predicate: Some(predicate.into()),
    }])
}

fn assert_no_sentinel(delta: &fdb::ExecBatch) {
    for col in delta.batch.columns() {
        let data = col.to_data();
        for buf in data.buffers() {
            assert!(
                !buf.windows(b"EXCLUDED".len()).any(|x| x == b"EXCLUDED"),
                "excluded row retained in public buffer"
            );
        }
    }
}

#[test]
fn scoped_snapshot_and_signed_crossings_survive_restart_and_keep_dbsp_unfiltered() {
    use fdb::{CdcReadEvent, CdcSubscription, CdcTableSubscription};
    let dir = test_dir("scoped_replicas");
    let cfg = DbConfig::default();
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    db.update_cdc_config(|cdc| {
        cdc.capture = CdcCaptureMode::AllTables;
        cdc.wal_chunk_rows = 1;
    })
    .unwrap();
    let tenant = || ColumnDef::new("tenant_id", DataType::Int64, false);
    let orders = db
        .create_table(
            "orders",
            vec![tenant(), ColumnDef::new("status", DataType::VarChar, true)],
        )
        .unwrap();
    let customers = db.create_table("customers", vec![tenant()]).unwrap();
    let currencies = db
        .create_table(
            "currencies",
            vec![ColumnDef::new("code", DataType::Int64, false)],
        )
        .unwrap();
    let other = db.create_table("other", vec![tenant()]).unwrap();
    let order = |t, status: &str| vec![Value::Int64(t), Value::VarChar(status.into())];
    let mut tx = db.begin_txn();
    let old = order(42, "paid and ready to ship");
    let id = tx.insert(orders, old.clone()).unwrap();
    tx.insert(orders, order(17, "EXCLUDED large backing bytes"))
        .unwrap();
    let draft = tx.insert(orders, order(42, "draft")).unwrap();
    tx.insert(orders, vec![Value::Int64(42), Value::Null])
        .unwrap();
    let customer = tx.insert(customers, vec![Value::Int64(42)]).unwrap();
    tx.insert(currencies, vec![Value::Int64(99)]).unwrap();
    tx.commit().unwrap();
    let scope = CdcSubscription::Tables(vec![
        CdcTableSubscription {
            table_id: currencies,
            predicate: None,
        },
        CdcTableSubscription {
            table_id: orders,
            predicate: Some("tenant_id = 42 AND status <> 'draft'".into()),
        },
        CdcTableSubscription {
            table_id: customers,
            predicate: Some("tenant_id IN (42,43) AND tenant_id BETWEEN 42 AND 42".into()),
        },
    ]);
    let (a, snap) = db.create_cdc_slot_with_snapshot("a", scope).unwrap();
    let (b, snap_b) = db
        .create_cdc_slot_with_snapshot("b", scoped(orders, "tenant_id=17"))
        .unwrap();
    assert_eq!(snap.schemas().len(), 3);
    assert!(matches!(
        db.open_cdc_slot("a"),
        Err(Error::CdcBootstrapPending(_))
    ));
    let mut replica = std::collections::HashMap::<TableId, ZSet<RowTuple>>::new();
    let done = snap
        .scan(|id, delta| {
            assert_no_sentinel(&delta);
            replica
                .entry(id)
                .or_default()
                .add_assign(&delta_to_zset(&delta));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        replica[&orders],
        ZSet::from_pairs([(values_to_tuple(&old), 1)])
    );
    assert_eq!(
        replica[&currencies].weight(&values_to_tuple(&[Value::Int64(99)])),
        1
    );
    done.complete().unwrap();
    let mut second = ZSet::new();
    snap_b
        .scan(|_, delta| {
            second.add_assign(&delta_to_zset(&delta));
            Ok(())
        })
        .unwrap()
        .complete()
        .unwrap();
    assert_eq!(a.acked_commit_ts, b.acked_commit_ts);
    for (name, mode) in [
        ("sv", ViewRefreshMode::Sync),
        ("av", ViewRefreshMode::Async),
    ] {
        db.create_materialized_view(name, "SELECT tenant_id, status FROM orders", mode)
            .unwrap();
    }
    let mut live = db.open_view_cdc_reader("av").unwrap();
    let mut raw = db.open_cdc_reader(a.acked_commit_ts + 1, None).unwrap();
    let mut tx = db.begin_txn();
    tx.update(orders, id, &[(0, Value::Int64(17))]).unwrap();
    tx.update(orders, draft, &[(1, Value::VarChar("released".into()))])
        .unwrap();
    tx.delete(customers, customer).unwrap();
    tx.insert(other, vec![Value::Int64(42)]).unwrap();
    tx.insert(orders, order(5, "EXCLUDED long unrelated data"))
        .unwrap();
    let changed = tx.commit().unwrap();
    assert!(
        db.wait_for_view_commit_ts("av", changed, Some(Duration::from_secs(5)))
            .unwrap()
    );
    assert_eq!(live.next_batch().unwrap().unwrap().commit_ts, changed);
    assert_eq!(raw.next_batch().unwrap().unwrap().entries.len(), 3);
    let mut first = db.open_cdc_slot("a").unwrap();
    let batch = first.next_matching().unwrap().unwrap();
    assert_eq!(batch.commit_ts, changed);
    assert_eq!(batch.entries.len(), 2);
    for e in batch.entries {
        let CdcEntry::ZSetDelta {
            table_id, delta, ..
        } = e
        else {
            panic!()
        };
        assert_no_sentinel(&delta);
        replica
            .get_mut(&table_id)
            .unwrap()
            .add_assign(&delta_to_zset(&delta));
    }
    assert_eq!(
        replica[&orders],
        ZSet::from_pairs([(values_to_tuple(&order(42, "released")), 1)])
    );
    assert_eq!(replica[&customers], ZSet::new());
    assert!(first.ack(changed + 1).is_err());
    let receipt = (a.name.clone(), a.generation, changed);
    // Destination committed, source acknowledgement lost.
    drop((first, raw, live, db));
    let db = Database::open(&dir, cfg).unwrap();
    let mut first = db.open_cdc_slot("a").unwrap();
    let replay = first.next_matching().unwrap().unwrap();
    assert_eq!(
        receipt,
        ("a".to_string(), first.generation(), replay.commit_ts)
    );
    first.ack(changed).unwrap();
    first.ack(changed).unwrap();
    assert!(first.ack(changed - 1).is_err());
    let mut second_reader = db.open_cdc_slot("b").unwrap();
    let tail = second_reader.next_matching().unwrap().unwrap();
    assert_eq!(tail.entries.len(), 1);
    let CdcEntry::ZSetDelta { delta, .. } = &tail.entries[0] else {
        panic!()
    };
    second.add_assign(&delta_to_zset(delta));
    assert_eq!(
        second,
        ZSet::from_pairs([
            (
                values_to_tuple(&order(17, "EXCLUDED large backing bytes")),
                1
            ),
            (values_to_tuple(&order(17, "paid and ready to ship")), 1)
        ])
    );
    for _ in 0..70 {
        let mut tx = db.begin_txn();
        tx.insert(other, vec![Value::Int64(5)]).unwrap();
        tx.commit().unwrap();
    }
    for r in [&mut first, &mut second_reader] {
        let mut count = 0;
        while let Some(event) = r
            .next_event_blocking(Some(Duration::from_millis(100)))
            .unwrap()
        {
            let CdcReadEvent::Progress { through_commit_ts } = event else {
                panic!()
            };
            r.ack(through_commit_ts).unwrap();
            count += 1;
            if through_commit_ts == db.latest_commit_ts() {
                break;
            }
        }
        assert_eq!(count, 2);
        assert!(r.next_event().unwrap().is_none());
    }
    drop((first, second_reader, db));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn scoped_slots_reject_invalid_bindings_and_stale_generations() {
    let dir = test_dir("bad_scope");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let t = db
        .create_table("t", vec![ColumnDef::new("id", DataType::Int64, false)])
        .unwrap();
    for sql in [
        "",
        "id",
        "id = $1",
        "_row_id=5",
        "other.id=1",
        "random() = 0",
        "sum(id)>1",
        "id in (select id from t)",
        "id in (id)",
        "id=1; true",
        "id=1 garbage",
        "row_number() over () = 1",
    ] {
        assert!(
            db.create_cdc_slot_with_snapshot("s", scoped(t, sql))
                .is_err(),
            "{sql}"
        );
    }
    for ids in [vec![], vec![t, t], vec![TableId(999)]] {
        assert!(
            db.create_cdc_slot_with_snapshot("s", fdb::CdcSubscription::tables(ids))
                .is_err()
        );
    }
    assert!(db.list_cdc_slots().is_empty());
    assert!(
        db.create_cdc_slot(
            "s",
            db.latest_commit_ts() + 2,
            fdb::CdcSubscription::AllTables
        )
        .is_err()
    );
    let (old, snap) = db
        .create_cdc_slot_with_snapshot("s", scoped(t, "false"))
        .unwrap();
    let done = snap.scan(|_, _| Ok(())).unwrap();
    db.drop_cdc_slot("s", old.generation).unwrap();
    let slot = db
        .create_cdc_slot(
            "s",
            db.latest_commit_ts() + 1,
            fdb::CdcSubscription::AllTables,
        )
        .unwrap();
    assert!(done.complete().is_err());
    assert!(db.drop_cdc_slot("s", old.generation).is_err());
    let mut reader = db.open_cdc_slot("s").unwrap();
    let blocked = thread::spawn(move || {
        assert!(matches!(
            reader.next_event_blocking(None),
            Err(Error::CdcStaleGeneration(_))
        ));
        assert!(reader.ack(slot.acked_commit_ts).is_err());
    });
    db.drop_cdc_slot("s", slot.generation).unwrap();
    blocked.join().unwrap();
    drop(db);
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let new = db
        .create_cdc_slot(
            "s",
            db.latest_commit_ts() + 1,
            fdb::CdcSubscription::AllTables,
        )
        .unwrap();
    assert!(new.generation > slot.generation);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn scoped_historical_defaults_ddl_and_reused_table_identity() {
    let dir = test_dir("history_scope");
    let cfg = DbConfig::default();
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
    let col = ColumnDef::new("id", DataType::Int64, false);
    let t = db.create_table("t", vec![col.clone()]).unwrap();
    let mut tx = db.begin_txn();
    tx.insert(t, vec![Value::Int64(8)]).unwrap();
    tx.commit().unwrap();
    db.alter_table_add_column(
        t,
        ColumnDef::new("code", DataType::Int64, false).with_default(Value::Int64(17)),
    )
    .unwrap();
    db.create_cdc_slot("fixed", 1, scoped(t, "code=17"))
        .unwrap();
    db.drop_table("t").unwrap();
    db.create_table("t", vec![col]).unwrap();
    db.checkpoint().unwrap();
    let last = db.latest_commit_ts();
    drop(db);
    let db = Database::open(&dir, cfg).unwrap();
    assert_eq!(db.latest_commit_ts(), last);
    let mut reader = db.open_cdc_slot("fixed").unwrap();
    let mut count = 0;
    while let Some(b) = reader.next_matching().unwrap() {
        match &b.entries[0] {
            CdcEntry::Ddl(ddl) => assert_eq!(ddl.table_id(), t),
            CdcEntry::ZSetDelta {
                schema_version,
                delta,
                ..
            } => {
                assert_eq!(*schema_version, 1);
                assert_eq!(delta.num_columns(), 1);
            }
            _ => panic!(),
        }
        count += 1;
    }
    assert_eq!(count, 4);
    assert_eq!(reader.position(), last);
    reader.ack(last).unwrap();
    drop((reader, db));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn scoped_pressure_and_late_errors_are_retryable_at_the_same_commit() {
    let dir = test_dir("scoped_pressure");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let col = ColumnDef::new("x", DataType::Int64, false);
    let t = db.create_table("t", vec![col.clone()]).unwrap();
    let u = db.create_table("u", vec![col]).unwrap();
    db.create_cdc_slot("safe", 1, scoped(t, "x = 0 OR 10 / x > 0"))
        .unwrap();
    db.create_cdc_slot(
        "bad",
        1,
        fdb::CdcSubscription::Tables(vec![
            fdb::CdcTableSubscription {
                table_id: t,
                predicate: None,
            },
            fdb::CdcTableSubscription {
                table_id: u,
                predicate: Some("10 / x > 0".into()),
            },
        ]),
    )
    .unwrap();
    let mut tx = db.begin_txn();
    for x in [0, 0, 1, -1] {
        tx.insert(t, vec![Value::Int64(x)]).unwrap();
    }
    tx.insert(u, vec![Value::Int64(0)]).unwrap();
    let ts = tx.commit().unwrap();
    let mut safe = db.open_cdc_slot("safe").unwrap();
    let mut bad = db.open_cdc_slot("bad").unwrap();
    let mut pressure = db.memory_manager().reserve("test", None);
    pressure
        .try_grow(db.memory_manager().available_bytes())
        .unwrap();
    assert!(matches!(
        safe.next_event(),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    assert_eq!(safe.position(), 0);
    drop(pressure);
    let batch = safe.next_matching().unwrap().unwrap();
    assert_eq!(batch.commit_ts, ts);
    let CdcEntry::ZSetDelta { delta, .. } = &batch.entries[0] else {
        panic!()
    };
    assert_eq!(delta.num_rows(), 2);
    assert_eq!(
        delta_to_zset(delta).weight(&values_to_tuple(&[Value::Int64(0)])),
        2
    );
    let alias = delta.batch.column(0).clone();
    drop(batch);
    assert!(db.memory_manager().view_cdc_used_bytes() > 0);
    drop(alias);
    for _ in 0..2 {
        assert!(bad.next_event().is_err());
        assert_eq!(bad.position(), 0);
        assert!(bad.ack(ts).is_err());
        assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
    }
    drop((bad, safe, db));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Nanoseconds this thread has spent on a CPU, which excludes waiting for I/O.
fn thread_cpu_ns() -> u64 {
    std::fs::read_to_string("/proc/thread-self/schedstat")
        .ok()
        .and_then(|s| s.split_whitespace().next()?.parse().ok())
        .unwrap_or(0)
}

/// Writes the same mutations with zero, one and three slots, then reads them back. Each reader
/// gets a fresh `Database`, so the memory high-water mark is that reader's own scratch.
#[test]
#[ignore = "local timing comparison for Phase 6A"]
fn scoped_reader_costs() {
    const PREDICATES: [&str; 3] = ["k = 0", "false", "k BETWEEN 0 AND 15"];
    let cfg = DbConfig::default();
    // Interleave the configurations, so drift in the machine's load affects all of them.
    let mut latencies: [Vec<Duration>; 3] = Default::default();
    for round in 0..5 {
        for (config, slots) in [0, 1, 3].into_iter().enumerate() {
            let dir = test_dir("slot_costs");
            let db = Database::open(&dir, cfg.clone()).unwrap();
            db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
                .unwrap();
            let t = db
                .create_table("t", vec![ColumnDef::new("k", DataType::Int64, false)])
                .unwrap();
            for p in &PREDICATES[..slots] {
                db.create_cdc_slot(p, db.latest_commit_ts() + 1, scoped(t, p))
                    .unwrap();
            }
            let syncs = db.wal_stats().sync_epochs;
            for _ in 0..200 {
                let mut tx = db.begin_txn();
                for k in 0..32 {
                    tx.insert(t, vec![Value::Int64(k)]).unwrap();
                }
                let start = std::time::Instant::now();
                tx.commit().unwrap();
                latencies[config].push(start.elapsed());
            }
            let stats = db.cdc_stats();
            if round == 0 {
                eprintln!(
                    "slots={slots} syncs={} log={} retained={}",
                    db.wal_stats().sync_epochs - syncs,
                    stats.total_bytes_appended,
                    stats.bytes_retained
                );
            }
            drop(db);
            if round == 0 {
                for p in &PREDICATES[..slots] {
                    let db = Database::open(&dir, cfg.clone()).unwrap();
                    let mut reader = db.open_cdc_slot(p).unwrap();
                    while reader.next_event().unwrap().is_some() {}
                    let scratch = db.memory_manager().peak_bytes();
                    // The CPU clock advances in ticks of about 1 ms, so repeat the read.
                    const PASSES: u32 = 300;
                    let (start, cpu) = (std::time::Instant::now(), thread_cpu_ns());
                    for _ in 0..PASSES {
                        let mut again = db.open_cdc_slot(p).unwrap();
                        while again.next_event().unwrap().is_some() {}
                    }
                    eprintln!(
                        "  {p:?} elapsed={:?} cpu={:?} scratch={scratch} {:?}",
                        start.elapsed() / PASSES,
                        Duration::from_nanos(thread_cpu_ns() - cpu) / PASSES,
                        reader.stats()
                    );
                }
            }
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
    for (slots, mut times) in [0, 1, 3].into_iter().zip(latencies) {
        times.sort_unstable();
        eprintln!(
            "slots={slots} commits={} p50={:?} p95={:?}",
            times.len(),
            times[times.len() / 2],
            times[times.len() * 95 / 100]
        );
    }
}

/// The snapshot callback runs with no lock held, so anything may happen to the slot meanwhile.
/// Each way of losing it must stop the scan and release the MVCC pin.
#[test]
fn scoped_snapshot_scan_stops_when_its_slot_expires_is_dropped_or_is_cancelled() {
    let dir = test_dir("snapshot_lost");
    let cfg = DbConfig::default();
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    db.update_cdc_config(|cdc| {
        cdc.segment_size_bytes = 1024;
        cdc.max_retention_bytes = 4096;
    })
    .unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("x", DataType::Int64, false)])
        .unwrap();
    let insert = || {
        let mut tx = db.begin_txn();
        let id = tx.insert(t, vec![Value::Int64(8)]).unwrap();
        tx.commit().unwrap();
        id
    };
    for case in ["expired", "dropped", "cancelled"] {
        let victim = insert();
        let (slot, snap) = db
            .create_cdc_slot_with_snapshot("s", scoped(t, "x = 8"))
            .unwrap();
        let mut tx = db.begin_txn();
        tx.delete(t, victim).unwrap();
        tx.commit().unwrap();
        let result = snap.scan(|_, _| {
            assert_eq!(
                db.vacuum(t).unwrap().slots_reclaimed,
                0,
                "the snapshot must pin the deleted row"
            );
            match case {
                "expired" => {
                    while db.cdc_stats().min_available_commit_ts <= slot.acked_commit_ts + 1 {
                        insert();
                    }
                }
                "dropped" => db.drop_cdc_slot("s", slot.generation).unwrap(),
                _ => return Err(Error::Unsupported("cancelled".into())),
            }
            Ok(())
        });
        match (case, result.err().expect(case)) {
            ("expired", Error::CdcSlotExpired { .. })
            | ("dropped", Error::CdcStaleGeneration(_))
            | ("cancelled", Error::Unsupported(_)) => {}
            (_, err) => panic!("{case}: {err:?}"),
        }
        assert!(db.vacuum(t).unwrap().slots_reclaimed > 0, "{case}");
        if case != "dropped" {
            assert!(matches!(
                db.open_cdc_slot("s"),
                Err(Error::CdcBootstrapPending(_))
            ));
            db.drop_cdc_slot("s", slot.generation).unwrap();
        }
        // A replacement generation bootstraps normally.
        let (fresh, snap) = db
            .create_cdc_slot_with_snapshot("s", scoped(t, "x = 8"))
            .unwrap();
        assert!(fresh.generation > slot.generation);
        snap.scan(|_, _| Ok(())).unwrap().complete().unwrap();
        db.open_cdc_slot("s").unwrap();
        db.drop_cdc_slot("s", fresh.generation).unwrap();
    }
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A frame older than an added column gets that column's default only if the predicate reads
/// it. The default here would need far more memory than the database has.
#[test]
fn scoped_historical_frames_skip_defaults_the_predicate_does_not_read() {
    let dir = test_dir("history_operands");
    let mut cfg = DbConfig::default();
    cfg.exec.memory_limit_bytes = 8 * 1024 * 1024;
    let db = Database::open(&dir, cfg).unwrap();
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("id", DataType::Int64, false)])
        .unwrap();
    let mut tx = db.begin_txn();
    for id in 0..4096 {
        tx.insert(t, vec![Value::Int64(id)]).unwrap();
    }
    let ts = tx.commit().unwrap();
    db.alter_table_add_column(
        t,
        ColumnDef::new("note", DataType::VarChar, false)
            .with_default(Value::VarChar("d".repeat(4096))),
    )
    .unwrap();
    db.create_cdc_slot("id", ts, scoped(t, "id < 3")).unwrap();
    db.create_cdc_slot("note", ts, scoped(t, "note = 'd'"))
        .unwrap();
    let mut reader = db.open_cdc_slot("id").unwrap();
    let batch = reader.next_matching().unwrap().unwrap();
    let CdcEntry::ZSetDelta { delta, .. } = &batch.entries[0] else {
        panic!()
    };
    assert_eq!((delta.num_rows(), delta.num_columns()), (3, 1));
    assert!(matches!(
        db.open_cdc_slot("note").unwrap().next_event(),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    drop((batch, reader, db));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Acknowledging progress alone must release segments, and must survive a reopen.
#[test]
fn a_slot_that_never_matches_releases_segments_by_acknowledging_progress() {
    let dir = test_dir("no_match_gc");
    let cfg = DbConfig::default();
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.update_cdc_config(|cdc| cdc.segment_size_bytes = 1024)
        .unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("x", DataType::Int64, false)])
        .unwrap();
    let start = db.latest_commit_ts() + 1;
    db.create_cdc_slot("s", start, scoped(t, "false")).unwrap();
    for x in 0..150 {
        let mut tx = db.begin_txn();
        tx.insert(t, vec![Value::Int64(x)]).unwrap();
        tx.commit().unwrap();
    }
    let retained = db.cdc_stats();
    assert!(retained.segments > 10);
    assert_eq!(retained.segments_gc_deleted, 0, "unmatched history is kept");
    let mut reader = db.open_cdc_slot("s").unwrap();
    let mut acked = start - 1;
    while let Some(event) = reader.next_event().unwrap() {
        let fdb::CdcReadEvent::Progress { through_commit_ts } = event else {
            panic!("nothing matches")
        };
        assert!(through_commit_ts > acked);
        acked = through_commit_ts;
        reader.ack(acked).unwrap();
    }
    assert_eq!(acked, db.latest_commit_ts());
    assert_eq!(db.cdc_stats().segments, 1);
    drop((reader, db));
    let db = Database::open(&dir, cfg).unwrap();
    let mut reader = db.open_cdc_slot("s").unwrap();
    assert_eq!(reader.position(), acked);
    assert!(reader.next_event().unwrap().is_none());
    drop((reader, db));
    std::fs::remove_dir_all(dir).unwrap();
}

fn view_event(r: &mut fdb::CdcSlotReader, name: &str) -> (u64, fdb::TxnId, ZSet<RowTuple>) {
    let event = r
        .next_event_blocking(Some(Duration::from_secs(8)))
        .unwrap()
        .expect("view output stalled");
    let fdb::CdcReadEvent::Batch(b) = event else {
        panic!("unexpected progress {event:?}")
    };
    let [
        CdcEntry::ViewZSetDelta {
            view_name, delta, ..
        },
    ] = b.entries.as_slice()
    else {
        panic!("mixed scopes")
    };
    assert_eq!(view_name, name);
    let cancel = AtomicBool::new(false);
    let mut scan = delta.scan_all(&cancel).unwrap();
    let mut z = ZSet::new();
    while let Some(b) = scan.next_payload_batch().unwrap() {
        z.add_assign(&delta_to_zset(&b));
    }
    (b.commit_ts, b.txn_id, z)
}

#[test]
fn durable_view_disconnected_replacements_survive_replay() {
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let dir = test_dir(&format!("tenant_sales_{mode:?}"));
        let mut cfg = DbConfig {
            sync_on_commit: false,
            ..Default::default()
        };
        cfg.exec.view_checkpoint_delta_bytes = 0;
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let orders = db
            .create_table(
                "orders",
                vec![
                    ColumnDef::new("tenant_id", DataType::Int64, false),
                    ColumnDef::new("amount", DataType::Int64, false),
                ],
            )
            .unwrap();
        let row = |amount| vec![Value::Int64(42), Value::Int64(amount)];
        let mut tx = db.begin_txn();
        tx.insert(orders, row(100)).unwrap();
        tx.commit().unwrap();
        let v = db
            .create_materialized_view(
                "tenant_sales",
                "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id",
                mode,
            )
            .unwrap();
        db.create_materialized_view("other", "SELECT amount FROM orders", mode)
            .unwrap();
        let (a, snap) = db
            .create_view_cdc_slot_with_snapshot("all", "tenant_sales")
            .unwrap();
        let mut z = ZSet::new();
        snap.scan(|b| {
            z.add_assign(&delta_to_zset(&b));
            Ok(())
        })
        .unwrap()
        .complete()
        .unwrap();
        assert_eq!(z, ZSet::from_pairs([(values_to_tuple(&row(100)), 1)]));
        let (b, snap) = db
            .create_filtered_view_cdc_slot_with_snapshot(
                "filtered",
                "tenant_sales",
                "tenant_id = 42 AND total >= 125",
            )
            .unwrap();
        assert_eq!(a.view_epoch, Some(a.generation));
        assert_eq!(a.view_epoch, b.view_epoch);
        snap.scan(|_| panic!("filtered initial state"))
            .unwrap()
            .complete()
            .unwrap();
        assert!(db.drop_view("tenant_sales").is_err());
        assert!(
            db.create_cdc_slot(
                "all",
                a.acked_commit_ts + 1,
                fdb::CdcSubscription::AllTables
            )
            .is_err()
        );
        assert!(
            db.create_cdc_slot("base", a.acked_commit_ts + 1, a.subscription.clone())
                .is_err()
        );
        let mut tx = db.begin_txn();
        let id = tx.insert(orders, row(50)).unwrap();
        let t1 = tx.txn_id();
        let first = tx.commit().unwrap();
        let mut tx = db.begin_txn();
        tx.delete(orders, id).unwrap();
        let t2 = tx.txn_id();
        let second = tx.commit().unwrap();
        assert_eq!(
            db.view_checkpoint_commit_ts("tenant_sales").unwrap(),
            Some(a.acked_commit_ts)
        );
        drop(v);
        drop(db);
        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert_eq!(db.stats().view_recovery.base_scans, 0);
        let mut full = db.open_cdc_slot("all").unwrap();
        let mut subset = db.open_cdc_slot("filtered").unwrap();
        for (ts, txn, sign) in [(first, t1, 1), (second, t2, -1)] {
            let change = ZSet::from_pairs([
                (values_to_tuple(&row(100)), -sign),
                (values_to_tuple(&row(150)), sign),
            ]);
            assert_eq!(view_event(&mut full, "tenant_sales"), (ts, txn, change));
            assert_eq!(
                view_event(&mut subset, "tenant_sales"),
                (
                    ts,
                    txn,
                    ZSet::from_pairs([(values_to_tuple(&row(150)), sign)])
                )
            );
            subset.ack(ts).unwrap();
        }
        let history = db
            .create_view_cdc_slot("history", "tenant_sales", first, None)
            .unwrap();
        db.drop_cdc_slot("all", a.generation).unwrap();
        assert!(full.ack(second).is_err());
        db.checkpoint().unwrap();
        drop(db);
        let db = Database::open(&dir, cfg).unwrap();
        let mut hist = db.open_cdc_slot("history").unwrap();
        assert_eq!(view_event(&mut hist, "tenant_sales").0, first);
        assert_eq!(view_event(&mut hist, "tenant_sales").0, second);
        hist.ack(second).unwrap();
        assert_eq!(history.view_epoch, b.view_epoch);
        let ddl_only = db
            .create_table(
                "ddl_only",
                vec![ColumnDef::new("x", DataType::Int64, false)],
            )
            .unwrap();
        // Commit on an unrelated (unwatched) table advances the database commit frontier
        // without changing `tenant_sales`, exercising `Progress` delivery.
        let mut tx = db.begin_txn();
        tx.insert(ddl_only, vec![Value::Int64(1)]).unwrap();
        tx.commit().unwrap();
        let mut r = db.open_cdc_slot("filtered").unwrap();
        let head = db.latest_commit_ts();
        assert!(
            matches!(r.next_event_blocking(Some(Duration::from_secs(5))).unwrap(),Some(fdb::CdcReadEvent::Progress{through_commit_ts}) if through_commit_ts==head)
        );
        r.ack(head).unwrap();
        db.drop_cdc_slot("history", history.generation).unwrap();
        db.drop_cdc_slot("filtered", b.generation).unwrap();
        assert!(db.drop_view("tenant_sales").unwrap());
    }
}

#[test]
fn durable_view_retention_expires_only_overtaken_generations() {
    let dir = test_dir("view_retention");
    let cfg = DbConfig::default();
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.update_cdc_config(|cdc| cdc.view_max_retention_bytes = 150)
        .unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("x", DataType::Int64, true)])
        .unwrap();
    db.create_materialized_view("v", "SELECT x FROM t", ViewRefreshMode::Sync)
        .unwrap();
    db.create_materialized_view(
        "u",
        "SELECT x FROM t WHERE x IS NULL",
        ViewRefreshMode::Sync,
    )
    .unwrap();
    let base = db
        .create_cdc_slot(
            "base",
            db.latest_commit_ts() + 1,
            fdb::CdcSubscription::AllTables,
        )
        .unwrap();
    let (other, _) = db.create_view_cdc_slot_with_snapshot("other", "u").unwrap();
    let (slow, old) = db.create_view_cdc_slot_with_snapshot("slow", "v").unwrap();
    let pending = old.scan(|_| panic!()).unwrap();
    let (fast, s) = db.create_view_cdc_slot_with_snapshot("fast", "v").unwrap();
    s.scan(|_| panic!()).unwrap().complete().unwrap();
    let mut reader = db.open_cdc_slot("fast").unwrap();
    for i in 0..3 {
        let mut tx = db.begin_txn();
        tx.insert(t, vec![Value::Int64(i)]).unwrap();
        let ts = tx.commit().unwrap();
        assert_eq!(view_event(&mut reader, "v").0, ts);
        if i == 1 {
            assert!(db.create_view_cdc_slot("early", "v", ts - 1, None).is_err());
            let h = db
                .create_view_cdc_slot("from_floor", "v", ts, None)
                .unwrap();
            db.drop_cdc_slot("from_floor", h.generation).unwrap();
        }
        reader.ack(ts).unwrap();
    }
    assert!(matches!(
        pending.complete(),
        Err(Error::CdcSlotExpired { .. })
    ));
    db.checkpoint().unwrap();
    drop(db);
    let db = Database::open(&dir, cfg.clone()).unwrap();
    assert!(matches!(
        db.open_cdc_slot("slow"),
        Err(Error::CdcSlotExpired { .. })
    ));
    assert!(matches!(
        db.open_cdc_slot("other"),
        Err(Error::CdcBootstrapPending(_))
    ));
    assert!(db.open_cdc_slot("base").is_ok());
    db.drop_cdc_slot("fast", fast.generation).unwrap();
    assert!(db.drop_view("v").is_err());
    let (fresh, s) = db.create_view_cdc_slot_with_snapshot("fresh", "v").unwrap();
    assert_ne!(fresh.view_epoch, slow.view_epoch);
    let mut count = 0;
    s.scan(|b| {
        count += b.num_rows();
        Ok(())
    })
    .unwrap()
    .complete()
    .unwrap();
    assert_eq!(count, 3);
    let mut tx = db.begin_txn();
    for i in 10..110 {
        tx.insert(t, vec![Value::Int64(i)]).unwrap();
    }
    tx.commit().unwrap();
    db.checkpoint().unwrap();
    assert!(matches!(
        db.open_cdc_slot("fresh"),
        Err(Error::CdcSlotExpired { .. })
    ));
    for slot in [base, other, slow, fresh] {
        db.drop_cdc_slot(&slot.name, slot.generation).unwrap();
    }
    assert!(db.drop_view("v").unwrap());
}

/// A destination that commits changes and receipts together, as docs/CDC.md asks for.
#[derive(Default)]
struct Destination {
    state: ZSet<RowTuple>,
    receipts: std::collections::HashSet<(String, u64, u64)>,
}

impl Destination {
    fn apply(&mut self, r: &fdb::CdcSlotReader, slot: &str, ts: u64, change: &ZSet<RowTuple>) {
        if self.receipts.insert((slot.into(), r.generation(), ts)) {
            self.state.add_assign(change);
        }
    }
}

/// Everything through the last commit, checked for leaked rows, with one acknowledgement at the
/// end if asked.
fn view_tail(db: &Database, slot: &str, ack: bool) -> Vec<(u64, ZSet<RowTuple>)> {
    let mut r = db.open_cdc_slot(slot).unwrap();
    let mut out = Vec::new();
    while r.position() < db.latest_commit_ts() {
        let event = r.next_event_blocking(Some(Duration::from_secs(8))).unwrap();
        if let fdb::CdcReadEvent::Batch(b) = event.expect("view output stalled") {
            let CdcEntry::ViewZSetDelta { delta, .. } = &b.entries[0] else {
                panic!("not a view change")
            };
            let cancel = AtomicBool::new(false);
            let mut scan = delta.scan_all(&cancel).unwrap();
            let mut z = ZSet::new();
            while let Some(b) = scan.next_payload_batch().unwrap() {
                if slot != "all" {
                    assert_no_sentinel(&b);
                }
                z.add_assign(&delta_to_zset(&b));
            }
            out.push((b.commit_ts, z));
        }
    }
    if ack {
        r.ack(r.position()).unwrap();
    }
    out
}

/// `P(V[S])` plus the selected changes is `P(V[t])` at every commit, with duplicates, NULLs and
/// rows that enter or leave the selection.
#[test]
fn durable_view_filter_selects_signed_rows_at_every_cut() {
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let dir = test_dir(&format!("view_filter_{mode:?}"));
        let cfg = DbConfig::default();
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let mut sql = fdb::SqlSession::new(db.clone());
        sql.execute_batch(
            "CREATE TABLE t(id BIGINT NOT NULL, s VARCHAR, n BIGINT);
             INSERT INTO t VALUES (1, 'kept by the filter', 10), (2, 'EXCLUDED for being small', 1),
                (3, NULL, 50), (4, 'kept by the filter', 10), (5, 'EXCLUDED for being NULL', NULL)",
        )
        .unwrap();
        let v = db
            .create_materialized_view("v", "SELECT s, n FROM t", mode)
            .unwrap();
        db.wait_for_view_commit_ts("v", db.latest_commit_ts(), None)
            .unwrap();
        let predicate = "n >= 10 AND COALESCE(s, 'x') <> 'skip'";
        let (_, snapshot) = db
            .create_filtered_view_cdc_slot_with_snapshot("some", "v", predicate)
            .unwrap();
        let mut some = Destination::default();
        snapshot
            .scan(|b| {
                assert_no_sentinel(&b);
                some.state.add_assign(&delta_to_zset(&b));
                Ok(())
            })
            .unwrap()
            .complete()
            .unwrap();
        let (_, snapshot) = db.create_view_cdc_slot_with_snapshot("all", "v").unwrap();
        snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
        let want = |sql: &mut fdb::SqlSession| {
            let query = format!("SELECT s, n FROM t WHERE {predicate}");
            let fdb::SqlResult::Query { rows, .. } = sql.execute(&query).unwrap() else {
                panic!()
            };
            let mut z = ZSet::new();
            for row in rows {
                z.add_assign(&ZSet::from_pairs([(values_to_tuple(&row), 1)]));
            }
            z
        };
        assert_eq!(some.state, want(&mut sql));
        let mut cuts = Vec::new();
        // Where a row enters or leaves the selection, its other image must not be delivered.
        for statement in [
            "INSERT INTO t VALUES (6, 'kept by the filter', 10), (7, 'EXCLUDED too', 2)",
            "UPDATE t SET s = 'large enough now', n = 30 WHERE id = 2",
            "UPDATE t SET s = 'renamed, still in the selection' WHERE id = 2",
            "UPDATE t SET n = NULL WHERE id = 1",
            "UPDATE t SET n = n WHERE id = 4",
            "UPDATE t SET id = 40 WHERE id = 4",
            "UPDATE t SET s = 'EXCLUDED and not selected' WHERE id = 5",
            "UPDATE t SET s = 'skip' WHERE id = 3",
            "DELETE FROM t WHERE id = 6",
            "DELETE FROM t",
        ] {
            sql.execute(statement).unwrap();
            cuts.push((db.latest_commit_ts(), want(&mut sql)));
        }
        drop((sql, v));
        drop(Arc::into_inner(db).unwrap());
        let db = Database::open(&dir, cfg).unwrap();
        let reader = db.open_cdc_slot("some").unwrap();
        let mut tail = view_tail(&db, "some", false).into_iter().peekable();
        for (ts, want) in cuts {
            while let Some((at, change)) = tail.next_if(|(at, _)| *at <= ts) {
                some.apply(&reader, "some", at, &change);
            }
            assert_eq!(some.state, want, "{mode:?} at {ts}");
        }
        // The source did not hear of any of it. The receipts make the repetition harmless.
        for (ts, change) in view_tail(&db, "some", true) {
            some.apply(&reader, "some", ts, &change);
        }
        assert_eq!(some.state, ZSet::new());
        assert!(view_tail(&db, "some", false).is_empty());
        assert!(view_tail(&db, "all", true).len() >= 8);
    }
}

/// An expression that fails on the last block delivers nothing of the commit, keeps no memory
/// and fails again the same way. Other slots are not concerned.
#[test]
fn durable_view_filter_failure_leaves_the_commit_undelivered() {
    let dir = test_dir("view_late_failure");
    let mut cfg = DbConfig::default();
    cfg.exec.target_batch_size = 64;
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut sql = fdb::SqlSession::new(db.clone());
    sql.execute_batch(
        "CREATE TABLE t(n BIGINT);
         CREATE MATERIALIZED VIEW v AS SELECT n FROM t",
    )
    .unwrap();
    for (name, predicate) in [("bad", "100 / (n - 999) < 1"), ("good", "n >= 998")] {
        let (_, snapshot) = db
            .create_filtered_view_cdc_slot_with_snapshot(name, "v", predicate)
            .unwrap();
        snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
    }
    sql.execute("INSERT INTO t VALUES (1)").unwrap();
    let before = db.latest_commit_ts();
    let values: Vec<_> = (0..1000).map(|n| format!("({n})")).collect();
    sql.execute(&format!("INSERT INTO t VALUES {}", values.join(",")))
        .unwrap();
    assert_eq!(view_tail(&db, "good", true).len(), 1);
    let mut r = db.open_cdc_slot("bad").unwrap();
    while r.position() < before {
        r.next_event_blocking(Some(Duration::from_secs(5)))
            .unwrap()
            .unwrap();
    }
    let mut used = None;
    for _ in 0..3 {
        let blocks = r.stats().blocks_decoded;
        assert!(r.next_event().is_err());
        assert_eq!(r.position(), before);
        assert_eq!(r.stats().blocks_decoded, blocks, "a failure is not counted");
        let now = db.memory_manager().used_bytes();
        assert_eq!(*used.get_or_insert(now), now);
    }
    assert!(r.ack(before + 1).is_err());
    r.ack(before).unwrap();
}

/// Handles belong to one generation, and names are shared with base slots.
#[test]
fn durable_view_handles_do_not_outlive_their_generation() {
    let dir = test_dir("view_handles");
    let cfg = DbConfig::default();
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let mut sql = fdb::SqlSession::new(db.clone());
    sql.execute_batch(
        "CREATE TABLE t(n BIGINT);
         CREATE MATERIALIZED VIEW v AS SELECT n FROM t;
         CREATE MATERIALIZED VIEW w AS SELECT n FROM t",
    )
    .unwrap();
    let insert = |n: i64| {
        fdb::SqlSession::new(db.clone())
            .execute(&format!("INSERT INTO t VALUES ({n})"))
            .unwrap();
        db.latest_commit_ts()
    };
    insert(1);
    let (old, snapshot) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    let stale = snapshot.scan(|_| Ok(())).unwrap();
    assert!(matches!(
        db.open_cdc_slot("s"),
        Err(Error::CdcBootstrapPending(_))
    ));
    // Same name and view, then another view, then a base slot.
    db.drop_cdc_slot("s", old.generation).unwrap();
    let (new, snapshot) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    assert!(matches!(
        stale.complete(),
        Err(Error::CdcStaleGeneration(_))
    ));
    assert!(matches!(
        db.open_cdc_slot("s"),
        Err(Error::CdcBootstrapPending(_))
    ));
    assert!(db.drop_cdc_slot("s", old.generation).is_err());
    snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
    let ts = insert(2);
    let mut reader = db.open_cdc_slot("s").unwrap();
    assert_eq!(view_event(&mut reader, "v").0, ts);
    db.drop_cdc_slot("s", new.generation).unwrap();
    let (other, snapshot) = db.create_view_cdc_slot_with_snapshot("s", "w").unwrap();
    assert!(other.view_epoch > new.view_epoch);
    assert!(matches!(reader.ack(ts), Err(Error::CdcStaleGeneration(_))));
    assert!(matches!(
        reader.next_event(),
        Err(Error::CdcStaleGeneration(_))
    ));
    drop(snapshot);
    db.drop_cdc_slot("s", other.generation).unwrap();
    let base = db
        .create_cdc_slot("s", ts + 1, fdb::CdcSubscription::AllTables)
        .unwrap();
    assert!(matches!(
        db.create_view_cdc_slot_with_snapshot("s", "v"),
        Err(Error::CdcSlotAlreadyExists(_))
    ));
    assert!(matches!(reader.ack(ts), Err(Error::CdcStaleGeneration(_))));
    db.drop_cdc_slot("s", base.generation).unwrap();
    // Neither a missing view nor a bad predicate leaves anything behind.
    for (view, predicate) in [("t", "n > 1"), ("v", "m > 1"), ("v", "n"), ("v", " ")] {
        assert!(
            db.create_filtered_view_cdc_slot_with_snapshot("s", view, predicate)
                .is_err(),
            "{view} {predicate}"
        );
    }
    assert!(db.list_cdc_slots().is_empty());
    assert!(db.create_view_cdc_slot("s", "v", ts, None).is_err());
    assert!(db.view_cdc_stats("v").unwrap().is_none());
    // Once the last slot is gone, the view goes back to maintaining no output at all.
    insert(3);
    assert!(db.drop_view("v").unwrap());
    drop((reader, sql));
    drop(db);
    let db = Database::open(&dir, cfg).unwrap();
    assert!(db.view_cdc_stats("w").unwrap().is_none());
}

/// Commits that do not concern a slot still move it, in bounded steps, across a reopen.
#[test]
fn durable_view_progress_can_be_acknowledged_and_resumed() {
    let dir = test_dir("view_progress");
    let cfg = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let mut sql = fdb::SqlSession::new(db.clone());
    sql.execute_batch(
        "CREATE TABLE t(n BIGINT); CREATE TABLE unrelated(n BIGINT);
         CREATE MATERIALIZED VIEW v AS SELECT n FROM t",
    )
    .unwrap();
    let (_, snapshot) = db
        .create_filtered_view_cdc_slot_with_snapshot("s", "v", "n < 0")
        .unwrap();
    snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
    for n in 0..200 {
        sql.execute(&format!("INSERT INTO t VALUES ({n})")).unwrap();
    }
    let mut r = db.open_cdc_slot("s").unwrap();
    let start = r.position();
    // The writer may still be busy. What one call examines is bounded either way.
    db.checkpoint().unwrap();
    let Some(fdb::CdcReadEvent::Progress { through_commit_ts }) = r.next_event().unwrap() else {
        panic!("nothing matches")
    };
    assert_eq!(through_commit_ts, start + 64);
    assert!(r.ack(through_commit_ts + 1).is_err());
    r.ack(through_commit_ts).unwrap();
    drop((r, sql));
    drop(Arc::into_inner(db).unwrap());
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let r = db.open_cdc_slot("s").unwrap();
    assert_eq!(r.position(), through_commit_ts);
    assert!(view_tail(&db, "s", true).is_empty());
    let mut sql = fdb::SqlSession::new(db.clone());
    for n in 0..5 {
        sql.execute(&format!("INSERT INTO unrelated VALUES ({n})"))
            .unwrap();
    }
    sql.execute("INSERT INTO t VALUES (-1)").unwrap();
    assert_eq!(view_tail(&db, "s", true).len(), 1);
}

/// `pax-inspect verify` reads the output of subscribed views, and damage in it is an error.
#[test]
fn durable_view_output_is_checked_by_pax_inspect() {
    let dir = test_dir("view_inspect");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut sql = fdb::SqlSession::new(db.clone());
    sql.execute_batch(
        "CREATE TABLE t(n BIGINT);
         CREATE MATERIALIZED VIEW v AS SELECT n FROM t",
    )
    .unwrap();
    let (slot, snapshot) = db.create_view_cdc_slot_with_snapshot("s", "v").unwrap();
    let view = snapshot.view_id().0;
    snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
    sql.execute("INSERT INTO t VALUES (1), (2), (3)").unwrap();
    let ts = db.latest_commit_ts();
    assert_eq!(view_tail(&db, "s", false).len(), 1);
    drop((sql, db));
    let verify = || {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
            .arg(&dir)
            .arg("verify")
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
        (out.status.success(), text.into_owned())
    };
    let (ok, text) = verify();
    assert!(ok, "{text}");
    assert!(text.contains(&format!("durable through {ts}")), "{text}");
    let segment = dir.join(format!(
        "views/v_{view}/cdc/e_{}/seg_{ts}.vclog",
        slot.view_epoch.unwrap()
    ));
    let mut bytes = std::fs::read(&segment).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    std::fs::write(&segment, bytes).unwrap();
    let (ok, text) = verify();
    assert!(!ok && text.contains(".vclog"), "{text}");
    std::fs::remove_dir_all(dir).unwrap();
}

/// Phase 6D end-to-end Acceptance Scenario:
/// - Default `CdcCaptureMode::Auto` with `orders`, `customers`, `audit_events` -> scope `None`.
/// - `CREATE MATERIALIZED VIEW order_totals` on `orders` + durable base slot `cust_slot` on
///   `customers` -> scope `{orders, customers}`, `audit_events` stays unwatched (zero CDC/WAL
///   logical delta records, single-step `Progress` on `cust_slot`).
/// - Per-object retention overrides via SQL (`orders`, `customers`, `order_totals`) persist across
///   reopen and are visible in `SHOW CDC CONFIG` / `SHOW CDC OBJECTS`.
/// - Dropping `order_totals` (after dropping its 6C slot) automatically disables CDC for `orders`,
///   strips `order_totals`'s retention override, leaves `customers` enabled, and passes
///   `pax-inspect verify`.
#[test]
fn phase6d_acceptance_scenario_end_to_end() {
    use fdb::{CdcReadEvent, CdcSubscription, SqlResult, SqlSession};

    let dir = test_dir("phase6d_acceptance");
    let cfg = DbConfig {
        page_size: 16_384,
        sync_on_commit: true,
        ..Default::default()
    };

    let (orders_id, customers_id, audit_id, cust_slot_gen) = {
        let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
        let mut sql = SqlSession::new(Arc::clone(&db));
        sql.execute_batch(
            "CREATE TABLE orders (id BIGINT NOT NULL, cust_id BIGINT NOT NULL, amount BIGINT NOT NULL);
             CREATE TABLE customers (id BIGINT NOT NULL, name VARCHAR NOT NULL);
             CREATE TABLE audit_events (id BIGINT NOT NULL, body VARCHAR NOT NULL);",
        )
        .unwrap();
        let orders_id = db.table_id("orders").unwrap();
        let customers_id = db.table_id("customers").unwrap();
        let audit_id = db.table_id("audit_events").unwrap();

        assert_eq!(db.cdc_config().capture, CdcCaptureMode::Auto);
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
        assert_eq!(db.cdc_stats().total_batches_appended, 0);

        // Configure per-table retention and database defaults via SQL.
        sql.execute("ALTER DATABASE SET CDC (segment_size_bytes = 4096, min_retention_secs = 0)")
            .unwrap();
        sql.execute("ALTER TABLE orders SET CDC RETENTION (max_retention_secs = 86400)")
            .unwrap();
        sql.execute("ALTER TABLE customers SET CDC RETENTION (max_retention_secs = 604800)")
            .unwrap();

        // Create materialized view on `orders` and durable base slot on `customers`.
        sql.execute(
            "CREATE MATERIALIZED VIEW order_totals AS SELECT cust_id, SUM(amount) AS total FROM orders GROUP BY cust_id",
        )
        .unwrap();
        sql.execute(
            "ALTER MATERIALIZED VIEW order_totals SET CDC RETENTION (min_retention_secs = 60, max_retention_secs = 43200)",
        )
        .unwrap();
        let (cust_slot, snap) = db
            .create_cdc_slot_with_snapshot("cust_slot", CdcSubscription::tables([customers_id]))
            .unwrap();
        snap.scan(|_, _| Ok(())).unwrap().complete().unwrap();

        // Attach a 6C durable view slot on `order_totals`; confirm view drop is blocked while active.
        let (vslot, vsnap) = db
            .create_view_cdc_slot_with_snapshot("order_totals_slot", "order_totals")
            .unwrap();
        vsnap.scan(|_| Ok(())).unwrap().complete().unwrap();
        assert!(db.drop_view("order_totals").is_err());

        // Effective recording scope must be exactly `{orders, customers}`, NOT `audit_events`.
        assert_eq!(
            db.cdc_recording_scope(),
            CdcRecordingScope::Tables(vec![orders_id, customers_id])
        );
        assert!(db.cdc_recording_scope().includes(orders_id));
        assert!(db.cdc_recording_scope().includes(customers_id));
        assert!(!db.cdc_recording_scope().includes(audit_id));

        // High-churn writes to unwatched `audit_events` produce ZERO CDC frames and advance
        // `cust_slot` in a single `Progress` event.
        let batches_before_audit = db.cdc_stats().total_batches_appended;
        for i in 0..50i64 {
            let mut tx = db.begin_txn();
            tx.insert(
                audit_id,
                vec![
                    Value::Int64(i),
                    Value::VarChar("unwatched_audit_payload".into()),
                ],
            )
            .unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(
            db.cdc_stats().total_batches_appended,
            batches_before_audit,
            "unwatched audit_events writes must produce zero CDC frames"
        );
        {
            let mut reader = db.open_cdc_slot("cust_slot").unwrap();
            let ev = reader.next_event().unwrap().unwrap();
            assert!(matches!(
                ev,
                CdcReadEvent::Progress { through_commit_ts } if through_commit_ts == db.latest_commit_ts()
            ));
            reader.ack(db.latest_commit_ts()).unwrap();
            assert!(reader.next_event().unwrap().is_none());
        }

        // Writes to `orders` and `customers` ARE recorded and delivered.
        sql.execute("INSERT INTO customers VALUES (1, 'alice')")
            .unwrap();
        sql.execute("INSERT INTO orders VALUES (10, 1, 250)")
            .unwrap();
        assert_eq!(
            match sql
                .execute("SELECT cust_id, total FROM order_totals")
                .unwrap()
            {
                SqlResult::Query { rows, .. } => rows,
                other => panic!("{other:?}"),
            },
            vec![vec![Value::Int64(1), Value::Int64(250)]]
        );
        assert!(view_tail(&db, "order_totals_slot", true).len() == 1);

        // Selective DDL: `ALTER TABLE audit_events ADD COLUMN` emits no LogicalDdl;
        // `ALTER TABLE customers ADD COLUMN` emits LogicalDdl.
        let batches_before_ddl = db.cdc_stats().total_batches_appended;
        sql.execute("ALTER TABLE audit_events ADD COLUMN extra INT")
            .unwrap();
        assert_eq!(db.cdc_stats().total_batches_appended, batches_before_ddl);
        sql.execute("ALTER TABLE customers ADD COLUMN tier INT")
            .unwrap();
        assert_eq!(
            db.cdc_stats().total_batches_appended,
            batches_before_ddl + 1
        );

        // Drop 6C view slot before reopening so reopen verifies both persistence and drop.
        db.drop_cdc_slot("order_totals_slot", vslot.generation)
            .unwrap();
        drop(sql);
        drop(Arc::into_inner(db).unwrap());
        (orders_id, customers_id, audit_id, cust_slot.generation)
    };

    // Reopen: all CatalogData CDC settings and retention overrides persist across restart!
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));
    assert_eq!(db.cdc_config().segment_size_bytes, 4096);
    assert_eq!(
        db.cdc_config()
            .effective_table_retention(orders_id)
            .max_retention_secs,
        86400
    );
    assert_eq!(
        db.cdc_config()
            .effective_table_retention(customers_id)
            .max_retention_secs,
        604800
    );
    let view_id = db.get_view("order_totals").unwrap().view_id();
    assert_eq!(
        db.cdc_config()
            .effective_view_retention(view_id)
            .max_retention_secs,
        43200
    );
    assert_eq!(
        db.cdc_recording_scope(),
        CdcRecordingScope::Tables(vec![orders_id, customers_id])
    );

    // Drop `order_totals` -> `orders` automatically disables, its retention override stays intact
    // (table still exists), `order_totals`'s view retention override is stripped, and `customers`
    // stays enabled for `cust_slot`!
    sql.execute("DROP MATERIALIZED VIEW order_totals").unwrap();
    assert!(!db.cdc_config().view_retention.contains_key(&view_id));
    assert_eq!(
        db.cdc_recording_scope(),
        CdcRecordingScope::Tables(vec![customers_id])
    );
    assert!(!db.cdc_recording_scope().includes(orders_id));
    assert!(db.cdc_recording_scope().includes(customers_id));

    // Post-drop writes to `orders` emit ZERO CDC frames!
    let batches_after_drop = db.cdc_stats().total_batches_appended;
    sql.execute("INSERT INTO orders VALUES (11, 1, 500)")
        .unwrap();
    assert_eq!(db.cdc_stats().total_batches_appended, batches_after_drop);

    // Drain `cust_slot` and verify it sees only `customers` events (Insert + AddColumn).
    let mut reader = db.open_cdc_slot("cust_slot").unwrap();
    let mut seen_tables = Vec::new();
    while let Some(b) = reader.next_matching().unwrap() {
        for e in &b.entries {
            match e {
                CdcEntry::ZSetDelta { table_id, .. } => seen_tables.push(*table_id),
                CdcEntry::Ddl(d) => seen_tables.push(d.table_id()),
                CdcEntry::ViewZSetDelta { .. } => panic!("unexpected view delta"),
            }
        }
    }
    assert!(seen_tables.iter().all(|&t| t == customers_id));
    assert_eq!(seen_tables.len(), 2);
    drop(reader);

    // Dropping `cust_slot` returns effective recording scope to `None`.
    db.drop_cdc_slot("cust_slot", cust_slot_gen).unwrap();
    assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
    db.checkpoint().unwrap();

    drop(sql);
    drop(Arc::into_inner(db).unwrap());

    // `pax-inspect verify` must pass cleanly on the Phase 6D Format v1 database.
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .arg(&dir)
        .arg("verify")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "pax-inspect verify failed:\n{text}");
    assert!(!audit_id.0.to_string().is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

/// Writes through a view, and by its triggers, leave the same log and the same materialized
/// views as the statements they stand for.
#[test]
fn view_writes_record_only_the_changes_of_their_tables() {
    use fdb::SqlSession;
    let schema = "CREATE TABLE t (id INT PRIMARY KEY, x INT);
        CREATE TABLE log (id INT, x INT);
        CREATE VIEW plain AS SELECT id AS k, x FROM t WHERE x >= 0 WITH CHECK OPTION;
        CREATE VIEW fired AS SELECT id AS k, x FROM t;
        CREATE TRIGGER change INSTEAD OF UPDATE ON fired FOR EACH ROW WHEN (NEW.x <> OLD.x) BEGIN
            UPDATE t SET x = NEW.x + 1 WHERE id = OLD.k;
            UPDATE t SET x = NEW.x WHERE id = OLD.k;
            INSERT INTO log VALUES (OLD.k, OLD.x);
        END;
        CREATE MATERIALIZED VIEW now AS SELECT x, COUNT(*) AS n FROM t GROUP BY x;
        CREATE MATERIALIZED VIEW later REFRESH ASYNC AS SELECT x, COUNT(*) AS n FROM t GROUP BY x;";
    let steps = [
        (
            "INSERT INTO plain VALUES (1, 5), (2, 5), (3, 7)",
            "INSERT INTO t VALUES (1, 5), (2, 5), (3, 7)",
        ),
        (
            "UPDATE plain SET x = x + 1 WHERE k > 1",
            "UPDATE t SET x = x + 1 WHERE id > 1",
        ),
        // Two writes of one row in one transaction fold into one change.
        (
            "UPDATE fired SET x = 9 WHERE k = 1",
            "BEGIN; UPDATE t SET x = 9 WHERE id = 1; INSERT INTO log VALUES (1, 5); COMMIT",
        ),
        (
            "BEGIN; UPDATE fired SET x = 0; DELETE FROM plain; ROLLBACK",
            "BEGIN; ROLLBACK",
        ),
        (
            "DELETE FROM plain WHERE k = 2",
            "DELETE FROM t WHERE id = 2",
        ),
    ];
    let run = |name: &str, through_views: bool| {
        let dir = test_dir(name);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
            .unwrap();
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute_batch(schema).unwrap();
        let mut states = Vec::new();
        for (views, direct) in steps {
            s.execute_batch(if through_views { views } else { direct })
                .unwrap();
            if through_views {
                for refused in [
                    "UPDATE plain SET x = -1",
                    "UPDATE fired SET x = x WHERE k = 1 RETURNING 1 / 0",
                ] {
                    assert!(s.execute(refused).is_err() || refused.contains("fired"));
                }
            }
            let head = db.latest_commit_ts();
            let timeout = Some(Duration::from_secs(30));
            assert!(db.wait_for_view_commit_ts("later", head, timeout).unwrap());
            let rows = ["now", "later"].map(|view| {
                let sql = format!("SELECT x, n FROM {view} ORDER BY x");
                format!("{:?}", s.execute(&sql).unwrap())
            });
            assert_eq!(rows[0], rows[1]);
            states.push(rows);
        }
        // A frame without entries is DDL or an empty commit.
        let deltas: Vec<_> = drain_frames(&db, 1)
            .into_iter()
            .map(|(_, entries)| entries)
            .filter(|entries| !entries.is_empty())
            .collect();
        for view in ["now", "later"] {
            for sql in [
                format!("INSERT INTO {view} VALUES (1, 1)"),
                format!("UPDATE {view} SET x = 1"),
                format!("DELETE FROM {view}"),
                format!(
                    "CREATE TRIGGER no INSTEAD OF DELETE ON {view} FOR EACH ROW
                     BEGIN DELETE FROM log; END"
                ),
            ] {
                let err = s.execute(&sql).expect_err(&sql);
                assert!(
                    matches!(err, Error::SqlPlan(_) | Error::TableNotFound(_)),
                    "{sql}: {err:?}"
                );
            }
        }
        drop((s, db));
        // Replay runs no trigger.
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        let tables = ["t", "log"].map(|t| {
            let sql = format!("SELECT * FROM {t} ORDER BY id, x");
            format!("{:?}", s.execute(&sql).unwrap())
        });
        drop((s, db));
        let _ = std::fs::remove_dir_all(&dir);
        (states, deltas, tables)
    };
    let (views, direct) = (run("view_writes", true), run("direct_writes", false));
    assert_eq!(views, direct);
    assert_eq!(views.1.len(), 4);
}

/// A consumer that lost its handle, for example in a restart, completes its slot by name.
#[test]
fn a_bootstrap_is_completed_by_name_and_generation() {
    let dir = test_dir("complete_by_name");
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
        .unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();
    db.create_materialized_view("v", "SELECT n FROM t", fdb::ViewRefreshMode::Sync)
        .unwrap();
    let (tables, snapshot) = db
        .create_cdc_slot_with_snapshot("tables", fdb::CdcSubscription::AllTables)
        .unwrap();
    drop(snapshot);
    let (view, snapshot) = db.create_view_cdc_slot_with_snapshot("view", "v").unwrap();
    drop(snapshot);
    drop(db);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    for (name, generation) in [("tables", tables.generation), ("view", view.generation)] {
        for wrong in [0, generation + 1] {
            assert!(matches!(
                db.complete_cdc_bootstrap(name, wrong),
                Err(Error::CdcStaleGeneration(_))
            ));
        }
        assert!(matches!(
            db.open_cdc_slot(name),
            Err(Error::CdcBootstrapPending(_))
        ));
        db.complete_cdc_bootstrap(name, generation).unwrap();
    }
    assert!(matches!(
        db.complete_cdc_bootstrap("missing", 1),
        Err(Error::CdcSlotNotFound(_))
    ));
    drop(db);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut txn = db.begin_txn();
    txn.insert(t, vec![Value::Int64(1)]).unwrap();
    let committed = txn.commit().unwrap();
    for (name, generation) in [("tables", tables.generation), ("view", view.generation)] {
        // The answer to the first call may have been lost.
        db.complete_cdc_bootstrap(name, generation).unwrap();
        let mut reader = db.open_cdc_slot(name).unwrap();
        let commit = loop {
            match reader
                .next_event_blocking(Some(Duration::from_secs(8)))
                .unwrap()
            {
                Some(fdb::CdcReadEvent::Batch(batch)) => break batch.commit_ts,
                Some(fdb::CdcReadEvent::Progress { through_commit_ts }) => {
                    assert!(through_commit_ts < committed, "{name}");
                }
                None => panic!("{name}: no commit"),
            }
        };
        assert_eq!(commit, committed);
    }
    // A slot that replaced the completed one has a generation of its own.
    db.drop_cdc_slot("tables", tables.generation).unwrap();
    let (next, _) = db
        .create_cdc_slot_with_snapshot("tables", fdb::CdcSubscription::AllTables)
        .unwrap();
    assert_ne!(next.generation, tables.generation);
    assert!(matches!(
        db.complete_cdc_bootstrap("tables", tables.generation),
        Err(Error::CdcStaleGeneration(_))
    ));
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}
