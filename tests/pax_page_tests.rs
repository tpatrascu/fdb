//! Tests for Arrow-native PAX leaf page layout, 16-byte alignment, 1-bit Bool,
//! Arrow validity bitmaps, 3-tier 16-byte ByteView VarSlots, zero-copy RecordBatch projection,
//! CoW PageBuf snapshots, compaction, adaptive slot capacity, and leaf splits.

use arrow_array::{
    Array, BooleanArray, Float64Array, Int32Array, Int64Array, StringViewArray, UInt64Array,
};

use fdb::page::pax_leaf::{
    NoOverflowReader, NoOverflowWriter, PaxLayout, PaxLeafMut, PaxLeafRef,
};
use fdb::page::varlen::{VarKind, overflow_threshold};
use fdb::page::{PageBuf, stamp_page_checksum, verify_page_checksum};
use fdb::{
    ColumnDef, DataType, Database, DbConfig, Lsn, PageId, RowId, TableId, TableSchema, TxnId, Value,
};

fn test_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn sample_schema() -> TableSchema {
    TableSchema {
        table_id: TableId(1),
        name: "items".into(),
        version: 1,
        columns: vec![
            ColumnDef::new("flag", DataType::Bool, true),
            ColumnDef::new("qty", DataType::Int32, false),
            ColumnDef::new("price", DataType::Float64, true),
            ColumnDef::new("code", DataType::VarChar, false),
            ColumnDef::new("desc", DataType::VarChar, true),
        ],
    }
}

#[test]
fn pax_layout_alignment_and_zero_copy_arrow_projection() {
    for &page_size in &[8192usize, 16_384usize, 32_768usize, 65_536usize] {
        let schema = sample_schema();
        let layout = PaxLayout::compute(page_size, &schema, 32).unwrap();
        assert_eq!(layout.occupancy_off % 16, 0);
        assert_eq!(layout.row_ids_off % 16, 0);
        assert_eq!(layout.xmin_off % 16, 0);
        assert_eq!(layout.xmax_off % 16, 0);
        assert_eq!(layout.weights_off % 16, 0);
        for entry in &layout.col_dir {
            assert_eq!(entry.value_offset as usize % 16, 0);
            if entry.validity_bitmap_offset != 0 {
                assert_eq!(entry.validity_bitmap_offset as usize % 16, 0);
            }
        }

        let mut buf = PageBuf::new(page_size);
        buf.with_mut(|b| {
            let mut leaf = PaxLeafMut::init(
                b,
                PageId(2),
                &schema,
                &layout,
                PageId::NONE,
                PageId::NONE,
                RowId(0),
                RowId(u64::MAX),
                Lsn(1),
            );
            let mut no_ovf = NoOverflowWriter;
            // Row 0: inline string (<= 12B) + heap string (> 12B) + non-nulls + weight 3
            leaf.insert_row(
                &schema,
                RowId(10),
                TxnId(1),
                3,
                &[
                    Value::Bool(true),
                    Value::Int32(42),
                    Value::Float64(19.99),
                    Value::VarChar("SHORT-12BYTE".into()),
                    Value::VarChar("this string is definitely stored in the in-page Arrow heap".into()),
                ],
                &mut no_ovf,
            )
            .unwrap();
            // Row 1: NULLs + short inline + negative weight -2
            leaf.insert_row(
                &schema,
                RowId(20),
                TxnId(1),
                -2,
                &[
                    Value::Null,
                    Value::Int32(-7),
                    Value::Null,
                    Value::VarChar("OK".into()),
                    Value::Null,
                ],
                &mut no_ovf,
            )
            .unwrap();
            stamp_page_checksum(b);
        });

        verify_page_checksum(&buf, Some(PageId(2))).unwrap();

        // Project zero-copy into Arrow RecordBatch (with _row_id and _weight) and validate full Arrow spec compliance!
        let arrow_buf = buf.arrow_buffer();
        let leaf_ref = PaxLeafRef::new(&buf).unwrap();
        assert_eq!(leaf_ref.var_slots(3)[0].kind(), VarKind::Inline);
        assert_eq!(leaf_ref.var_slots(4)[0].kind(), VarKind::Heap);

        let batch = leaf_ref
            .to_arrow_record_batch(
                &arrow_buf,
                &schema,
                None,
                true,
                true,
                &NoOverflowReader,
            )
            .unwrap();

        for col in batch.columns() {
            col.to_data().validate_full().unwrap();
        }

        let rids = batch.column(0).as_any().downcast_ref::<UInt64Array>().unwrap();
        assert_eq!(rids.value(0), 10);
        assert_eq!(rids.value(1), 20);

        let ws = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ws.value(0), 3);
        assert_eq!(ws.value(1), -2);

        let flags = batch.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(flags.is_valid(0) && flags.value(0));
        assert!(flags.is_null(1));

        let qtys = batch.column(3).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(qtys.value(0), 42);
        assert_eq!(qtys.value(1), -7);

        let prices = batch.column(4).as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((prices.value(0) - 19.99).abs() < 1e-12);
        assert!(prices.is_null(1));

        let codes = batch.column(5).as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(codes.value(0), "SHORT-12BYTE");
        assert_eq!(codes.value(1), "OK");

        let descs = batch.column(6).as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(
            descs.value(0),
            "this string is definitely stored in the in-page Arrow heap"
        );
        assert!(descs.is_null(1));
    }
}

#[test]
fn cow_page_buf_mutates_inplace_when_unique_and_clones_when_shared() {
    let mut buf = PageBuf::new(16_384);
    let orig_ptr = buf.as_ptr();

    // Uniquely owned -> zero-copy in-place mutation!
    let (_, did_cow) = buf.with_mut_tracked(|b| b[0] = 0xAA);
    assert!(!did_cow, "expected in-place mutation when uniquely owned");
    assert_eq!(buf.as_ptr(), orig_ptr);
    assert_eq!(buf[0], 0xAA);

    // Hold a zero-copy Arrow Buffer snapshot -> writer must CoW without disturbing snapshot!
    let snap = buf.arrow_buffer();
    let (_, did_cow2) = buf.with_mut_tracked(|b| b[0] = 0xBB);
    assert!(did_cow2, "expected CoW clone while snapshot is alive");
    assert_eq!(snap.as_slice()[0], 0xAA, "reader snapshot must remain immutable");
    assert_eq!(buf[0], 0xBB, "writer sees mutated copy");

    // Once snapshot is dropped, next mutation is in-place again!
    drop(snap);
    let (_, did_cow3) = buf.with_mut_tracked(|b| b[0] = 0xCC);
    assert!(!did_cow3, "expected in-place mutation after snapshot dropped");
    assert_eq!(buf[0], 0xCC);
}

#[test]
fn overflow_values_compaction_and_splits_end_to_end() {
    let dir = test_dir("pax_overflow_split");
    let page_size = 16_384;
    let db = Database::open(
        &dir,
        DbConfig {
            page_size,
            buffer_pool_pages: 64,
            avg_varlen_budget: 24,
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();

    let tid = db
        .create_table(
            "blobs",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("label", DataType::VarChar, false),
                ColumnDef::new("payload", DataType::VarBytes, true),
            ],
        )
        .unwrap();

    let huge_blob = vec![0x5Au8; overflow_threshold(page_size) * 4 + 137];
    let huge_str = "X".repeat(overflow_threshold(page_size) * 2 + 55);

    let mut row_ids = Vec::new();
    {
        let mut txn = db.begin_txn();
        for i in 0..400 {
            let (label, payload) = if i % 50 == 0 {
                (huge_str.clone(), Value::VarBytes(huge_blob.clone()))
            } else if i % 2 == 0 {
                (format!("short-{i}"), Value::VarBytes(vec![1, 2, 3, 4]))
            } else {
                (
                    format!("medium-in-page-heap-label-number-{i:04}"),
                    Value::VarBytes(vec![(i % 251) as u8; 180]),
                )
            };
            let rid = txn
                .insert(tid, vec![Value::Int64(i as i64), Value::VarChar(label), payload])
                .unwrap();
            row_ids.push(rid);
        }
        txn.commit().unwrap();
    }

    // Verify every row via point reads and Arrow scan (including overflow pages!).
    {
        let txn = db.begin_txn();
        for (i, &rid) in row_ids.iter().enumerate() {
            let row = txn.get(tid, rid).unwrap().expect("row must exist");
            assert_eq!(row.values[0], Value::Int64(i as i64));
            if i % 50 == 0 {
                assert_eq!(row.values[1], Value::VarChar(huge_str.clone()));
                assert_eq!(row.values[2], Value::VarBytes(huge_blob.clone()));
            }
        }
        let batches = txn.scan_all_arrow(tid, None).unwrap();
        let total_visible: usize = batches.iter().map(|b| b.visible_count()).sum();
        assert_eq!(total_visible, 400);
        assert!(
            db.split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
                .unwrap()
                .est_leaf_count
                > 1,
            "expected multiple PAX leaves after splits"
        );
        for b in &batches {
            let dense = b.filter_visible().unwrap();
            for col in dense.columns() {
                col.to_data().validate_full().unwrap();
            }
        }
    }

    // Delete half the rows (including overflow rows), vacuum, and verify space reclamation!
    {
        let mut txn = db.begin_txn();
        for (i, &rid) in row_ids.iter().enumerate() {
            if i % 2 == 0 {
                assert!(txn.delete(tid, rid).unwrap());
            }
        }
        txn.commit().unwrap();
    }
    let vstats = db.vacuum(tid).unwrap();
    assert_eq!(vstats.slots_reclaimed, 200);
    assert!(vstats.overflow_chains_freed >= 8);

    // Remaining 200 odd rows intact
    {
        let txn = db.begin_txn();
        let batches = txn.scan_all_arrow(tid, Some(&[0])).unwrap();
        let total: usize = batches.iter().map(|b| b.visible_count()).sum();
        assert_eq!(total, 200);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

fn blank_leaf_page(page_size: usize) -> PageBuf {
    let schema = sample_schema();
    let layout = PaxLayout::compute(page_size, &schema, 32).unwrap();
    let mut page = PageBuf::new(page_size);
    page.with_mut(|bytes| {
        PaxLeafMut::init(
            bytes,
            PageId(2),
            &schema,
            &layout,
            PageId::NONE,
            PageId::NONE,
            RowId(0),
            RowId(u64::MAX),
            Lsn::ZERO,
        );
        stamp_page_checksum(bytes);
    });
    page
}

#[test]
fn malformed_pax_structure_is_rejected_before_typed_access() {
    use fdb::Error;
    use fdb::page::pax_leaf::PAX_COL_DIR_OFFSET;

    let valid = blank_leaf_page(8192);
    let corruptions = [
        ("zero capacity", 56, 0u16.to_le_bytes().to_vec()),
        ("oversized capacity", 56, u16::MAX.to_le_bytes().to_vec()),
        ("occupied count", 58, u16::MAX.to_le_bytes().to_vec()),
        ("column directory", 60, u16::MAX.to_le_bytes().to_vec()),
        ("system arrays", 64, 0u32.to_le_bytes().to_vec()),
        ("heap lower", 64, 8193u32.to_le_bytes().to_vec()),
        ("heap upper", 68, 0u32.to_le_bytes().to_vec()),
        ("heap upper past page", 68, 8193u32.to_le_bytes().to_vec()),
        ("active deletes", 76, 1u32.to_le_bytes().to_vec()),
        (
            "unaligned column",
            PAX_COL_DIR_OFFSET,
            129u32.to_le_bytes().to_vec(),
        ),
        (
            "column past page",
            PAX_COL_DIR_OFFSET,
            u32::MAX.to_le_bytes().to_vec(),
        ),
        (
            "column overlaps system arrays",
            PAX_COL_DIR_OFFSET,
            16u32.to_le_bytes().to_vec(),
        ),
        (
            "validity bitmap",
            PAX_COL_DIR_OFFSET + 4,
            u32::MAX.to_le_bytes().to_vec(),
        ),
    ];
    for (name, offset, bytes) in corruptions {
        let mut page = PageBuf::from_bytes(&valid);
        page.with_mut(|page| {
            page[offset..offset + bytes.len()].copy_from_slice(&bytes);
            stamp_page_checksum(page);
        });
        // These are checksum-valid inputs, so structural validation must reject them.
        verify_page_checksum(&page, Some(PageId(2))).unwrap();
        assert!(
            matches!(
                PaxLeafRef::new(&page),
                Err(Error::CorruptPage {
                    page_id: PageId(2),
                    ..
                })
            ),
            "read view accepted {name}"
        );
        page.with_mut(|page| {
            assert!(
                matches!(
                    PaxLeafMut::open(page),
                    Err(Error::CorruptPage {
                        page_id: PageId(2),
                        ..
                    })
                ),
                "mutable view accepted {name}"
            );
        });
    }
    let truncated = PageBuf::from_bytes(&valid[..64]);
    assert!(matches!(
        PaxLeafRef::new(&truncated),
        Err(Error::CorruptPage { .. })
    ));
    // PAX typed arrays require an aligned base even if all relative offsets fit.
    let mut unaligned = vec![0u8; valid.len() + 16];
    let shift = (0..16)
        .find(|&n| !(unaligned[n..].as_ptr() as usize).is_multiple_of(16))
        .unwrap();
    unaligned[shift..shift + valid.len()].copy_from_slice(&valid);
    assert!(matches!(
        PaxLeafRef::new(&unaligned[shift..shift + valid.len()]),
        Err(Error::CorruptPage { .. })
    ));
}

#[test]
fn hint_bitmap_length_mismatch_panics_before_changing_page_in_all_builds() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let mut page = blank_leaf_page(32768);
    let words = PaxLeafRef::new(&page).unwrap().bitmap_words();
    assert!(words > 1);
    for len in [words - 1, words + 1] {
        let before = page.to_vec();
        let result = catch_unwind(AssertUnwindSafe(|| {
            page.with_mut(|bytes| {
                PaxLeafMut::open(bytes)
                    .unwrap()
                    .apply_xmin_hints(&vec![u64::MAX; len], 999);
            });
        }));
        assert!(
            result.is_err(),
            "accepted a {len}-word hint slice for {words} words"
        );
        assert_eq!(&*page, before.as_slice());
        assert_eq!(PaxLeafRef::new(&page).unwrap().max_commit_ts(), 0);
    }
}

#[test]
fn clear_aborted_xmax_slots_only_clears_matching_markers() {
    let schema = sample_schema();
    let layout = PaxLayout::compute(8192, &schema, 32).unwrap();
    let mut page = PageBuf::new(8192);
    page.with_mut(|bytes| {
        let mut leaf = PaxLeafMut::init(
            bytes,
            PageId(2),
            &schema,
            &layout,
            PageId::NONE,
            PageId::NONE,
            RowId(0),
            RowId(u64::MAX),
            Lsn::ZERO,
        );
        let [aborted, active, unmarked] = [1, 2, 3].map(|id| {
            leaf.insert_row(
                &schema,
                RowId(id),
                TxnId(1),
                1,
                &[
                    Value::Null,
                    Value::Int32(1),
                    Value::Null,
                    Value::VarChar("x".into()),
                    Value::Null,
                ],
                &mut NoOverflowWriter,
            )
            .unwrap()
        });
        leaf.mark_deleted(aborted, TxnId(2));
        leaf.mark_deleted(active, TxnId(3));
        assert_eq!(leaf.as_ref().active_delete_count(), 2);

        assert_eq!(leaf.clear_aborted_xmax_slots(|id| id == TxnId(2)), 1);
        assert_eq!(leaf.as_ref().occupied_count(), 3);
        assert_eq!(leaf.as_ref().active_delete_count(), 1);
        assert_eq!(leaf.as_ref().xmaxs()[usize::from(aborted)], 0);
        assert_eq!(leaf.as_ref().xmaxs()[usize::from(active)], 3);
        assert_eq!(leaf.as_ref().xmaxs()[usize::from(unmarked)], 0);
        assert_eq!(leaf.clear_aborted_xmax_slots(|id| id == TxnId(2)), 0);
        assert_eq!(leaf.clear_aborted_xmax_slots(|id| id == TxnId(3)), 1);
        assert_eq!(leaf.as_ref().active_delete_count(), 0);
        assert_eq!(leaf.clear_aborted_xmax_slots(|_| unreachable!()), 0);
    });
}
