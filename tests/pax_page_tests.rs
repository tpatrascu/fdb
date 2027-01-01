//! Tests for Arrow-native PAX leaf page layout, 16-byte alignment, 1-bit Bool,
//! Arrow validity bitmaps, 3-tier 16-byte ByteView VarSlots, zero-copy RecordBatch projection,
//! CoW PageBuf snapshots, compaction, adaptive slot capacity, and leaf splits.

use arrow_array::{Array, BooleanArray, Float64Array, Int32Array, StringViewArray, UInt64Array};

use fdb::page::pax_leaf::{
    IncomingRow, NoOverflowReader, NoOverflowWriter, PaxLayout, PaxLeafMut, PaxLeafRef,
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

/// A row that needs nothing but its slot.
fn short_row(row_id: u64) -> IncomingRow {
    IncomingRow {
        row_id: RowId(row_id),
        heap_bytes: 0,
    }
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
            // Row 0: inline string (<= 12B) + heap string (> 12B) + non-nulls
            leaf.insert_row(
                &schema,
                RowId(10),
                TxnId(1),
                &[
                    Value::Bool(true),
                    Value::Int32(42),
                    Value::Float64(19.99),
                    Value::VarChar("SHORT-12BYTE".into()),
                    Value::VarChar(
                        "this string is definitely stored in the in-page Arrow heap".into(),
                    ),
                ],
                &mut no_ovf,
            )
            .unwrap();
            // Row 1: NULLs + short inline
            leaf.insert_row(
                &schema,
                RowId(20),
                TxnId(1),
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

        // Project zero-copy into Arrow RecordBatch (with _row_id) and validate full Arrow spec compliance!
        let arrow_buf = buf.arrow_buffer();
        let leaf_ref = PaxLeafRef::new(&buf).unwrap();
        assert_eq!(leaf_ref.var_slots(3)[0].kind(), VarKind::Inline);
        assert_eq!(leaf_ref.var_slots(4)[0].kind(), VarKind::Heap);

        let batch = leaf_ref
            .to_arrow_record_batch(&arrow_buf, &schema, None, true, &NoOverflowReader)
            .unwrap();

        for col in batch.columns() {
            col.to_data().validate_full().unwrap();
        }

        let rids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(rids.value(0), 10);
        assert_eq!(rids.value(1), 20);

        let flags = batch
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(flags.is_valid(0) && flags.value(0));
        assert!(flags.is_null(1));

        let qtys = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(qtys.value(0), 42);
        assert_eq!(qtys.value(1), -7);

        let prices = batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((prices.value(0) - 19.99).abs() < 1e-12);
        assert!(prices.is_null(1));

        let codes = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(codes.value(0), "SHORT-12BYTE");
        assert_eq!(codes.value(1), "OK");

        let descs = batch
            .column(5)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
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
    assert_eq!(
        snap.as_slice()[0],
        0xAA,
        "reader snapshot must remain immutable"
    );
    assert_eq!(buf[0], 0xBB, "writer sees mutated copy");

    // Once snapshot is dropped, next mutation is in-place again!
    drop(snap);
    let (_, did_cow3) = buf.with_mut_tracked(|b| b[0] = 0xCC);
    assert!(
        !did_cow3,
        "expected in-place mutation after snapshot dropped"
    );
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
                .insert(
                    tid,
                    vec![Value::Int64(i as i64), Value::VarChar(label), payload],
                )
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

fn col_dir_offset(page: &PageBuf) -> usize {
    let dir = PaxLeafRef::new(page).unwrap().col_dir().as_ptr();
    dir as usize - page.as_ptr() as usize
}

/// Hints change without a record in the log, so a disk must write all that they change as a whole.
/// Otherwise a power failure can leave a leaf that nothing can repair.
#[test]
fn hints_only_change_what_a_disk_writes_as_a_whole() {
    use fdb::page::pax_leaf::ATOMIC_WRITE_BYTES;

    assert_eq!(ATOMIC_WRITE_BYTES, 512);
    let mut slots = Vec::new();
    for page_size in [8192, 16384, 32768, 65536] {
        for data_type in [DataType::Bool, DataType::Int32, DataType::VarChar] {
            for columns in [1, 2, 3, 7, 40, 47, 48, 49, 50, 64, 100, 400, 498, 1000] {
                let schema = TableSchema {
                    columns: (0..columns)
                        .map(|no| ColumnDef::new(format!("c{no}"), data_type, no % 2 == 1))
                        .collect(),
                    ..sample_schema()
                };
                // Too many columns for a page of this size.
                let Ok(layout) = PaxLayout::compute(page_size, &schema, 32) else {
                    continue;
                };
                slots.push(layout.slot_capacity);
                let mut page = PageBuf::new(page_size);
                page.with_mut(|bytes| {
                    let none = PageId::NONE;
                    let (min, max) = (RowId(0), RowId(u64::MAX));
                    PaxLeafMut::init(
                        bytes,
                        PageId(2),
                        &schema,
                        &layout,
                        none,
                        none,
                        min,
                        max,
                        Lsn(1),
                    );
                    stamp_page_checksum(bytes);
                });
                let before = page.to_vec();
                page.with_mut(|bytes| {
                    let words = vec![u64::MAX; layout.bitmap_words];
                    PaxLeafMut::open(bytes)
                        .unwrap()
                        .apply_xmin_hints(&words, u64::MAX);
                    stamp_page_checksum(bytes);
                });
                let leaf = PaxLeafRef::new(&page).unwrap();
                assert!(leaf.xmin_hint_bitmap().iter().all(|&word| word == u64::MAX));
                assert_eq!(leaf.occupied_count(), 0);
                assert!(leaf.occupancy_bitmap().iter().all(|&word| word == 0));
                assert_eq!(leaf.col_dir(), layout.col_dir);
                assert!(
                    page[ATOMIC_WRITE_BYTES..] == before[ATOMIC_WRITE_BYTES..],
                    "{columns} columns of {data_type:?} in {page_size} bytes"
                );
            }
        }
    }
    // Among them are leaves with nearly the most and with the fewest slots.
    assert!(slots.iter().any(|&slots| slots > 2600), "{slots:?}");
    assert!(slots.iter().any(|&slots| slots < 10), "{slots:?}");
}

#[test]
fn malformed_pax_structure_is_rejected_before_typed_access() {
    use fdb::Error;

    let valid = blank_leaf_page(8192);
    let col_dir = col_dir_offset(&valid);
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
        ("unaligned column", col_dir, 129u32.to_le_bytes().to_vec()),
        ("column past page", col_dir, u32::MAX.to_le_bytes().to_vec()),
        (
            "column overlaps system arrays",
            col_dir,
            16u32.to_le_bytes().to_vec(),
        ),
        (
            "validity bitmap",
            col_dir + 4,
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

/// Build a `sample_schema` leaf page with one fully non-null row, so every column's value array
/// is actually read (a NULL slot short-circuits in `read_value` before touching the array).
fn one_row_leaf_page(page_size: usize) -> (PageBuf, PaxLayout) {
    let schema = sample_schema();
    let layout = PaxLayout::compute(page_size, &schema, 32).unwrap();
    let mut page = PageBuf::new(page_size);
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
        leaf.insert_row(
            &schema,
            RowId(1),
            TxnId(1),
            &[
                Value::Bool(true),
                Value::Int32(7),
                Value::Float64(1.5),
                Value::VarChar("abc".into()),
                Value::VarChar("xyz".into()),
            ],
            &mut NoOverflowWriter,
        )
        .unwrap();
        stamp_page_checksum(bytes);
    });
    (page, layout)
}

/// Assert that every schema-aware operation on `page` reports `CorruptPage` rather than reading
/// out of the column's extent (which, depending on how far past the extent the read lands,
/// either silently returns heap bytes as column values or trips `aligned_slice`'s assertion and
/// aborts the process).
fn assert_every_schema_aware_op_rejects(page: &PageBuf, case: &str) {
    use fdb::Error;

    let schema = sample_schema();
    // `PaxLeafRef::new` is *expected* to accept these pages: it is handed a bare page with no
    // schema, so it cannot know any column's element width. That is precisely why the
    // type-dependent check has to exist separately.
    let leaf = PaxLeafRef::new(page).unwrap_or_else(|e| panic!("{case}: structural reject: {e}"));

    let expect_corrupt = |what: &str, res: Result<(), fdb::Error>| {
        assert!(
            matches!(
                res,
                Err(Error::CorruptPage {
                    page_id: PageId(2),
                    ..
                })
            ),
            "{case}: {what} did not report CorruptPage: {res:?}"
        );
    };

    expect_corrupt("validate_for_schema", leaf.validate_for_schema(&schema));
    expect_corrupt(
        "read_row (all columns)",
        leaf.read_row(&schema, 0, None, &NoOverflowReader)
            .map(|_| ()),
    );
    expect_corrupt(
        "to_arrow_record_batch",
        leaf.to_arrow_record_batch(&page.arrow_buffer(), &schema, None, true, &NoOverflowReader)
            .map(|_| ()),
    );
    expect_corrupt(
        "build_compacted",
        leaf.build_compacted(&schema, 32, false, Lsn::ZERO)
            .map(|_| ()),
    );
    expect_corrupt(
        "split",
        leaf.split(
            &schema,
            PageId(3),
            32,
            short_row(1),
            &mut NoOverflowWriter,
            Lsn::ZERO,
        )
        .map(|_| ()),
    );

    let mut mut_page = PageBuf::from_bytes(page);
    mut_page.with_mut(|bytes| {
        let mut leaf = PaxLeafMut::open(bytes).expect("structural validation accepts the page");
        expect_corrupt("clear_slot", leaf.clear_slot(&schema, 0, &mut Vec::new()));
        expect_corrupt(
            "insert_row_at_slot",
            leaf.insert_row_at_slot(
                &schema,
                1,
                RowId(2),
                TxnId(2),
                TxnId::NONE,
                &[
                    Value::Bool(false),
                    Value::Int32(1),
                    Value::Float64(0.5),
                    Value::VarChar("q".into()),
                    Value::VarChar("r".into()),
                ],
                &mut NoOverflowWriter,
            ),
        );
        expect_corrupt(
            "update_in_place",
            leaf.update_in_place(&schema, 0, &[(1, Value::Int32(9))], &mut NoOverflowWriter),
        );
    });
}

/// F-042 (R1): `PaxLeafRef::new` validated each column's `value_offset` against
/// `bitmap_stride` -- the size of the *smallest* possible array (a packed `Bool`). A crafted
/// offset therefore passed validation while the typed accessors went on to read
/// `slot_capacity * size_of::<T>()` bytes, which for an `f64`/`VarSlot` column is far larger.
/// Depending on where the read landed that was either silent garbage (past `heap_lower`, still
/// inside the page) or an `aligned_slice` assertion failure, i.e. a panic/abort on the WAL redo
/// path where `Error::CorruptPage` is required.
#[test]
fn undersized_column_extents_report_corrupt_page_instead_of_panicking() {
    const PAGE_SIZE: usize = 8192;
    let (valid, layout) = one_row_leaf_page(PAGE_SIZE);
    // Sanity: the pristine page is accepted and readable, so each case below isolates one
    // crafted offset.
    {
        let leaf = PaxLeafRef::new(&valid).unwrap();
        leaf.validate_for_schema(&sample_schema()).unwrap();
        let row = leaf
            .read_row(&sample_schema(), 0, None, &NoOverflowReader)
            .unwrap();
        assert_eq!(row[1], Value::Int32(7));
        assert_eq!(row[2], Value::Float64(1.5));
    }
    let cap = layout.slot_capacity;
    let bitmap_stride = layout.bitmap_stride;

    // (a) Push the `price` (`Float64`, 8 B/slot) array 16 bytes forward. It stays 16-byte
    // aligned and clear of its predecessor, but now only `extent - 16` bytes are reserved for
    // it, so its `cap * 8` bytes run past the extent and into the next column / the heap.
    // Expected values are computed from `PaxLayout`, never from the code under test.
    let price_off = layout.col_dir[2].value_offset as usize;
    let price_extent = layout.col_dir[3].value_offset as usize - price_off;
    assert!(
        price_extent >= cap * 8,
        "layout reserves cap*8 for an f64 column"
    );
    assert!(
        price_extent - 16 < cap * 8,
        "a 16-byte shift must break the f64 array ({price_extent} vs {})",
        cap * 8
    );
    let mut shifted = PageBuf::from_bytes(&valid);
    shifted.with_mut(|bytes| {
        let at = layout.col_dir_off + 2 * 8;
        bytes[at..at + 4].copy_from_slice(&((price_off + 16) as u32).to_le_bytes());
        stamp_page_checksum(bytes);
    });
    verify_page_checksum(&shifted, Some(PageId(2))).unwrap();
    assert_every_schema_aware_op_rejects(&shifted, "f64 column shifted past its extent");

    // (b) Point the last column (`desc`, `VarChar`, 16 B/slot) at `page_size - bitmap_stride`
    // with the heap emptied, so only `bitmap_stride` bytes remain before the end of the page.
    // `new`'s schema-free minimum (one packed `Bool` array = `bitmap_stride`) is satisfied
    // exactly, yet `cap * 16` bytes would read clean off the end of the buffer.
    let last_off = PAGE_SIZE - bitmap_stride;
    assert!(last_off > layout.col_dir[3].value_offset as usize + bitmap_stride);
    assert!(
        last_off + cap * 16 > PAGE_SIZE,
        "the crafted read must leave the buffer"
    );
    let mut past_end = PageBuf::from_bytes(&valid);
    past_end.with_mut(|bytes| {
        // heap_lower = heap_upper = page_size: an empty heap, which validation accepts.
        bytes[64..68].copy_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
        bytes[68..72].copy_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
        bytes[72..76].copy_from_slice(&0u32.to_le_bytes()); // heap_dead_bytes
        let at = layout.col_dir_off + 4 * 8;
        bytes[at..at + 4].copy_from_slice(&(last_off as u32).to_le_bytes());
        stamp_page_checksum(bytes);
    });
    verify_page_checksum(&past_end, Some(PageId(2))).unwrap();
    assert_every_schema_aware_op_rejects(&past_end, "varlen column running past the buffer");
}

/// `VACUUM` and a split copied long values without checking where the page says they are.
#[test]
fn compacting_and_splitting_refuse_a_value_outside_of_the_heap() {
    const PAGE_SIZE: usize = 8192;
    const LONG: &str = "longer than twelve bytes";
    const DESC: usize = 4;
    let schema = sample_schema();
    let layout = PaxLayout::compute(PAGE_SIZE, &schema, 32).unwrap();
    let mut valid = PageBuf::new(PAGE_SIZE);
    valid.with_mut(|bytes| {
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
        for id in 1..=4 {
            let row = [
                Value::Null,
                Value::Int32(1),
                Value::Null,
                Value::VarChar("x".into()),
                Value::VarChar(LONG.into()),
            ];
            leaf.insert_row(&schema, RowId(id), TxnId(1), &row, &mut NoOverflowWriter)
                .unwrap();
        }
        stamp_page_checksum(bytes);
    });
    let copies = |page: &PageBuf| {
        let leaf = PaxLeafRef::new(page).unwrap();
        leaf.validate_for_schema(&schema).unwrap();
        [
            leaf.build_compacted(&schema, 32, false, Lsn::ZERO)
                .map(drop),
            leaf.split(
                &schema,
                PageId(3),
                32,
                short_row(1),
                &mut NoOverflowWriter,
                Lsn::ZERO,
            )
            .map(drop),
            leaf.read_value(&schema, DESC, 2, &NoOverflowReader)
                .map(drop),
        ]
    };
    assert!(copies(&valid).iter().all(Result::is_ok));

    let heap = PaxLeafRef::new(&valid).unwrap().heap_upper();
    for (case, position) in [
        ("far behind the page", u32::MAX),
        ("over the end of the page", (PAGE_SIZE - 5) as u32),
        ("before the heap", (heap - 1) as u32),
    ] {
        let mut damaged = PageBuf::from_bytes(&valid);
        damaged.with_mut(|bytes| {
            let slot = layout.col_dir[DESC].value_offset as usize + 2 * 16;
            bytes[slot + 12..slot + 16].copy_from_slice(&position.to_le_bytes());
            stamp_page_checksum(bytes);
        });
        for result in copies(&damaged) {
            assert!(
                matches!(result, Err(fdb::Error::CorruptPage { page_id, .. }) if page_id == PageId(2)),
                "{case}: {result:?}"
            );
        }
    }
}

/// Pins the schema-free extent invariant `PaxLeafRef::col_value_extent` (and therefore the
/// F-042 `try_*` accessors' `end - start` capacity) depends on: `PaxLeafRef::new` rejects a
/// column directory whose offsets do not strictly ascend, so a column's extent can never be
/// computed from a *lower* successor offset. This holds pre-F-042 as well -- it is the
/// precondition the new checked accessors build on, asserted so a future change to `new`
/// cannot silently remove it.
#[test]
fn overlapping_column_arrays_are_rejected_without_a_schema() {
    use fdb::Error;

    let (valid, layout) = one_row_leaf_page(8192);
    // Move `code` (column 3) backwards so it starts inside `price`'s (column 2) array, leaving
    // `price` less than one `bitmap_stride` of room.
    let code_off = layout.col_dir[3].value_offset as usize;
    let price_off = layout.col_dir[2].value_offset as usize;
    assert!(code_off - price_off > layout.bitmap_stride);
    let mut overlapped = PageBuf::from_bytes(&valid);
    overlapped.with_mut(|bytes| {
        let at = layout.col_dir_off + 3 * 8;
        bytes[at..at + 4].copy_from_slice(&(price_off as u32).to_le_bytes());
        stamp_page_checksum(bytes);
    });
    verify_page_checksum(&overlapped, Some(PageId(2))).unwrap();
    assert!(
        matches!(
            PaxLeafRef::new(&overlapped),
            Err(Error::CorruptPage {
                page_id: PageId(2),
                ..
            })
        ),
        "overlapping column arrays were accepted"
    );
}

/// Overflow in one text column leaves the views of the others in the page. A column with its own
/// overflow references still resolves them, next to inline, heap and NULL values.
#[test]
fn overflow_in_another_column_keeps_views_in_the_page() {
    use fdb::page::pax_leaf::{OverflowReader, OverflowWriter};

    struct Store(Vec<Vec<u8>>);
    impl OverflowWriter for Store {
        fn write_overflow(&mut self, _: TableId, data: &[u8]) -> fdb::Result<PageId> {
            self.0.push(data.to_vec());
            Ok(PageId(self.0.len() as u32))
        }
    }
    impl OverflowReader for Store {
        fn read_overflow(&self, page: PageId, len: usize) -> fdb::Result<Vec<u8>> {
            assert_eq!(self.0[page.0 as usize - 1].len(), len);
            Ok(self.0[page.0 as usize - 1].clone())
        }
    }

    let schema = TableSchema {
        table_id: TableId(1),
        name: "docs".into(),
        version: 1,
        columns: vec![
            ColumnDef::new("tag", DataType::VarChar, true),
            ColumnDef::new("doc", DataType::VarChar, true),
        ],
    };
    let layout = PaxLayout::compute(8192, &schema, 32).unwrap();
    let doc = "d".repeat(overflow_threshold(8192) * 3);
    let text = |s: &str| Value::VarChar(s.into());
    let rows = [
        [text("short"), text(&doc)],
        [Value::Null, text(&doc)],
        [text("a tag that lives in the page heap"), Value::Null],
        [text(""), text("an ordinary heap document")],
    ];
    let mut store = Store(Vec::new());
    let mut page = PageBuf::new(8192);
    page.with_mut(|buf| {
        let mut leaf = PaxLeafMut::init(
            buf,
            PageId(2),
            &schema,
            &layout,
            PageId::NONE,
            PageId::NONE,
            RowId(0),
            RowId(u64::MAX),
            Lsn(1),
        );
        for (i, row) in rows.iter().enumerate() {
            leaf.insert_row(&schema, RowId(i as u64 + 1), TxnId(1), row, &mut store)
                .unwrap();
        }
    });
    let buffer = page.arrow_buffer();
    let in_page = buffer.as_ptr_range();
    let leaf = PaxLeafRef::new(&page).unwrap();
    assert_eq!(leaf.overflow_ref_count(), 2);
    for (col, overflowed) in [(0, 0), (1, 2)] {
        let batch = leaf
            .to_arrow_record_batch(&buffer, &schema, Some(&[col]), false, &store)
            .unwrap();
        let array = batch.column(0).as_any().downcast_ref::<StringViewArray>();
        let array = array.unwrap();
        array.to_data().validate_full().unwrap();
        for (slot, row) in rows.iter().enumerate() {
            match &row[col] {
                Value::VarChar(want) => assert_eq!(array.value(slot), want),
                _ => assert!(array.is_null(slot)),
            }
        }
        assert_eq!(array.data_buffers().len(), 1 + overflowed);
        let views = array.views().inner().as_ptr();
        assert_eq!(in_page.contains(&views), overflowed == 0);
    }
}

/// Leaves full of narrow rows cannot hold the same rows with many more columns.
#[test]
fn rows_of_full_leaves_stay_writable_after_columns_are_added() {
    let text = "a default value that is stored in the heap of the leaf";
    let column = |kind: &str, i: usize| {
        let name = format!("c{i}");
        match kind {
            "ints" => ColumnDef::new(name, DataType::Int64, true),
            "defaults" => {
                ColumnDef::new(name, DataType::Int32, false).with_default(Value::Int32(i as i32))
            }
            _ => ColumnDef::new(name, DataType::VarChar, false)
                .with_default(Value::VarChar(text.into())),
        }
    };
    for page_size in [8192, 32_768, 65_536] {
        for kind in ["ints", "defaults", "text"] {
            // Update after every added column, or only once after all of them.
            for (every, added) in [(1, 6), (30, 30)] {
                let case = format!("{kind} {page_size} {every}");
                let dir = test_dir(&format!("widen_{kind}_{page_size}_{every}"));
                let config = DbConfig {
                    page_size,
                    sync_on_commit: false,
                    ..Default::default()
                };
                let db = Database::open(&dir, config.clone()).unwrap();
                let narrow = vec![
                    ColumnDef::new("id", DataType::Int64, false),
                    ColumnDef::new("n", DataType::Int64, true),
                ];
                let table = db.create_table("t", narrow).unwrap();
                let mut txn = db.begin_txn();
                let ids: Vec<RowId> = (0..3000)
                    .map(|i| txn.insert(table, vec![Value::Int64(i), Value::Null]))
                    .collect::<Result<_, _>>()
                    .unwrap();
                txn.commit().unwrap();

                // Rows 0..200 change every time, rows from 2000 are never touched.
                let mut expected: Vec<Value> = vec![Value::Null; ids.len()];
                let mut inserted = Vec::new();
                for i in 0..added {
                    db.alter_table_add_column(table, column(kind, i)).unwrap();
                    if (i + 1) % every != 0 {
                        continue;
                    }
                    if i % 2 == 0 {
                        db.vacuum(table).unwrap();
                    }
                    let old = db.begin_txn();
                    let mut txn = db.begin_txn();
                    let touched = (0..200).chain((200..2000).step_by(97));
                    for row in touched {
                        let n = Value::Int64((i * 10_000 + row) as i64);
                        let done = txn.update(table, ids[row], &[(1, n.clone())]);
                        assert!(done.unwrap_or_else(|e| panic!("{case}, column {i}: {e}")));
                        let before = old.get(table, ids[row]).unwrap().unwrap();
                        assert_eq!(before.values[1], expected[row], "{case}");
                        expected[row] = n;
                    }
                    let mut values = vec![Value::Int64(-1), Value::Null];
                    let schema = db.table_schema(table).unwrap();
                    for col in &schema.columns[2..] {
                        values.push(col.default.clone().unwrap_or(Value::Null));
                    }
                    inserted.push(txn.insert(table, values).unwrap());
                    old.abort().unwrap();
                    txn.commit().unwrap();
                }

                let check = |db: &Database| {
                    let txn = db.begin_txn();
                    for (i, &id) in ids.iter().enumerate() {
                        let row = txn.get(table, id).unwrap().unwrap().values;
                        assert_eq!(row[..2], [Value::Int64(i as i64), expected[i].clone()]);
                        assert_eq!(row.len(), 2 + added);
                        for (c, value) in row[2..].iter().enumerate() {
                            match kind {
                                "ints" => assert_eq!(*value, Value::Null),
                                "defaults" => assert_eq!(*value, Value::Int32(c as i32)),
                                _ => assert_eq!(*value, Value::VarChar(text.into())),
                            }
                        }
                    }
                    for &id in &inserted {
                        assert!(txn.get(table, id).unwrap().is_some());
                    }
                    let batches = txn.scan_all_arrow(table, None).unwrap();
                    let rows: usize = batches.iter().map(|b| b.visible_count()).sum();
                    assert_eq!(rows, ids.len() + inserted.len(), "{case}");
                };
                check(&db);
                // First replay the log, then read the checkpointed pages after a vacuum.
                drop(db);
                let db = Database::open(&dir, config.clone()).unwrap();
                check(&db);
                db.vacuum(table).unwrap();
                check(&db);
                // Leaves without room for the new columns are not rewritten every time.
                assert_eq!(db.vacuum(table).unwrap().pages_compacted, 0, "{case}");
                db.checkpoint().unwrap();
                drop(db);
                check(&Database::open(&dir, config).unwrap());
                std::fs::remove_dir_all(&dir).unwrap();
            }
        }
    }
}

#[test]
fn a_leaf_without_room_for_added_columns_keeps_its_own() {
    let narrow = TableSchema {
        table_id: TableId(1),
        name: "t".into(),
        version: 1,
        columns: vec![ColumnDef::new("n", DataType::Int64, false)],
    };
    let mut wide = narrow.clone();
    wide.version = 2;
    for i in 0..10 {
        wide.columns
            .push(ColumnDef::new(format!("c{i}"), DataType::Int64, true));
    }
    let layout = PaxLayout::compute(8192, &narrow, 32).unwrap();
    let mut page = PageBuf::new(8192);
    page.with_mut(|buf| {
        let mut leaf = PaxLeafMut::init(
            buf,
            PageId(2),
            &narrow,
            &layout,
            PageId::NONE,
            PageId::NONE,
            RowId(0),
            RowId(u64::MAX),
            Lsn(1),
        );
        for i in 0..layout.slot_capacity as u64 {
            let row = [Value::Int64(i as i64)];
            leaf.insert_row(&narrow, RowId(i), TxnId(1), &row, &mut NoOverflowWriter)
                .unwrap();
        }
        stamp_page_checksum(buf);
    });

    let rows = |page: &PageBuf| {
        let leaf = PaxLeafRef::new(page).unwrap();
        (0..leaf.slot_capacity())
            .filter(|&slot| leaf.is_occupied(slot))
            .map(|slot| {
                let row = leaf.read_row(&wide, slot, None, &NoOverflowReader).unwrap();
                assert_eq!(row[0], Value::Int64(leaf.row_ids()[slot] as i64));
                assert!(row[1..].iter().all(|v| *v == Value::Null) && row.len() == 11);
                leaf.row_ids()[slot]
            })
            .collect::<Vec<_>>()
    };
    let leaf = PaxLeafRef::new(&page).unwrap();
    assert!(!leaf.fits_schema(&wide, 32).unwrap());
    let compacted = leaf.build_compacted(&wide, 32, true, Lsn(2)).unwrap();
    let kept = PaxLeafRef::new(&compacted).unwrap();
    assert_eq!((kept.num_columns(), kept.schema_version()), (1, 1));
    assert_eq!(rows(&compacted), rows(&page));

    // Splitting makes room after a few rounds and loses no row.
    let mut open = vec![page.clone()];
    let mut done = Vec::new();
    let mut splits = 0;
    while let Some(page) = open.pop() {
        let leaf = PaxLeafRef::new(&page).unwrap();
        if leaf.num_columns() == wide.columns.len() {
            assert_eq!(leaf.schema_version(), 2);
            done.extend(rows(&page));
            continue;
        }
        let (_, left, right) = leaf
            .split(
                &wide,
                PageId(3),
                32,
                short_row(0),
                &mut NoOverflowWriter,
                Lsn(3),
            )
            .unwrap();
        splits += 1;
        open.extend([left, right]);
    }
    assert!(splits > 1);
    done.sort_unstable();
    assert_eq!(done, (0..layout.slot_capacity as u64).collect::<Vec<_>>());
}

/// The values of each row with its ID, in one transaction.
type Rows = Vec<(RowId, Vec<Value>)>;

fn check_rows(db: &Database, table: TableId, rows: &Rows, case: &str) {
    let txn = db.begin_txn();
    for (id, values) in rows {
        let row = txn.get(table, *id).unwrap();
        assert!(
            row.is_some_and(|row| row.values == *values),
            "{case}: {id:?}"
        );
    }
    let seen = txn.scan_all_arrow(table, None).unwrap();
    let seen: usize = seen.iter().map(|batch| batch.visible_count()).sum();
    assert_eq!(seen, rows.len(), "{case}");
    txn.abort().unwrap();
}

fn text_table(db: &Database, columns: usize) -> TableId {
    let mut schema = vec![ColumnDef::new("id", DataType::Int64, false)];
    schema.extend((0..columns).map(|i| ColumnDef::new(format!("s{i}"), DataType::VarChar, true)));
    db.create_table("t", schema).unwrap()
}

fn text_row(id: usize, lengths: &[usize]) -> Vec<Value> {
    let texts = lengths.iter().enumerate().map(|(i, &len)| {
        let letter = char::from(b'a' + ((id + i) % 26) as u8);
        Value::VarChar(letter.to_string().repeat(len))
    });
    std::iter::once(Value::Int64(id as i64))
        .chain(texts)
        .collect()
}

/// Each value is short enough for its page, but not all of a row, or not next to the rows that are
/// there already.
#[test]
fn rows_with_several_long_values_are_stored() {
    for page_size in [8192, 16_384, 32_768] {
        let eighth = page_size / 8;
        // Short rows before them, and the lengths of the values.
        let cases = [
            (0, vec![eighth * 5 / 6; 3]),
            (600, vec![eighth * 3 / 4; 2]),
            (0, vec![eighth; 9]),
            (600, vec![eighth; 30]),
            (
                1,
                vec![eighth, 40, eighth - 1, 0, 13, eighth / 2, eighth + 1],
            ),
        ];
        for (number, (short, lengths)) in cases.into_iter().enumerate() {
            let case = format!("page size {page_size}, case {number}");
            let dir = test_dir("several_long_values");
            let config = DbConfig {
                page_size,
                sync_on_commit: false,
                ..Default::default()
            };
            let db = Database::open(&dir, config.clone()).unwrap();
            let table = text_table(&db, lengths.len());
            let mut txn = db.begin_txn();
            let mut rows = Rows::new();
            for id in 0..short + 40 {
                let values = match id < short {
                    true => text_row(id, &vec![3; lengths.len()]),
                    false => text_row(id, &lengths),
                };
                let row_id = txn
                    .insert(table, values.clone())
                    .unwrap_or_else(|e| panic!("{case}, row {id}: {e}"));
                rows.push((row_id, values));
            }
            txn.commit().unwrap();
            check_rows(&db, table, &rows, &case);

            // Short rows become long ones, in the middle of the table too, while a reader still
            // needs the old versions.
            let before = rows.clone();
            let reader = db.begin_txn();
            for (id, (row_id, values)) in rows.iter_mut().enumerate().step_by(7) {
                let mut txn = db.begin_txn();
                *values = text_row(id + 1, &lengths);
                let changes: Vec<_> = values.iter().cloned().enumerate().collect();
                let updated = txn.update(table, *row_id, &changes);
                assert!(updated.unwrap_or_else(|e| panic!("{case}, update {id}: {e}")));
                txn.commit().unwrap();
            }
            for (row_id, values) in &before {
                let row = reader.get(table, *row_id).unwrap().unwrap();
                assert!(row.values == *values, "{case}: old version of {row_id:?}");
            }
            reader.abort().unwrap();
            check_rows(&db, table, &rows, &case);

            // From the log alone, and after a vacuum.
            drop(db);
            let db = Database::open(&dir, config).unwrap();
            check_rows(&db, table, &rows, &case);
            db.vacuum(table).unwrap();
            check_rows(&db, table, &rows, &case);
            drop(db);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }
}

/// A row that does not fit must not cost the pages of the rows before it.
#[test]
fn long_rows_in_order_fill_their_pages() {
    let dir = test_dir("long_rows_in_order");
    let config = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let page_size = config.page_size;
    let db = Database::open(&dir, config).unwrap();
    let table = text_table(&db, 2);
    // Four rows need a little more than one page, so three fit.
    let lengths = [page_size / 8; 2];
    let rows = 300;
    let mut txn = db.begin_txn();
    for id in 0..rows {
        txn.insert(table, text_row(id, &lengths)).unwrap();
    }
    txn.commit().unwrap();
    db.checkpoint().unwrap();
    let pages = std::fs::metadata(dir.join("data.pax")).unwrap().len() as usize / page_size;
    assert!((rows / 3..rows / 2).contains(&pages), "{pages} pages");
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Each row of a page gets the default when the next row is written there, and long defaults do not
/// fit into the page.
#[test]
fn rows_stay_writable_after_columns_with_long_defaults_are_added() {
    let dir = test_dir("long_default");
    let config = DbConfig {
        sync_on_commit: false,
        ..Default::default()
    };
    let longest = overflow_threshold(config.page_size);
    for (case, old_rows, old_lengths, lengths) in [
        ("short rows", 2000, [3; 2], vec![5 * longest]),
        ("long rows", 200, [longest; 2], vec![longest; 4]),
    ] {
        let _ = std::fs::remove_dir_all(&dir);
        let db = Database::open(&dir, config.clone()).unwrap();
        let table = text_table(&db, 2);
        let mut txn = db.begin_txn();
        let mut rows = Rows::new();
        for id in 0..old_rows {
            let values = text_row(id, &old_lengths);
            rows.push((txn.insert(table, values.clone()).unwrap(), values));
        }
        txn.commit().unwrap();
        for (i, len) in lengths.iter().enumerate() {
            let default = Value::VarChar("d".repeat(*len));
            for (_, values) in &mut rows {
                values.push(default.clone());
            }
            let column = ColumnDef::new(format!("d{i}"), DataType::VarChar, false);
            db.alter_table_add_column(table, column.with_default(default))
                .unwrap();
        }
        check_rows(&db, table, &rows, case);

        // No row is written, so no row needs its own default.
        let size = || std::fs::metadata(dir.join("data.pax")).unwrap().len();
        db.checkpoint().unwrap();
        let before = size();
        db.vacuum(table).unwrap();
        db.checkpoint().unwrap();
        assert_eq!(size(), before, "{case}");
        check_rows(&db, table, &rows, case);

        for (id, (row_id, values)) in rows.iter_mut().enumerate().step_by(171) {
            let mut txn = db.begin_txn();
            values[0] = Value::Int64(id as i64 + 10_000);
            let updated = txn.update(table, *row_id, &[(0, values[0].clone())]);
            assert!(updated.unwrap_or_else(|e| panic!("{case}, update {id}: {e}")));
            txn.commit().unwrap();
        }
        let mut txn = db.begin_txn();
        let values = rows[0].1.clone();
        rows.push((txn.insert(table, values.clone()).unwrap(), values));
        txn.commit().unwrap();
        check_rows(&db, table, &rows, case);

        drop(db);
        let db = Database::open(&dir, config.clone()).unwrap();
        check_rows(&db, table, &rows, case);
        let mut txn = db.begin_txn();
        for (row_id, _) in rows.drain(..100) {
            assert!(txn.delete(table, row_id).unwrap());
        }
        txn.commit().unwrap();
        db.vacuum(table).unwrap();
        check_rows(&db, table, &rows, case);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
