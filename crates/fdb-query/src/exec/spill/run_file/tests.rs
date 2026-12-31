use std::fs::OpenOptions;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    RecordBatchOptions, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType as ArrowDataType, TimeUnit};

use super::*;
use crate::exec::block::{decode_exec_batch, decode_exec_batch_with_names};
use crate::index::key::encode_sort_key_column;

#[test]
fn one_pass_row_sizing_matches_the_per_row_scans() {
    let mut strings = StringViewBuilder::new();
    let mut bytes = BinaryViewBuilder::new();
    for row in 0..37usize {
        if row % 5 == 3 {
            strings.append_null();
        } else {
            strings.append_value("s".repeat(row * 7 % 50));
        }
        bytes.append_value(vec![0u8; (row * 13) % 41]);
    }
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("i", ArrowDataType::Int64, false),
        arrow_schema::Field::new("s", ArrowDataType::Utf8View, true),
        arrow_schema::Field::new("b", ArrowDataType::BinaryView, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(arrow_array::Int64Array::from_iter_values(0..37)),
            Arc::new(strings.finish()),
            Arc::new(bytes.finish()),
        ],
    )
    .unwrap();
    let rows = 0..batch.num_rows();
    assert_eq!(
        spill_gather_max_row_bytes(&batch),
        rows.clone()
            .map(|row| spill_gather_row_bytes(&batch, row))
            .max()
            .unwrap()
    );
    for weights in [false, true] {
        let exec = if weights {
            ExecBatch::with_weights(batch.clone(), Int64Array::from(vec![1i64; 37])).unwrap()
        } else {
            ExecBatch::new(batch.clone())
        };
        assert_eq!(
            spool_max_row_bytes(&exec),
            rows.clone()
                .map(|row| spool_block_row_bytes(&exec, row))
                .max()
                .unwrap()
        );
    }
    let expected = rows
        .map(|row| {
            [1usize, 2, 1]
                .iter()
                .map(|&i| view_row_payload_bytes(batch.column(i), row))
                .sum::<usize>()
        })
        .max()
        .unwrap();
    assert_eq!(
        max_view_row_payload_bytes(&batch, Some(&[1, 2, 1])),
        expected
    );
    assert_eq!(max_view_row_payload_bytes(&batch, Some(&[0])), 0);
    assert_eq!(spill_gather_max_row_bytes(&batch.slice(0, 0)), 0);
}

#[test]
fn managed_run_closes_handles_and_keeps_budget_with_weighted_view_slices() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(crate::exec::spill::MemoryManager::new(64 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let (schema, batch, keys) = sample_all_types_batch();
    let options = RunWriteOptions::sorted(
        vec![SortKeyDir {
            asc: true,
            nulls_first: false,
        }],
        true,
    );
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        schema,
        options,
        &stats,
        memory.reserve("test_index", None),
    )
    .unwrap();
    assert!(writer.file.is_none());
    writer
        .append_block(&batch, Some(&keys), Some(&stats))
        .unwrap();
    let writer_bytes = memory.used_bytes();
    assert!(writer_bytes >= size_of::<BlockIndexEntry>());
    let reader = writer.finish(Some(&stats)).unwrap();
    assert_eq!(spill.fd_pool().open_count(), 1);
    assert_eq!(memory.used_bytes(), writer_bytes);
    let DecodedRunBlock {
        batch: read,
        keys: read_keys,
        reservation,
    } = reader
        .read_block_reserved(0, memory.reserve("test_block", None))
        .unwrap();
    assert_eq!(read_keys.as_ref(), Some(&keys));
    let charged = retain_batch_reservation(read, reservation).unwrap();
    let slice = charged.slice(1, 2);
    drop(charged);
    let mut competing = memory.reserve("test_competing", None);
    competing
        .try_grow(memory.available_bytes() - reader.max_block_read_bytes() + 1)
        .unwrap();
    assert!(matches!(
        reader.read_block_reserved(0, memory.reserve("test_block", None)),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    drop(competing);
    drop(reader);
    assert_eq!(spill.active_file_count(), 0);
    assert!(memory.used_bytes() > 0);
    assert_eq!(slice.weights_slice(), batch.slice(1, 2).weights_slice());
    for column in [0, 7, 8] {
        assert_eq!(
            slice.batch.column(column),
            batch.slice(1, 2).batch.column(column)
        );
    }
    drop(slice);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn budgeted_spill_admits_one_index_entry_when_geometric_growth_will_not_fit() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(crate::exec::spill::MemoryManager::new(64 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let (schema, batch, keys) = sample_all_types_batch();
    let batch = batch.slice(0, 1);
    let keys = keys.slice(0, 1);
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        schema,
        RunWriteOptions::sorted(
            vec![SortKeyDir {
                asc: true,
                nulls_first: false,
            }],
            true,
        ),
        &stats,
        memory.reserve("test_index", None),
    )
    .unwrap();
    for _ in 0..8 {
        writer
            .append_block(&batch, Some(&keys), Some(&stats))
            .unwrap();
    }
    assert_eq!(writer.index.capacity(), 8);
    let one_block = keyed_exec_batch_len(&batch, Some(&keys)).unwrap()
        + batch.num_columns() * 3
        + 2 * keys.key_at(0).len()
        + size_of::<BlockIndexEntry>();
    let mut competing = memory.reserve("test_competing", None);
    competing
        .try_grow(memory.available_bytes() - one_block)
        .unwrap();
    writer
        .append_block(&batch, Some(&keys), Some(&stats))
        .unwrap();
    assert_eq!(writer.index.capacity(), 9);
    drop(competing);
    let reader = writer.finish(Some(&stats)).unwrap();
    assert_eq!(reader.row_count(), 9);
    assert_eq!(reader.max_key(), Some(keys.key_at(0)));
    drop(reader);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}

#[test]
fn aggregate_run_charges_compact_locations_and_reopens_as_format_v1() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(crate::exec::spill::MemoryManager::new(64 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let (schema, batch, _) = sample_all_types_batch();
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        schema,
        RunWriteOptions::unsorted(batch.weights.is_some()),
        &stats,
        memory.reserve("test_index", None),
    )
    .unwrap();
    writer.use_compact_index();
    let before = memory.used_bytes();
    for _ in 0..8 {
        writer.append_block(&batch, None, Some(&stats)).unwrap();
    }
    assert_eq!(memory.used_bytes() - before, 8 * size_of::<BlockLocation>());
    let run = writer.finish(Some(&stats)).unwrap();
    assert_eq!(run.block_count(), 8);
    assert_eq!(run.row_count(), 8 * batch.num_rows() as u64);
    let reopened = RunFileReader::open_path(run.path().to_path_buf()).unwrap();
    assert_eq!(reopened.block_count(), run.block_count());
    for block in 0..run.block_count() {
        let decoded = run
            .read_block_reserved(block, memory.reserve("test_read", None))
            .unwrap();
        assert_eq!(decoded.batch.batch, batch.batch);
        assert_eq!(decoded.batch.weights_slice(), batch.weights_slice());
        let (on_disk, _) = reopened.read_block(block).unwrap();
        assert_eq!(on_disk.batch, batch.batch);
        assert_eq!(on_disk.weights_slice(), batch.weights_slice());
    }
    drop(reopened);
    drop(run);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}

#[test]
fn borrowed_write_workspace_preserves_required_indexes_for_later_blocks() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(crate::exec::spill::MemoryManager::new(64 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let (schema, batch, _) = sample_all_types_batch();
    let batch = batch.slice(0, 1);
    let new_writer = || {
        RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::unsorted(batch.weights.is_some()),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap()
    };
    let mut writer = new_writer();
    let mut other = new_writer();
    for _ in 0..2 {
        writer.append_block(&batch, None, Some(&stats)).unwrap();
    }
    other.append_block(&batch, None, Some(&stats)).unwrap();
    assert_eq!(writer.index.capacity(), 2);
    assert_eq!(other.index.capacity(), 1);

    let codec = keyed_exec_batch_len(&batch, None).unwrap() + batch.num_columns() * 3;
    let mut workspace = memory.reserve("test_write", None);
    workspace
        .try_grow(codec + 2 * size_of::<BlockIndexEntry>())
        .unwrap();
    let mut competing = memory.reserve("test_competing", None);
    competing.try_grow(memory.available_bytes()).unwrap();

    for writer in [&mut writer, &mut other] {
        writer
            .append_borrowed_row(&batch, 0, &stats, &mut workspace)
            .unwrap();
    }
    assert_eq!(workspace.reserved(), codec);
    assert_eq!(writer.index.len(), 3);
    assert_eq!(other.index.len(), 2);
    drop(workspace);
    drop(competing);
    let reader = writer.finish(Some(&stats)).unwrap();
    let other_reader = other.finish(Some(&stats)).unwrap();
    assert_eq!(reader.row_count(), 3);
    assert_eq!(other_reader.row_count(), 2);
    drop(reader);
    drop(other_reader);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}

fn sample_all_types_batch() -> (SchemaRef, ExecBatch, EncodedKeys) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("b", ArrowDataType::Boolean, true),
        Field::new("i32", ArrowDataType::Int32, true),
        Field::new("i64", ArrowDataType::Int64, false),
        Field::new("u64", ArrowDataType::UInt64, true),
        Field::new("f32", ArrowDataType::Float32, true),
        Field::new("f64", ArrowDataType::Float64, true),
        Field::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("s", ArrowDataType::Utf8View, true),
        Field::new("bin", ArrowDataType::BinaryView, true),
    ]));
    let mut sb = StringViewBuilder::new();
    sb.append_value("short");
    sb.append_null();
    sb.append_value("a very long string view payload exceeding 12 bytes with\0nul");
    let mut bb = BinaryViewBuilder::new();
    bb.append_value(b"\x00\x01\xff");
    bb.append_value(b"binary payload\0longer than twelve bytes!");
    bb.append_null();

    let f64_vals = vec![
        Some(-0.0f64),
        Some(0.0f64),
        Some(f64::from_bits(0x7ff8_0000_0000_0001)),
    ];
    let f32_vals = vec![
        Some(-0.0f32),
        Some(0.0f32),
        Some(f32::from_bits(0x7fc0_0001)),
    ];
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(BooleanArray::from(vec![Some(false), None, Some(true)])),
            Arc::new(Int32Array::from(vec![Some(-10), Some(0), None])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(UInt64Array::from(vec![Some(0), None, Some(u64::MAX)])),
            Arc::new(Float32Array::from(f32_vals)),
            Arc::new(Float64Array::from(f64_vals)),
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(-5),
                Some(100),
                None,
            ])),
            Arc::new(sb.finish()),
            Arc::new(bb.finish()),
        ],
    )
    .unwrap();
    let weights = Int64Array::from(vec![1, -2, 5]);
    let eb = ExecBatch::with_weights(rb, weights).unwrap();
    let mut row_keys = vec![Vec::new(); 3];
    encode_sort_key_column(eb.batch.column(2).as_ref(), true, false, &mut row_keys).unwrap();
    let keys = EncodedKeys::from_row_keys(&row_keys).unwrap();
    (schema, eb, keys)
}

fn assert_decoded_batch(actual: &ExecBatch, expected: &ExecBatch) {
    assert_eq!(actual.schema(), expected.schema());
    assert_eq!(actual.num_rows(), expected.num_rows());
    assert_eq!(actual.weights_slice(), expected.weights_slice());
    for (index, (actual, expected)) in actual
        .batch
        .columns()
        .iter()
        .zip(expected.batch.columns())
        .enumerate()
    {
        match expected.data_type() {
            ArrowDataType::Float32 => {
                let bits = |array: &dyn Array| {
                    array
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .unwrap()
                        .iter()
                        .map(|value| value.map(f32::to_bits))
                        .collect::<Vec<_>>()
                };
                assert_eq!(bits(actual.as_ref()), bits(expected.as_ref()));
            }
            ArrowDataType::Float64 => {
                let bits = |array: &dyn Array| {
                    array
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .iter()
                        .map(|value| value.map(f64::to_bits))
                        .collect::<Vec<_>>()
                };
                assert_eq!(bits(actual.as_ref()), bits(expected.as_ref()));
            }
            _ => assert!(actual.as_ref() == expected.as_ref(), "column {index}"),
        }
    }
}

#[test]
fn keyed_columnar_block_roundtrip_and_cdc_rejection() {
    let (schema, eb, keys) = sample_all_types_batch();
    let mut buf = Vec::new();
    encode_keyed_exec_batch(&eb, Some(&keys), &mut buf).unwrap();

    // Keyless CDC decoder must reject FLAG_HAS_KEYS.
    let mut s_cdc = buf.as_slice();
    assert!(decode_exec_batch(&mut s_cdc, Some(&schema)).is_err());
    let mut s_cdc = buf.as_slice();
    assert!(decode_exec_batch_with_names(&mut s_cdc, None).is_err());

    // Keyed run decoder must round-trip losslessly (including -0.0 / +0.0 / NaN bits).
    let mut s_run = buf.as_slice();
    let (dec_eb, dec_keys) = decode_keyed_exec_batch(&mut s_run, Some(&schema)).unwrap();
    assert!(s_run.is_empty());
    assert_eq!(dec_keys.as_ref(), Some(&keys));
    assert_decoded_batch(&dec_eb, &eb);
}

#[test]
fn encoder_and_writer_reject_invalid_packed_offsets() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let (schema, batch, valid_keys) = sample_all_types_batch();
    let mut writer = RunFileWriter::create_spill(
        &mgr,
        1,
        schema,
        RunWriteOptions::sorted(vec![], true),
        &stats,
    )
    .unwrap();
    let initial_offset = writer.bytes_written();
    for offsets in [
        vec![0, 1, 2],
        vec![1, 1, 2, 3],
        vec![0, 2, 1, 3],
        vec![0, 1, 2, 2],
    ] {
        let keys = EncodedKeys {
            offsets,
            bytes: b"abc".to_vec(),
        };
        let mut out = Vec::new();
        assert!(matches!(
            encode_keyed_exec_batch(&batch, Some(&keys), &mut out),
            Err(Error::InvalidSchema(_))
        ));
        assert!(out.is_empty());
        assert!(matches!(
            writer.append_block(&batch, Some(&keys), Some(&stats)),
            Err(Error::InvalidSchema(_))
        ));
        assert_eq!(writer.bytes_written(), initial_offset);
    }
    writer
        .append_block(&batch, Some(&valid_keys), Some(&stats))
        .unwrap();
    assert_eq!(writer.finish(Some(&stats)).unwrap().block_count(), 1);
}

#[test]
fn writer_rejects_unordered_keys_within_and_across_blocks() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let (schema, batch, valid_keys) = sample_all_types_batch();
    let mut writer = RunFileWriter::create_spill(
        &mgr,
        1,
        schema,
        RunWriteOptions::sorted(vec![], true),
        &stats,
    )
    .unwrap();
    let unordered = valid_keys.take(&[1, 0, 2]).unwrap();
    assert!(matches!(
        writer.append_block(&batch, Some(&unordered), Some(&stats)),
        Err(Error::InvalidSchema(_))
    ));
    writer
        .append_block(&batch, Some(&valid_keys), Some(&stats))
        .unwrap();
    assert!(matches!(
        writer.append_block(&batch, Some(&valid_keys), Some(&stats)),
        Err(Error::InvalidSchema(_))
    ));
    let reader = writer.finish(Some(&stats)).unwrap();
    assert_eq!(reader.block_count(), 1);
    assert_eq!(reader.row_count(), 3);
}

#[test]
fn index_and_block_validators_check_ranges_and_fences() {
    let path = Path::new("test.run");
    let entry = BlockIndexEntry {
        file_offset: 100,
        block_len: 32,
        row_count: 2,
        min_key: b"b".to_vec(),
        max_key: b"c".to_vec(),
    };
    assert_eq!(
        validate_index_entry(&entry, 100, 132, Some(b"b"), true, path).unwrap(),
        132
    );
    for (next_offset, section_end, previous_max, sorted) in [
        (99, 132, None, true),
        (101, 132, None, true),
        (100, 131, None, true),
        (100, 132, Some(&b"c"[..]), true),
        (100, 132, None, false),
    ] {
        assert!(matches!(
            validate_index_entry(&entry, next_offset, section_end, previous_max, sorted, path),
            Err(Error::SpillCorrupt { .. })
        ));
    }
    for invalid in [
        BlockIndexEntry {
            row_count: 0,
            ..entry.clone()
        },
        BlockIndexEntry {
            block_len: 0,
            ..entry.clone()
        },
        BlockIndexEntry {
            block_len: u32::MAX,
            ..entry.clone()
        },
        BlockIndexEntry {
            min_key: b"d".to_vec(),
            ..entry.clone()
        },
    ] {
        assert!(matches!(
            validate_index_entry(&invalid, 100, 132, None, true, path),
            Err(Error::SpillCorrupt { .. })
        ));
    }

    let keys = EncodedKeys::from_row_keys(&[b"b".to_vec(), b"c".to_vec()]).unwrap();
    let reversed = keys.take(&[1, 0]).unwrap();
    let wrong_fence = BlockIndexEntry {
        min_key: b"a".to_vec(),
        ..entry.clone()
    };
    RunIndex::FullFences(vec![entry.clone()])
        .validate_block_keys(0, Some(&keys), true, path)
        .unwrap();
    for (block_keys, index_entry, sorted) in [
        (None, &entry, true),
        (Some(&keys), &entry, false),
        (Some(&reversed), &entry, true),
        (Some(&keys), &wrong_fence, true),
    ] {
        assert!(matches!(
            RunIndex::FullFences(vec![index_entry.clone()])
                .validate_block_keys(0, block_keys, sorted, path),
            Err(Error::SpillCorrupt { .. })
        ));
    }
    // CompactSampled also validates exact anchors and inter-block order between anchors.
    let compact = RunIndex::CompactSampled {
        locs: vec![
            BlockLocation {
                file_offset: 100,
                block_len: 32,
                row_count: 2,
            };
            3
        ],
        anchors: vec![
            (0, b"a".to_vec(), b"b".to_vec()),
            (2, b"d".to_vec(), b"e".to_vec()),
        ],
    };
    let mid_ok = EncodedKeys::from_row_keys(&[b"b".to_vec(), b"d".to_vec()]).unwrap();
    compact
        .validate_block_keys(1, Some(&mid_ok), true, path)
        .unwrap();
    let mid_below_prev = EncodedKeys::from_row_keys(&[b"a".to_vec(), b"c".to_vec()]).unwrap();
    assert!(matches!(
        compact.validate_block_keys(1, Some(&mid_below_prev), true, path),
        Err(Error::SpillCorrupt { .. })
    ));
    let mid_above_next = EncodedKeys::from_row_keys(&[b"c".to_vec(), b"e".to_vec()]).unwrap();
    assert!(matches!(
        compact.validate_block_keys(1, Some(&mid_above_next), true, path),
        Err(Error::SpillCorrupt { .. })
    ));
}

#[test]
fn schema_descriptor_validator_rejects_counts_beyond_its_bounds() {
    let path = Path::new("test.run");
    assert!(matches!(
        decode_schema_descriptor(&u32::MAX.to_le_bytes(), path),
        Err(Error::SpillCorrupt { reason, .. }) if reason.contains("col_count")
    ));
    let mut descriptor = 0u32.to_le_bytes().to_vec();
    descriptor.extend_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        decode_schema_descriptor(&descriptor, path),
        Err(Error::SpillCorrupt { reason, .. }) if reason.contains("sort_key_count")
    ));
}

#[test]
fn standalone_weighted_sorted_run_reopens_across_equal_boundary_keys() {
    let mgr = SpillManager::ephemeral();
    let stats = AtomicExecutionStats::default();
    let (handle, file) = mgr.create_spill_file(1, &stats).unwrap();
    let path = handle.path().to_path_buf();
    let (schema, batch, keys) = sample_all_types_batch();
    let dirs = vec![SortKeyDir {
        asc: true,
        nulls_first: false,
    }];
    let mut options = RunWriteOptions::sorted(dirs.clone(), true);
    options.enable_bloom = true;
    options.expected_rows = 4;
    let mut writer =
        RunFileWriter::create_file(path.clone(), file, Arc::clone(&schema), options).unwrap();
    for offset in 0..2 {
        writer
            .append_block(&batch.slice(offset, 2), Some(&keys.slice(offset, 2)), None)
            .unwrap();
    }
    drop(writer.finish(None).unwrap());

    let reader = RunFileReader::open_path(path).unwrap();
    assert_eq!(reader.schema(), &schema);
    assert_eq!(reader.sort_dirs(), dirs.as_slice());
    assert!(reader.is_sorted() && reader.has_weights());
    assert!(reader.bloom.is_some());
    assert_eq!(reader.block_count(), 2);
    assert_eq!(reader.row_count(), 4);
    for row in 0..batch.num_rows() {
        assert!(reader.may_contain_key(keys.key_at(row)));
    }
    assert_eq!(reader.seek_block(keys.key_at(0)).unwrap(), Some(0));
    assert_eq!(reader.seek_block(keys.key_at(1)).unwrap(), Some(0));
    assert_eq!(reader.seek_block(keys.key_at(2)).unwrap(), Some(1));
    assert!(!reader.may_contain_key(&[0xFF; 16]));
    assert_eq!(reader.seek_block(&[0xFF; 16]).unwrap(), None);
    for offset in 0..2 {
        let (decoded, decoded_keys) = reader.read_block(offset).unwrap();
        assert_eq!(decoded_keys, Some(keys.slice(offset, 2)));
        assert_decoded_batch(&decoded, &batch.slice(offset, 2));
    }
}

#[test]
fn unsorted_unweighted_run_reopens_in_append_order() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let (schema, batch, _) = sample_all_types_batch();
    let batch = ExecBatch::new(batch.batch);
    let blocks = [batch.slice(2, 1), batch.slice(0, 2)];
    let mut writer = RunFileWriter::create_spill(
        &mgr,
        1,
        Arc::clone(&schema),
        RunWriteOptions::unsorted(false),
        &stats,
    )
    .unwrap();
    for block in &blocks {
        writer.append_block(block, None, Some(&stats)).unwrap();
    }
    let sealed = writer.finish(Some(&stats)).unwrap();
    let reader = RunFileReader::open_path(sealed.path().to_path_buf()).unwrap();
    assert_eq!(reader.schema(), &schema);
    assert!(!reader.is_sorted() && !reader.has_weights());
    assert!(reader.sort_dirs().is_empty());
    assert_eq!(reader.block_count(), blocks.len());
    assert_eq!(reader.row_count(), 3);
    assert_eq!(reader.seek_block(b"key").unwrap(), None);
    for (index, expected) in blocks.iter().enumerate() {
        let (decoded, keys) = reader.read_block(index).unwrap();
        assert!(keys.is_none());
        assert_decoded_batch(&decoded, expected);
    }
}

#[test]
fn empty_and_zero_column_runs_reopen_with_their_row_counts() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let schema = Arc::new(Schema::empty());
    for weights in [vec![], vec![1, -3, 5]] {
        let options = RecordBatchOptions::new().with_row_count(Some(weights.len()));
        let rb = RecordBatch::try_new_with_options(Arc::clone(&schema), vec![], &options).unwrap();
        let batch = ExecBatch::with_weights(rb, Int64Array::from(weights)).unwrap();
        let mut writer = RunFileWriter::create_spill(
            &mgr,
            1,
            Arc::clone(&schema),
            RunWriteOptions::unsorted(true),
            &stats,
        )
        .unwrap();
        writer.append_block(&batch, None, Some(&stats)).unwrap();
        let sealed = writer.finish(Some(&stats)).unwrap();
        let reader = RunFileReader::open_path(sealed.path().to_path_buf()).unwrap();
        assert_eq!(reader.schema(), &schema);
        assert_eq!(reader.row_count(), batch.num_rows() as u64);
        assert_eq!(reader.block_count(), usize::from(!batch.is_empty()));
        assert!(reader.has_weights());
        if !batch.is_empty() {
            let (decoded, keys) = reader.read_block(0).unwrap();
            assert!(keys.is_none());
            assert_decoded_batch(&decoded, &batch);
        }
    }
}

#[test]
fn standalone_writer_checks_position_and_preserves_existing_run() {
    let mgr = SpillManager::ephemeral();
    let stats = AtomicExecutionStats::default();
    let (handle, mut file) = mgr.create_spill_file(1, &stats).unwrap();
    let path = handle.path().to_path_buf();
    let (schema, batch, _) = sample_all_types_batch();
    let options = RunWriteOptions::unsorted(true);
    file.seek(std::io::SeekFrom::Start(1)).unwrap();
    assert!(matches!(
        RunFileWriter::create_file(path.clone(), file, Arc::clone(&schema), options.clone()),
        Err(Error::InvalidSchema(_))
    ));
    let read_write = || {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap()
    };
    let file = read_write();
    assert_eq!(file.metadata().unwrap().len(), 0);
    let mut writer =
        RunFileWriter::create_file(path.clone(), file, Arc::clone(&schema), options.clone())
            .unwrap();
    writer.append_block(&batch, None, None).unwrap();
    drop(writer.finish(None).unwrap());
    let bytes = std::fs::read(&path).unwrap();

    assert!(matches!(
        RunFileWriter::create_file(path.clone(), read_write(), schema, options),
        Err(Error::InvalidSchema(_))
    ));
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(RunFileReader::open_path(path).unwrap().row_count(), 3);
}

#[test]
fn standalone_writer_cannot_seal_with_an_append_handle() {
    let mgr = SpillManager::ephemeral();
    let stats = AtomicExecutionStats::default();
    let (handle, file) = mgr.create_spill_file(1, &stats).unwrap();
    drop(file);
    let path = handle.path().to_path_buf();
    let append = OpenOptions::new()
        .read(true)
        .append(true)
        .open(&path)
        .unwrap();
    let schema = Arc::new(Schema::empty());
    let writer =
        RunFileWriter::create_file(path, append, schema, RunWriteOptions::unsorted(false)).unwrap();
    assert!(matches!(writer.finish(None), Err(Error::InvalidSchema(_))));
}

#[test]
fn writer_checks_column_types_and_nullable_values_before_append() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "id",
        ArrowDataType::Int64,
        false,
    )]));
    let mut writer = RunFileWriter::create_spill(
        &mgr,
        1,
        Arc::clone(&schema),
        RunWriteOptions::unsorted(false),
        &stats,
    )
    .unwrap();
    let batch = |col: arrow_array::ArrayRef| {
        let field = Field::new("source", col.data_type().clone(), true);
        ExecBatch::new(RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![col]).unwrap())
    };
    let initial_offset = writer.bytes_written();
    assert!(matches!(
        writer.append_block(
            &batch(Arc::new(Int32Array::from(vec![1]))),
            None,
            Some(&stats)
        ),
        Err(Error::InvalidSchema(_))
    ));
    assert!(matches!(
        writer.append_block(
            &batch(Arc::new(Int64Array::from(vec![None]))),
            None,
            Some(&stats)
        ),
        Err(Error::InvalidSchema(_))
    ));
    assert_eq!(writer.bytes_written(), initial_offset);
    writer
        .append_block(
            &batch(Arc::new(Int64Array::from(vec![1]))),
            None,
            Some(&stats),
        )
        .unwrap();
    let (read, _) = writer.finish(Some(&stats)).unwrap().read_block(0).unwrap();
    assert_eq!(read.schema(), schema);
    assert_eq!(read.num_rows(), 1);
}

#[test]
fn truncated_block_reports_spill_path_and_read_range() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let (schema, batch, _) = sample_all_types_batch();
    let mut writer =
        RunFileWriter::create_spill(&mgr, 1, schema, RunWriteOptions::unsorted(true), &stats)
            .unwrap();
    writer.append_block(&batch, None, Some(&stats)).unwrap();
    let sealed = writer.finish(Some(&stats)).unwrap();
    let reader = RunFileReader::open_path(sealed.path().to_path_buf()).unwrap();
    let entry = reader.block_index_entry(0).unwrap().unwrap();

    // Simulate ordinary data loss after the reader has loaded the sparse index.
    OpenOptions::new()
        .write(true)
        .open(reader.path())
        .unwrap()
        .set_len(entry.file_offset + u64::from(entry.block_len) - 1)
        .unwrap();

    match reader.read_block(0).unwrap_err() {
        Error::SpillCorrupt { path, reason } => {
            assert_eq!(path.as_path(), reader.path());
            assert!(reason.contains(&format!(
                "unexpected EOF reading {} bytes at offset {}",
                entry.block_len, entry.file_offset
            )));
        }
        other => panic!("expected a corrupt spill, got {other:?}"),
    }
}

#[test]
fn run_file_reports_crc_failures_for_each_damaged_region() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let (schema, eb, keys) = sample_all_types_batch();
    let opts = RunWriteOptions {
        sorted: true,
        has_weights: true,
        sort_dirs: vec![SortKeyDir {
            asc: true,
            nulls_first: false,
        }],
        enable_bloom: true,
        expected_rows: 3,
        bloom_extractor: BloomKeyExtractor::FullKey,
        block_bytes: usize::MAX,
    };
    let mut w = RunFileWriter::create_spill(&mgr, 1, Arc::clone(&schema), opts, &stats).unwrap();
    w.append_block(&eb, Some(&keys), Some(&stats)).unwrap();
    let sealed = w.finish(Some(&stats)).unwrap();
    let reader = RunFileReader::open_path(sealed.path().to_path_buf()).unwrap();
    reader.read_block(0).unwrap();
    let orig_bytes = std::fs::read(reader.path()).unwrap();
    let entry = reader.block_index_entry(0).unwrap().unwrap();
    let block_start = usize::try_from(entry.file_offset).unwrap();
    let block_end = block_start + entry.block_len as usize;
    let index_start = u64::from_le_bytes(orig_bytes[24..32].try_into().unwrap()) as usize;
    let bloom_start = u64::from_le_bytes(orig_bytes[32..40].try_into().unwrap()) as usize;
    let footer_start = orig_bytes.len() - RUN_FOOTER_LEN;
    assert_eq!(&orig_bytes[block_start..block_start + 4], b"FDBB");
    assert_eq!(block_end, index_start);
    assert!(block_start + BLOCK_HEADER_LEN < block_end);
    assert!(index_start + 4 < bloom_start && bloom_start + 12 < footer_start);

    // Flip one bit in each checksum's covered data, leaving its stored CRC intact.
    for (flip_pos, block_damage, message) in [
        (59, false, "run header CRC32C mismatch"),
        (block_start + 12, true, "ColumnarBlock CRC32C mismatch"),
        (block_end - 1, true, "ColumnarBlock CRC32C mismatch"),
        (index_start + 4, false, "sparse block index CRC32C mismatch"),
        (bloom_start + 12, false, "bloom filter CRC32C mismatch"),
        (footer_start, false, "run footer CRC32C mismatch"),
    ] {
        let mut corrupted = orig_bytes.clone();
        corrupted[flip_pos] ^= 1;
        let (handle, file) = mgr.create_spill_file(1, &stats).unwrap();
        drop(file);
        std::fs::write(handle.path(), &corrupted).unwrap();
        let open = RunFileReader::open_path(handle.path().to_path_buf());
        let error = if block_damage {
            open.expect("damaged block should leave file metadata readable")
                .read_block(0)
                .unwrap_err()
        } else {
            open.unwrap_err()
        };
        assert!(
            matches!(&error, Error::SpillCorrupt { path, reason }
                if path.as_path() == handle.path() && reason.contains(message)),
            "expected {message} for bit flip at {flip_pos}, got {error:?}"
        );
    }
}

#[test]
fn format_v1_rejects_legacy_layout_missing_flag_reserved_bytes_and_descriptor_corruption() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let (schema, eb, keys) = sample_all_types_batch();
    let mut opts = RunWriteOptions::sorted(
        vec![SortKeyDir {
            asc: true,
            nulls_first: false,
        }],
        true,
    );
    opts.enable_bloom = true;
    opts.expected_rows = 3;
    let mut w = RunFileWriter::create_spill(&mgr, 1, Arc::clone(&schema), opts, &stats).unwrap();
    w.append_block(&eb, Some(&keys), Some(&stats)).unwrap();
    let sealed = w.finish(Some(&stats)).unwrap();
    let orig = std::fs::read(sealed.path()).unwrap();

    let write_and_open = |bytes: &[u8]| {
        let (h, f) = mgr.create_spill_file(1, &stats).unwrap();
        drop(f);
        std::fs::write(h.path(), bytes).unwrap();
        RunFileReader::open_path(h.path().to_path_buf())
    };

    // 1. Pre-Phase 5 layout: flags without RUN_FLAG_HAS_DESCRIPTOR_CRC, [52..60] zeroed,
    //    recomputed valid header CRC. Must fail deterministically.
    let mut legacy = orig.clone();
    let old_flags =
        u32::from_le_bytes(legacy[8..12].try_into().unwrap()) & !RUN_FLAG_HAS_DESCRIPTOR_CRC;
    legacy[8..12].copy_from_slice(&old_flags.to_le_bytes());
    legacy[52..60].fill(0);
    let legacy_crc = crc32c(&legacy[4..60]);
    legacy[60..64].copy_from_slice(&legacy_crc.to_le_bytes());
    assert!(matches!(
        write_and_open(&legacy),
        Err(Error::SpillCorrupt { reason, .. }) if reason.contains("RUN_FLAG_HAS_DESCRIPTOR_CRC")
    ));

    // 2. Non-zero reserved byte at [56..60] with recomputed header CRC.
    let mut bad_reserved = orig.clone();
    bad_reserved[56] = 1;
    let bad_res_crc = crc32c(&bad_reserved[4..60]);
    bad_reserved[60..64].copy_from_slice(&bad_res_crc.to_le_bytes());
    assert!(matches!(
        write_and_open(&bad_reserved),
        Err(Error::SpillCorrupt { reason, .. }) if reason.contains("non-zero reserved bytes")
    ));

    // 3. Structure-preserving descriptor corruption: flip nullable flag of column 0 (still a
    //    valid 0/1 byte!) without updating header schema_crc32c.
    let mut desc_corrupt = orig.clone();
    // Descriptor starts at byte 64: [0..4] col_count, [4] dt_tag, [5] nullable_byte.
    desc_corrupt[64 + 5] ^= 1;
    assert!(matches!(
        write_and_open(&desc_corrupt),
        Err(Error::SpillCorrupt { reason, .. }) if reason.contains("schema descriptor CRC32C mismatch")
    ));
}

#[test]
fn prefix_bloom_policies_roundtrip_across_reopen_and_handle_shorter_probes_and_null_sentinel() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(crate::exec::spill::MemoryManager::new(
        4 * 1024 * 1024,
        0.75,
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("g1", ArrowDataType::Int64, true),
        Field::new("g2", ArrowDataType::Utf8View, true),
        Field::new("v", ArrowDataType::Int64, false),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(1), Some(3), None])),
            Arc::new(StringViewArray::from(vec![
                Some("alpha\0x"),
                Some("alpha\0x"),
                Some("beta"),
                None,
            ])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
        ],
    )
    .unwrap();
    let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1, 2, 1, 1])).unwrap();

    // 1. SortPrefix (2 cols: Int64 ASC NULLS LAST, VarChar DESC NULLS FIRST) + row tiebreaker.
    let dir0 = SortKeyDir {
        asc: true,
        nulls_first: false,
    };
    let dir1 = SortKeyDir {
        asc: false,
        nulls_first: true,
    };
    let mut prefix_keys = vec![Vec::new(); 4];
    encode_sort_key_column(
        eb.batch.column(0).as_ref(),
        dir0.asc,
        dir0.nulls_first,
        &mut prefix_keys,
    )
    .unwrap();
    encode_sort_key_column(
        eb.batch.column(1).as_ref(),
        dir1.asc,
        dir1.nulls_first,
        &mut prefix_keys,
    )
    .unwrap();
    let mut full_keys = prefix_keys.clone();
    encode_sort_key_column(eb.batch.column(2).as_ref(), true, false, &mut full_keys).unwrap();
    let packed = EncodedKeys::from_row_keys(&full_keys).unwrap();

    let policy =
        BloomKeyExtractor::SortPrefix(vec![(DataType::Int64, dir0), (DataType::VarChar, dir1)]);
    let mut opts = RunWriteOptions::sorted(vec![dir0, dir1], true);
    opts.enable_bloom = true;
    opts.expected_rows = 4;
    opts.bloom_extractor = policy.clone();

    let sid = mgr.alloc_spine_id();
    let mut writer = RunFileWriter::create_spine(
        &mgr,
        sid,
        1,
        Arc::clone(&schema),
        opts,
        mem.reserve("spine_test", None),
    )
    .unwrap();
    writer.append_block(&eb, Some(&packed), None).unwrap();
    let reader = writer.finish_with_sync(None, true).unwrap();
    let reopened = RunFileReader::open_path(reader.path().to_path_buf()).unwrap();
    assert_eq!(reopened.bloom_extractor(), &policy);

    // Exact 2-column prefixes and full keys present must return true.
    for row in 0..4 {
        assert!(reopened.may_contain_prefix(&prefix_keys[row]));
        assert!(reopened.may_contain_key(&full_keys[row]));
    }
    // Shorter 1-column prefix probe falls back to fences (returns true when inside fences).
    let mut shorter = vec![Vec::new(); 1];
    encode_sort_key_column(
        &Int64Array::from(vec![1i64]),
        dir0.asc,
        dir0.nulls_first,
        &mut shorter,
    )
    .unwrap();
    assert!(reopened.may_contain_prefix(&shorter[0]));

    // Non-existent 2-column prefix inside fences is rejected by Bloom with high probability
    // (test many keys to be deterministic).
    let mut rejected = 0usize;
    for probe in 100..200i64 {
        let mut pk = vec![Vec::new(); 1];
        encode_sort_key_column(
            &Int64Array::from(vec![probe]),
            dir0.asc,
            dir0.nulls_first,
            &mut pk,
        )
        .unwrap();
        encode_sort_key_column(
            &StringViewArray::from(vec!["missing"]),
            dir1.asc,
            dir1.nulls_first,
            &mut pk,
        )
        .unwrap();
        if !reopened.may_contain_prefix(&pk[0]) {
            rejected += 1;
        }
    }
    assert!(
        rejected > 90,
        "expected prefix Bloom to reject absent prefixes, rejected {rejected}/100"
    );

    // 2. JoinPrefix including reserved NULL sentinel 0xFF and malformed key rejection.
    let join_policy = BloomKeyExtractor::JoinPrefix(vec![DataType::Int64, DataType::VarChar]);
    let mut j_keys = vec![Vec::new(); 3];
    // Row 0: null_safe NULL + VarChar "a"
    j_keys[0].push(0x00);
    j_keys[0].push(0x20);
    crate::index::key::encode_value(&crate::types::Value::VarChar("a".into()), &mut j_keys[0]);
    let j0_prefix = j_keys[0].clone();
    j_keys[0].extend_from_slice(&[0x01, 0x02]); // tiebreaker
    // Row 1: numeric Int64(7) + VarChar "b"
    j_keys[1].push(0x10);
    j_keys[1].extend_from_slice(&7i64.to_be_bytes());
    j_keys[1].push(0x20);
    crate::index::key::encode_value(&crate::types::Value::VarChar("b".into()), &mut j_keys[1]);
    let j1_prefix = j_keys[1].clone();
    j_keys[1].extend_from_slice(&[0x03, 0x04]); // tiebreaker
    // Row 2: reserved NULL join sentinel 0xFF + tiebreaker
    j_keys[2].push(JOIN_NULL_SENTINEL);
    let j2_prefix = vec![JOIN_NULL_SENTINEL];
    j_keys[2].extend_from_slice(&[0x05, 0x06]); // tiebreaker

    let j_packed = EncodedKeys::from_row_keys(&j_keys).unwrap();
    let mut j_opts = RunWriteOptions::sorted(vec![], true);
    j_opts.enable_bloom = true;
    j_opts.expected_rows = 3;
    j_opts.bloom_extractor = join_policy.clone();

    let mut jw = RunFileWriter::create_spine(
        &mgr,
        mgr.alloc_spine_id(),
        1,
        Arc::clone(&schema),
        j_opts.clone(),
        mem.reserve("spine_join", None),
    )
    .unwrap();
    // Malformed key rejected before writing block.
    let bad_keys = EncodedKeys::from_row_keys(&[vec![0x99], vec![0x9A], vec![0x9B]]).unwrap();
    assert!(matches!(
        jw.append_block(&eb.slice(0, 3), Some(&bad_keys), None),
        Err(Error::InvalidSchema(_))
    ));
    jw.append_block(&eb.slice(0, 3), Some(&j_packed), None)
        .unwrap();
    let jr = jw.finish(None).unwrap();
    let jr_reopen = RunFileReader::open_path(jr.path().to_path_buf()).unwrap();
    assert_eq!(jr_reopen.bloom_extractor(), &join_policy);
    assert!(jr_reopen.may_contain_prefix(&j0_prefix));
    assert!(jr_reopen.may_contain_prefix(&j1_prefix));
    assert!(jr_reopen.may_contain_prefix(&j2_prefix));
    assert!(jr_reopen.may_contain_key(&j_keys[2]));

    // FullKey policy must NOT consult Bloom on shorter prefix probes.
    let mut fk_opts = RunWriteOptions::sorted(vec![dir0], true);
    fk_opts.enable_bloom = true;
    fk_opts.expected_rows = 4;
    fk_opts.bloom_extractor = BloomKeyExtractor::FullKey;
    let mut fkw = RunFileWriter::create_spine(
        &mgr,
        mgr.alloc_spine_id(),
        1,
        Arc::clone(&schema),
        fk_opts,
        mem.reserve("spine_fk", None),
    )
    .unwrap();
    fkw.append_block(&eb, Some(&packed), None).unwrap();
    let fkr = fkw.finish(None).unwrap();
    assert!(fkr.may_contain_prefix(&prefix_keys[0]));
    assert!(fkr.may_contain_key(&full_keys[0]));

    drop((reader, reopened, jr, jr_reopen, fkr));
    assert_eq!(mem.used_bytes(), 0);
    assert_eq!(mgr.active_file_count(), 0);
}

#[test]
fn spine_fd_retention_respects_bounded_budget_and_falls_back_to_reopen() {
    let fd_pool = Arc::new(RunFdPool::new(2));
    let mgr = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&fd_pool)));
    let mem = Arc::new(crate::exec::spill::MemoryManager::new(
        4 * 1024 * 1024,
        0.75,
    ));
    let (schema, eb, keys) = sample_all_types_batch();
    let mut readers = Vec::new();
    for run_id in 1..=4u64 {
        let mut w = RunFileWriter::create_spine(
            &mgr,
            1,
            run_id,
            Arc::clone(&schema),
            RunWriteOptions::sorted(vec![], true),
            mem.reserve("fd_test", None),
        )
        .unwrap();
        w.append_block(&eb, Some(&keys), None).unwrap();
        readers.push(w.finish(None).unwrap());
    }

    let retained = readers.iter().filter(|r| r.has_retained_fd()).count();
    assert_eq!(retained, 2, "LRU pool must retain exactly capacity=2 FDs");
    assert_eq!(fd_pool.open_count(), 2);
    // Every reader (cached or evicted + reopened via LRU pool) reads identically.
    for r in &readers {
        let (decoded, decoded_keys) = r.read_block(0).unwrap();
        assert_eq!(decoded_keys.as_ref(), Some(&keys));
        assert_decoded_batch(&decoded, &eb);
    }
    assert!(fd_pool.open_count() <= 2);
    drop(readers);
    assert_eq!(fd_pool.open_count(), 0);
    assert_eq!(mem.used_bytes(), 0);
    assert_eq!(mgr.active_file_count(), 0);
}

#[test]
fn bloom_admission_degrades_then_omits_filter_under_memory_pressure() {
    const CAP: usize = 64 * 1024;
    let mgr = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(crate::exec::spill::MemoryManager::new(CAP, 0.75));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        ArrowDataType::Int64,
        false,
    )]));
    let dir = SortKeyDir {
        asc: true,
        nulls_first: false,
    };
    let values: Vec<i64> = (0..1000).map(|i| i * 2).collect();
    let mut key_rows = vec![Vec::new(); values.len()];
    encode_sort_key_column(
        &Int64Array::from(values.clone()),
        dir.asc,
        dir.nulls_first,
        &mut key_rows,
    )
    .unwrap();
    let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
    let eb = ExecBatch::with_weights(
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values.clone()))],
        )
        .unwrap(),
        Int64Array::from(vec![1i64; values.len()]),
    )
    .unwrap();

    // `leave` = bytes left available when the writer is created.
    let write = |leave: usize| {
        let mut held = mem.reserve("test_hold", None);
        held.try_grow(mem.available_bytes() - leave).unwrap();
        let mut opts = RunWriteOptions::sorted(vec![dir], true);
        opts.enable_bloom = true;
        // A full-size filter (~1.2 MiB) would never fit under the 64 KiB cap.
        opts.expected_rows = 1_000_000;
        let sid = mgr.alloc_spine_id();
        let mut writer = RunFileWriter::create_spine(
            &mgr,
            sid,
            1,
            Arc::clone(&schema),
            opts,
            mem.reserve("spine_test", None),
        )
        .unwrap();
        // Admission happens at creation; the held bytes are free again for block encoding.
        drop(held);
        writer.append_block(&eb, Some(&keys), None).unwrap();
        writer.finish_with_sync(None, false).unwrap()
    };

    // Capped by headroom: a smaller filter with a higher false-positive rate.
    let degraded = write(CAP);
    let blocks = degraded.bloom_block_count().unwrap();
    assert!(blocks >= 1 && (blocks as usize) * 64 <= CAP / 4);
    // No headroom for even one block: a fence-only run.
    let fence_only = write(128);
    assert_eq!(fence_only.bloom_block_count(), None);
    let reopened = RunFileReader::open_path(fence_only.path().to_path_buf()).unwrap();
    assert_eq!(reopened.bloom_block_count(), None);

    for reader in [&degraded, &fence_only, &reopened] {
        assert_eq!(reader.row_count(), values.len() as u64);
        // Pruning metadata never hides a present key.
        for key in &key_rows {
            assert!(reader.may_contain_key(key));
            assert!(reader.may_contain_prefix(key));
        }
    }
    assert_eq!(degraded.distinct_prefix_count(), Some(values.len() as u64));
    assert_eq!(
        fence_only.distinct_prefix_count(),
        Some(values.len() as u64)
    );
    drop((degraded, fence_only));
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn f017_run_fd_pool_bounds_128_sealed_and_reopened_runs() {
    use std::sync::atomic::AtomicBool;

    use crate::exec::spill::merge::{MergeCursor, MergeMode, MergeRunSource};

    let dir = std::env::temp_dir().join(format!(
        "fdb_f017_fd_pool_{}_{}",
        std::process::id(),
        next_run_uid()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let durable_dir = dir.join("durable");
    std::fs::create_dir_all(&durable_dir).unwrap();

    let pool = Arc::new(RunFdPool::new(16));
    let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&pool)));
    let mem = Arc::new(crate::exec::spill::MemoryManager::new(
        64 * 1024 * 1024,
        0.75,
    ));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        ArrowDataType::Int64,
        false,
    )]));
    let sort_dir = SortKeyDir::asc();

    let make_block = |base: i64| {
        let vals: Vec<i64> = (base..base + 4).collect();
        let arr = Int64Array::from(vals);
        let mut key_rows = vec![Vec::new(); 4];
        encode_sort_key_column(&arr, true, false, &mut key_rows).unwrap();
        let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(arr)]).unwrap();
        let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 4])).unwrap();
        (eb, keys)
    };

    let mut sealed_readers = Vec::with_capacity(64);
    let mut reopened_readers = Vec::with_capacity(64);

    // 64 sealed ephemeral runs + 64 durable reopened runs = 128 live readers under 16-FD cap.
    for i in 0..64usize {
        let mut opts = RunWriteOptions::sorted(vec![sort_dir], true);
        opts.enable_bloom = false;
        let sid = spill.alloc_spine_id();
        let mut w = RunFileWriter::create_spine(
            &spill,
            sid,
            1,
            Arc::clone(&schema),
            opts,
            mem.reserve("f017_sealed", None),
        )
        .unwrap();
        for b in 0..4i64 {
            let (eb, keys) = make_block((i as i64) * 100 + b * 4);
            w.append_block(&eb, Some(&keys), None).unwrap();
        }
        sealed_readers.push(w.finish_with_sync(None, false).unwrap());
        assert!(pool.stats().open_fds <= 16);
    }

    for i in 0..64usize {
        let mut opts = RunWriteOptions::sorted(vec![sort_dir], true);
        opts.enable_bloom = false;
        let path = durable_dir.join(format!("run_{i}.spine"));
        let mut w = RunFileWriter::create_directory_spine_in_pool(
            path.clone(),
            Arc::clone(&pool),
            Arc::clone(&schema),
            opts,
            mem.reserve("f017_dir", None),
        )
        .unwrap();
        for b in 0..4i64 {
            let (eb, keys) = make_block(10_000 + (i as i64) * 100 + b * 4);
            w.append_block(&eb, Some(&keys), None).unwrap();
        }
        let r = w.finish_with_sync(None, false).unwrap();
        drop(r);
        let reopened = RunFileReader::open_managed(path, &mem, &pool).unwrap();
        reopened_readers.push(reopened);
        assert!(pool.stats().open_fds <= 16);
    }

    // Touch all 128 readers: live OS FDs in pool must stay strictly `<= 16`.
    for r in sealed_readers.iter().chain(reopened_readers.iter()) {
        let (eb, _) = r.read_block(0).unwrap();
        assert_eq!(eb.num_rows(), 4);
        assert!(pool.stats().open_fds <= 16);
    }
    assert!(pool.stats().evictions >= 112);

    // Merge 8 active 4-block runs (32 total block reads, well within the 16-FD pool):
    // after at most 8 initial warmups, every subsequent block read must be an LRU cache hit
    // with zero per-block reopen churn!
    let active_runs: Vec<Arc<RunFileReader>> = sealed_readers
        .iter()
        .take(4)
        .chain(reopened_readers.iter().take(4))
        .cloned()
        .collect();
    let before = pool.stats();
    let sources: Vec<MergeRunSource> = active_runs
        .iter()
        .cloned()
        .map(MergeRunSource::OnDisk)
        .collect();
    let cancelled = AtomicBool::new(false);
    let mut cursor = MergeCursor::new(
        Arc::clone(&schema),
        sources,
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        16,
        mem.reserve("f017_merge", None),
    )
    .unwrap();
    let mut total_rows = 0usize;
    while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
        total_rows += eb.num_rows();
        assert!(pool.stats().open_fds <= 16);
    }
    drop(cursor);
    let after = pool.stats();
    assert_eq!(total_rows, 8 * 16);
    let hits = after.hits - before.hits;
    let reopens = after.reopens - before.reopens;
    assert!(
        hits >= 24,
        "expected >= 24 LRU FD cache hits across 32 block reads, got {hits} (reopens={reopens})"
    );
    assert!(
        reopens <= 8,
        "expected at most 8 initial warmups (zero per-block reopen churn), got {reopens}"
    );
    assert!(after.open_fds <= 16);

    drop(active_runs);
    drop(sealed_readers);
    drop(reopened_readers);
    assert_eq!(pool.stats().open_fds, 0);
    assert_eq!(mem.used_bytes(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn f019_compact_reader_decodes_identical_bounded_blocks_for_narrow_prefix() {
    use std::sync::atomic::AtomicBool;

    use crate::exec::spill::merge::{MergeCursor, MergeMode, MergeRunSource};

    let dir = std::env::temp_dir().join(format!(
        "fdb_f019_compact_{}_{}",
        std::process::id(),
        next_run_uid()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let pool = Arc::new(RunFdPool::new(16));
    let mem = Arc::new(crate::exec::spill::MemoryManager::new(
        16 * 1024 * 1024,
        0.75,
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Int64, false),
    ]));
    let dirs = vec![SortKeyDir::asc(), SortKeyDir::asc()];

    let write_run = |path: PathBuf, compact: bool| {
        let mut opts = RunWriteOptions::sorted(dirs.clone(), true);
        opts.enable_bloom = false;
        opts.bloom_extractor =
            BloomKeyExtractor::SortPrefix(vec![(DataType::Int64, SortKeyDir::asc())]);
        let mut w = RunFileWriter::create_directory_spine_in_pool(
            path,
            Arc::clone(&pool),
            Arc::clone(&schema),
            opts,
            mem.reserve("f019_write", None),
        )
        .unwrap();
        if compact {
            w.set_compact_in_memory_fences();
        }
        // 16 groups × 2 blocks per group = 32 blocks total.
        for g in 0..16i64 {
            for half in 0..2i64 {
                let gs = Int64Array::from(vec![g; 8]);
                let vs = Int64Array::from((0..8i64).map(|j| half * 8 + j).collect::<Vec<_>>());
                let mut key_rows = vec![Vec::new(); 8];
                encode_sort_key_column(&gs, true, false, &mut key_rows).unwrap();
                encode_sort_key_column(&vs, true, false, &mut key_rows).unwrap();
                let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
                let rb =
                    RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(gs), Arc::new(vs)])
                        .unwrap();
                let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 8])).unwrap();
                w.append_block(&eb, Some(&keys), None).unwrap();
            }
        }
        w.finish_with_sync(None, false).unwrap()
    };

    let regular = write_run(dir.join("regular.spine"), false);
    let compact = write_run(dir.join("compact.spine"), true);
    let reopened = RunFileReader::open_managed(dir.join("compact.spine"), &mem, &pool).unwrap();
    assert_eq!(regular.block_count(), 32);
    assert_eq!(compact.block_count(), 32);
    assert_eq!(reopened.block_count(), 32);

    let mut target_prefix = vec![Vec::new()];
    encode_sort_key_column(
        &Int64Array::from(vec![7i64]),
        true,
        false,
        &mut target_prefix,
    )
    .unwrap();
    let prefix = &target_prefix[0];

    let probe_reader = |reader: &Arc<RunFileReader>| -> (Vec<i64>, u64) {
        let before = reader.blocks_decoded();
        let cancelled = AtomicBool::new(false);
        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::OnDisk(Arc::clone(reader))],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            64,
            mem.reserve("f019_probe", None),
        )
        .unwrap();
        cursor.seek_prefix(prefix).unwrap();
        let mut vals = Vec::new();
        while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
            let col = eb
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for r in 0..eb.num_rows() {
                vals.push(col.value(r));
            }
        }
        (vals, reader.blocks_decoded() - before)
    };

    let (reg_vals, reg_blocks) = probe_reader(&regular);
    let (cmp_vals, cmp_blocks) = probe_reader(&compact);
    let (reo_vals, reo_blocks) = probe_reader(&reopened);

    let expected: Vec<i64> = (0..16).collect();
    assert_eq!(reg_vals, expected);
    assert_eq!(cmp_vals, expected);
    assert_eq!(reo_vals, expected);
    assert_eq!(reg_blocks, cmp_blocks);
    assert_eq!(reg_blocks, reo_blocks);
    assert!(
        cmp_blocks <= 3,
        "narrow prefix probe decoded {cmp_blocks} blocks out of 32 (expected <= 3)"
    );

    drop((regular, compact, reopened));
    assert_eq!(mem.used_bytes(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn f025_directory_spine_atomic_staging_cleanup_and_writer_poisoning() {
    let dir = std::env::temp_dir().join(format!(
        "fdb_f025_staging_{}_{}",
        std::process::id(),
        next_run_uid()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let pool = Arc::new(RunFdPool::new(16));
    let mem = Arc::new(crate::exec::spill::MemoryManager::new(128 * 1024, 0.75));
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("pad", ArrowDataType::Utf8View, false),
    ]));
    let make_block = |base: i64, pad_len: usize| {
        let pad = "X".repeat(pad_len);
        let ks = Int64Array::from((base..base + 4).collect::<Vec<_>>());
        let mut vb = StringViewBuilder::new();
        for _ in 0..4 {
            vb.append_value(&pad);
        }
        let mut key_rows = vec![Vec::new(); 4];
        encode_sort_key_column(&ks, true, false, &mut key_rows).unwrap();
        let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(ks), Arc::new(vb.finish())],
        )
        .unwrap();
        let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 4])).unwrap();
        (eb, keys)
    };

    // 1. Mid-write admission error must remove `<path>.tmp` on Drop and leave zero `.spine` files.
    let path1 = dir.join("run_1.spine");
    let tmp1 = staging_tmp_path(&path1);
    {
        let mut opts = RunWriteOptions::sorted(vec![SortKeyDir::asc()], true);
        opts.enable_bloom = false;
        let mut w = RunFileWriter::create_directory_spine_in_pool(
            path1.clone(),
            Arc::clone(&pool),
            Arc::clone(&schema),
            opts,
            mem.reserve("f025_adm", None),
        )
        .unwrap();
        let (eb1, k1) = make_block(0, 64);
        w.append_block(&eb1, Some(&k1), None).unwrap();
        assert!(tmp1.exists());
        assert!(!path1.exists());

        // Exhaust nearly all memory so the next append hits `MemoryLimitExceeded`.
        let mut hold = mem.reserve("f025_hold", None);
        hold.try_grow(mem.available_bytes().saturating_sub(64))
            .unwrap();
        let (eb2, k2) = make_block(10, 4096);
        assert!(matches!(
            w.append_block(&eb2, Some(&k2), None),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        drop(hold);
    }
    let entries_after_adm: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert!(
        entries_after_adm.is_empty(),
        "expected zero leftover .tmp/.spine files after admission error, found {entries_after_adm:?}"
    );

    // 2. Mid-write I/O error poisons writer so further appends and `finish` fail closed and
    //    no partial `.spine` or `.tmp` remains.
    let path2 = dir.join("run_2.spine");
    let tmp2 = staging_tmp_path(&path2);
    {
        let mut opts = RunWriteOptions::sorted(vec![SortKeyDir::asc()], true);
        opts.enable_bloom = false;
        let mut w = RunFileWriter::create_directory_spine_in_pool(
            path2.clone(),
            Arc::clone(&pool),
            Arc::clone(&schema),
            opts,
            mem.reserve("f025_io", None),
        )
        .unwrap();
        let (eb1, k1) = make_block(0, 64);
        w.append_block(&eb1, Some(&k1), None).unwrap();
        assert!(tmp2.exists());

        // Inject I/O error by removing the staging file before the next managed reopen/write.
        std::fs::remove_file(&tmp2).unwrap();
        let (eb2, k2) = make_block(10, 64);
        assert!(matches!(
            w.append_block(&eb2, Some(&k2), None),
            Err(Error::Io(_))
        ));
        // Recreate a decoy file at `tmp2` — writer MUST remain poisoned and fail closed!
        std::fs::write(&tmp2, b"decoy").unwrap();
        let (eb3, k3) = make_block(20, 64);
        assert!(w.append_block(&eb3, Some(&k3), None).is_err());
        assert!(w.finish_with_sync(None, false).is_err());
    }
    let entries_after_io: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert!(
        entries_after_io.is_empty(),
        "expected zero leftover .tmp/.spine files after poisoned I/O error, found {entries_after_io:?}"
    );

    // 3. Successful seal atomically renames `.tmp` -> `.spine` and disarms cleanup.
    let path3 = dir.join("run_3.spine");
    let mut opts = RunWriteOptions::sorted(vec![SortKeyDir::asc()], true);
    opts.enable_bloom = false;
    let mut w = RunFileWriter::create_directory_spine_in_pool(
        path3.clone(),
        Arc::clone(&pool),
        Arc::clone(&schema),
        opts,
        mem.reserve("f025_ok", None),
    )
    .unwrap();
    let (eb, k) = make_block(0, 64);
    w.append_block(&eb, Some(&k), None).unwrap();
    let reader = w.finish_with_sync(None, true).unwrap();
    assert!(path3.exists());
    assert!(!staging_tmp_path(&path3).exists());
    assert_eq!(reader.row_count(), 4);
    drop(reader);
    assert_eq!(mem.used_bytes(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reopened_spine_restores_key_weight_bound_and_open_managed_charges_memory() {
    let dir = std::env::temp_dir().join(format!(
        "fdb_reopen_meta_{}_{}",
        std::process::id(),
        next_run_uid()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let pool = Arc::new(RunFdPool::new(16));
    let mem = Arc::new(crate::exec::spill::MemoryManager::new(
        4 * 1024 * 1024,
        0.75,
    ));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        ArrowDataType::Int64,
        false,
    )]));
    let path = dir.join("run_1.spine");
    let ks = Int64Array::from(vec![10i64, 20, 30]);
    let mut key_rows = vec![Vec::new(); 3];
    encode_sort_key_column(&ks, true, false, &mut key_rows).unwrap();
    let keys = EncodedKeys::from_row_keys(&key_rows).unwrap();
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ks)]).unwrap();
    let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![10i64, 42, -7])).unwrap();

    let mut opts = RunWriteOptions::sorted(vec![SortKeyDir::asc()], true);
    opts.enable_bloom = true;
    opts.expected_rows = 3;
    let mut w = RunFileWriter::create_directory_spine_in_pool(
        path.clone(),
        Arc::clone(&pool),
        Arc::clone(&schema),
        opts,
        mem.reserve("reopen_write", None),
    )
    .unwrap();
    w.append_block(&eb, Some(&keys), None).unwrap();
    let sealed = w.finish_with_sync(None, false).unwrap();
    assert_eq!(sealed.key_weight_bound(), 42);
    assert_eq!(sealed.total_abs_weight(), 59);
    assert!(!sealed.has_split_pieces());
    drop(sealed);
    assert_eq!(mem.used_bytes(), 0);

    let reopened = RunFileReader::open_managed(path, &mem, &pool).unwrap();
    assert_eq!(reopened.key_weight_bound(), 42);
    assert!(reopened.key_weight_bound() < u128::MAX);
    assert_eq!(reopened.total_abs_weight(), 59);
    assert!(!reopened.has_split_pieces());
    assert_eq!(reopened.distinct_prefix_count(), Some(3));
    assert!(
        mem.used_bytes() > 0,
        "open_managed must admit retained index/bloom metadata into MemoryManager"
    );
    drop(reopened);
    assert_eq!(mem.used_bytes(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}
