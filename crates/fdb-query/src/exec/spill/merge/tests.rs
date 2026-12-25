use std::cell::RefCell;
use std::rc::Rc;

use arrow_array::{Int64Array, StringViewArray, UInt32Array};
use arrow_schema::{DataType as ArrowDataType, Field, Schema};

use super::*;
use crate::index::key::encode_sort_key_column;

fn make_sorted_batch(
    schema: &SchemaRef,
    ids: &[i64],
    vals: &[&str],
    weights: Option<&[i64]>,
) -> (ExecBatch, EncodedKeys) {
    let rb = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(vals.to_vec())),
        ],
    )
    .unwrap();
    let eb = match weights {
        Some(ws) => ExecBatch::with_weights(rb, Int64Array::from(ws.to_vec())).unwrap(),
        None => ExecBatch::new(rb),
    };
    let mut row_keys = vec![Vec::new(); ids.len()];
    encode_sort_key_column(eb.batch.column(0).as_ref(), true, false, &mut row_keys).unwrap();
    (eb, EncodedKeys::from_row_keys(&row_keys).unwrap())
}

fn make_sorted_run(
    mgr: &Arc<SpillManager>,
    stats: &AtomicExecutionStats,
    schema: &SchemaRef,
    ids: &[i64],
    vals: &[&str],
    weights: Option<&[i64]>,
) -> Arc<RunFileReader> {
    let (eb, keys) = make_sorted_batch(schema, ids, vals, weights);
    let opts = RunWriteOptions::sorted(
        vec![SortKeyDir {
            asc: true,
            nulls_first: false,
        }],
        weights.is_some(),
    );
    let mut w = RunFileWriter::create_spill(mgr, 1, Arc::clone(schema), opts, stats).unwrap();
    w.append_block(&eb, Some(&keys), Some(stats)).unwrap();
    w.finish(Some(stats)).unwrap()
}

/// A1.3.4 matrix: merge every pair of input kinds, and all seven together, as a raw sort
/// that carries signed weights. The kinds are fresh, charged, pinned, sparse (a slice whose
/// views address a larger buffer), foreign (charged to another manager), shared (an owner
/// kept by the cursor) and on-disk. With every byte claimed the first output is refused;
/// after that, before each output a competitor claims every byte except the cursor's
/// admitted headroom. Output order, payloads and signed weights are exact, every output is
/// charged to the query's manager while the foreign charge is untouched, and memory and
/// files return to zero.
#[test]
fn merge_input_kind_cross_product_is_exact_under_a_competitor() {
    #[derive(Clone, Copy, Debug)]
    enum Kind {
        Fresh,
        Charged,
        Pinned,
        Sparse,
        Foreign,
        Shared,
        Disk,
    }
    const KINDS: [Kind; 7] = [
        Kind::Fresh,
        Kind::Charged,
        Kind::Pinned,
        Kind::Sparse,
        Kind::Foreign,
        Kind::Shared,
        Kind::Disk,
    ];
    const ROWS: i64 = 6;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let value = |id: i64| format!("{id:04}{}", "v".repeat(200));
    let weight = |id: i64| if id % 2 == 0 { id + 1 } else { -(id + 1) };
    let mut combos: Vec<Vec<Kind>> = Vec::new();
    for (i, a) in KINDS.iter().enumerate() {
        for b in &KINDS[i..] {
            combos.push(vec![*a, *b]);
        }
    }
    combos.push(KINDS.to_vec());
    let mut merges = 0;
    // `next_raw_batch_headroom` describes raw output only. Z-set consolidation of disk
    // runs is funded by `reduce_sorted_runs` and covered by its own tests.
    for mode in [MergeMode::RawSort] {
        for kinds in &combos {
            let spill = Arc::new(SpillManager::ephemeral());
            let memory = Arc::new(MemoryManager::new(256 * 1024, 0.75));
            let foreign = Arc::new(MemoryManager::new(1024 * 1024, 0.75));
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let runs = kinds.len() as i64;
            let mut reservation = memory.reserve("test_merge", None);
            let mut sources = Vec::new();
            for (run, kind) in kinds.iter().enumerate() {
                // Keys interleave across every run.
                let ids: Vec<i64> = (0..ROWS).map(|row| row * runs + run as i64).collect();
                let values: Vec<String> = ids.iter().map(|&id| value(id)).collect();
                let vals: Vec<&str> = values.iter().map(String::as_str).collect();
                let weights: Vec<i64> = ids.iter().map(|&id| weight(id)).collect();
                let (batch, keys) = make_sorted_batch(&schema, &ids, &vals, Some(&weights));
                let charge = |mgr: &Arc<MemoryManager>, batch: &ExecBatch| {
                    let mut res = mgr.reserve("test_input", None);
                    res.try_grow(exec_batch_memory_bytes(batch)).unwrap();
                    res
                };
                reservation.try_grow(keys.memory_bytes()).unwrap();
                sources.push(match kind {
                    Kind::Fresh => {
                        reservation
                            .try_grow(exec_batch_memory_bytes(&batch))
                            .unwrap();
                        MergeRunSource::InMemory { batch, keys }
                    }
                    Kind::Charged => {
                        let res = charge(&memory, &batch);
                        MergeRunSource::InMemory {
                            batch: batch.attach_reservation(res),
                            keys,
                        }
                    }
                    Kind::Pinned => {
                        let res = Arc::new(charge(&memory, &batch));
                        MergeRunSource::InMemory {
                            batch: batch.into_pinned_external(res),
                            keys,
                        }
                    }
                    Kind::Sparse => {
                        // The same sorted rows followed by wide rows the slice cuts off.
                        let mut wide_ids = ids.clone();
                        wide_ids.extend((0..12).map(|extra| 1_000_000 + extra));
                        let mut wide_values = values.clone();
                        wide_values.extend((0..12).map(|_| "w".repeat(2_000)));
                        let wide_vals: Vec<&str> = wide_values.iter().map(String::as_str).collect();
                        let mut wide_weights = weights.clone();
                        wide_weights.extend(std::iter::repeat_n(1, 12));
                        let (wide, _) =
                            make_sorted_batch(&schema, &wide_ids, &wide_vals, Some(&wide_weights));
                        let res = charge(&memory, &wide);
                        let sliced = wide.attach_reservation(res).slice(0, ROWS as usize);
                        MergeRunSource::InMemory {
                            batch: sliced,
                            keys,
                        }
                    }
                    Kind::Foreign => {
                        let res = charge(&foreign, &batch);
                        MergeRunSource::InMemory {
                            batch: batch.attach_reservation(res),
                            keys,
                        }
                    }
                    Kind::Shared => {
                        let owner = Arc::new(charge(&memory, &batch));
                        MergeRunSource::InMemoryShared {
                            batch,
                            keys: Arc::new(keys),
                            owner,
                        }
                    }
                    Kind::Disk => {
                        reservation.shrink(keys.memory_bytes());
                        MergeRunSource::OnDisk(make_sorted_run(
                            &spill,
                            &stats,
                            &schema,
                            &ids,
                            &vals,
                            Some(&weights),
                        ))
                    }
                });
            }
            let foreign_charge = foreign.used_bytes();
            let mut cursor =
                MergeCursor::new(Arc::clone(&schema), sources, mode, 4, reservation).unwrap();
            let mut competing = memory.reserve("test_competing", None);
            // With every byte claimed the first output is refused, and the retry below
            // still produces every row exactly once.
            competing.try_grow(memory.available_bytes()).unwrap();
            assert!(memory.reserve("one_more_byte", None).try_grow(1).is_err());
            assert!(
                matches!(
                    cursor.next_payload_batch(&cancelled),
                    Err(Error::MemoryLimitExceeded { .. })
                ),
                "{kinds:?}"
            );
            let mut actual = Vec::new();
            loop {
                competing.release_all();
                let headroom = cursor.next_raw_batch_headroom().unwrap();
                competing
                    .try_grow(memory.available_bytes().saturating_sub(headroom))
                    .unwrap();
                assert_eq!(memory.available_bytes(), headroom, "{kinds:?}");
                let next = cursor.next_payload_batch(&cancelled);
                let Some(batch) = next.unwrap_or_else(|error| {
                    panic!("{kinds:?} after {} rows: {error}", actual.len())
                }) else {
                    break;
                };
                assert!(batch.is_charged_or_pinned(), "{mode:?} {kinds:?}");
                assert_eq!(foreign.used_bytes(), foreign_charge, "{kinds:?}");
                batch.append_rows(&mut actual).unwrap();
                let weights = batch.weights.as_ref().expect("weights are preserved");
                let start = actual.len() - batch.num_rows();
                for (offset, row) in actual[start..].iter_mut().enumerate() {
                    row.push(Value::Int64(weights.value(offset)));
                }
            }
            let expected: Vec<Vec<Value>> = (0..ROWS * runs)
                .map(|id| {
                    vec![
                        Value::Int64(id),
                        Value::VarChar(value(id)),
                        Value::Int64(weight(id)),
                    ]
                })
                .collect();
            assert!(actual == expected, "{mode:?} {kinds:?}");
            drop((cursor, competing));
            assert_eq!(memory.used_bytes(), 0, "{mode:?} {kinds:?}");
            assert_eq!(foreign.used_bytes(), 0, "{mode:?} {kinds:?}");
            assert_eq!(spill.active_file_count(), 0, "{mode:?} {kinds:?}");
            merges += 1;
        }
    }
    assert_eq!(merges, 28 + 1);
}

#[test]
fn merge_refuses_a_disk_block_under_competing_reservation() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(8 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let payload = "x".repeat(1024);
    let reader = make_sorted_run(
        &spill,
        &stats,
        &schema,
        &[1, 2],
        &[&payload, &payload],
        None,
    );
    let mut competing = mem.reserve("test_competing", None);
    competing.try_grow(6 * 1024).unwrap();
    assert!(matches!(
        MergeCursor::new(
            schema,
            vec![MergeRunSource::OnDisk(reader)],
            MergeMode::RawSort,
            16,
            mem.reserve("test_merge", None),
        ),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    assert_eq!(spill.active_file_count(), 0);
    assert_eq!(mem.used_bytes(), 6 * 1024);
}

#[test]
fn raw_merge_releases_an_exhausted_block_before_loading_its_replacement() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        Arc::clone(&schema),
        RunWriteOptions::sorted(
            vec![SortKeyDir {
                asc: true,
                nulls_first: false,
            }],
            false,
        ),
        &stats,
        memory.reserve("test_index", None),
    )
    .unwrap();
    for ids in [[1, 2], [3, 4]] {
        let (batch, keys) = make_sorted_batch(&schema, &ids, &["a", "b"], None);
        writer
            .append_block(&batch, Some(&keys), Some(&stats))
            .unwrap();
    }
    let mut cursor = MergeCursor::new(
        schema,
        vec![MergeRunSource::OnDisk(writer.finish(Some(&stats)).unwrap())],
        MergeMode::RawSort,
        16,
        memory.reserve("test_merge", None),
    )
    .unwrap();
    for values in [[1, 2], [3, 4]] {
        let (batch, _) = cursor.next_batch(&cancelled).unwrap().unwrap();
        let actual = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(actual.values().as_ref(), values.as_slice());
        assert!(cursor.runs[0].current_batch.is_none());
        assert_eq!(cursor.pending_run, Some(0));
    }
    assert!(cursor.next_batch(&cancelled).unwrap().is_none());
    drop(cursor);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}

/// Probe 2(d)(i): paused before the raw gather, the source blocks are still charged; dropping
/// the cursor while paused-then-resumed output is held returns memory and files to baseline.
#[test]
fn raw_merge_paused_before_gather_keeps_source_blocks_charged() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(256 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let long = "v".repeat(256);
    let mut readers = Vec::new();
    for ids in [[1, 3], [2, 4]] {
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(
                vec![SortKeyDir {
                    asc: true,
                    nulls_first: false,
                }],
                false,
            ),
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        let (batch, keys) = make_sorted_batch(&schema, &ids, &[long.as_str(), long.as_str()], None);
        writer
            .append_block(&batch, Some(&keys), Some(&stats))
            .unwrap();
        readers.push(MergeRunSource::OnDisk(writer.finish(Some(&stats)).unwrap()));
    }
    let mut cursor = MergeCursor::new(
        schema,
        readers,
        MergeMode::RawSort,
        16,
        memory.reserve("test_merge", None),
    )
    .unwrap();
    let paused_used = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (hook_memory, hook_used) = (Arc::clone(&memory), Arc::clone(&paused_used));
    cursor.set_test_before_raw_gather_hook(Box::new(move || {
        hook_used.fetch_max(
            hook_memory.used_bytes(),
            std::sync::atomic::Ordering::SeqCst,
        );
    }));
    let (first, _) = cursor.next_batch(&cancelled).unwrap().unwrap();
    // Both decoded source blocks (each holding two 256-byte strings) were charged at the pause.
    assert!(paused_used.load(std::sync::atomic::Ordering::SeqCst) >= 4 * 256);
    assert!(first.is_charged_or_pinned());
    drop(cursor);
    assert!(memory.used_bytes() > 0, "held output keeps its charge");
    drop(first);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}

#[test]
fn raw_merge_emits_a_batch_when_only_its_admitted_headroom_is_free() {
    let memory = Arc::new(MemoryManager::new(32 * 1024, 0.75));
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(
        (0..6)
            .map(|column| Field::new(format!("c{column}"), ArrowDataType::Int64, false))
            .collect::<Vec<_>>(),
    ));
    let batch = ExecBatch::new(
        RecordBatch::try_new(
            Arc::clone(&schema),
            (0..6)
                .map(|_| Arc::new(Int64Array::from(vec![1, 2, 3])) as _)
                .collect(),
        )
        .unwrap(),
    );
    let keys = EncodedKeys::from_row_keys(&[vec![1], vec![2], vec![3]]).unwrap();
    let mut reservation = memory.reserve("test_merge", None);
    reservation
        .try_grow(exec_batch_memory_bytes(&batch) + keys.memory_bytes())
        .unwrap();
    let mut cursor = MergeCursor::new(
        schema,
        vec![MergeRunSource::InMemory { batch, keys }],
        MergeMode::RawSort,
        3,
        reservation,
    )
    .unwrap();
    let mut competing = memory.reserve("test_competing", None);
    competing
        .try_grow(memory.available_bytes() - cursor.next_raw_batch_headroom().unwrap())
        .unwrap();
    for expected in [1, 2, 3] {
        let batch = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
        let values = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values().as_ref(), &[expected]);
    }
    assert!(cursor.next_payload_batch(&cancelled).unwrap().is_none());
    drop(competing);
    drop(cursor);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn raw_merge_admits_a_pending_block_and_its_first_output_row() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let payload = "x".repeat(4096);
    for loaded_run_wins in [false, true] {
        let mut writer = RunFileWriter::create_spill(
            &spill,
            1,
            Arc::clone(&schema),
            RunWriteOptions::sorted(
                vec![SortKeyDir {
                    asc: true,
                    nulls_first: false,
                }],
                false,
            ),
            &stats,
        )
        .unwrap();
        let replacement = if loaded_run_wins {
            (3, "third")
        } else {
            (2, payload.as_str())
        };
        for (id, value) in [(1, "first"), replacement] {
            let (batch, keys) = make_sorted_batch(&schema, &[id], &[value], None);
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
        }
        let mut sources = vec![MergeRunSource::OnDisk(writer.finish(Some(&stats)).unwrap())];
        if loaded_run_wins {
            sources.push(MergeRunSource::OnDisk(make_sorted_run(
                &spill,
                &stats,
                &schema,
                &[2],
                &[&payload],
                None,
            )));
        }
        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            sources,
            MergeMode::RawSort,
            16,
            memory.reserve("test_merge", None),
        )
        .unwrap();
        let first = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
        assert_eq!(first.num_rows(), 1);
        assert_eq!(cursor.pending_run, Some(0));

        let mut competing = memory.reserve("test_competing", None);
        competing
            .try_grow(memory.available_bytes() - cursor.next_raw_batch_headroom().unwrap())
            .unwrap();
        let second = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
        let values = second
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(values.len(), 1);
        assert_eq!(values.value(0), payload);
        drop(competing);
        if loaded_run_wins {
            let third = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
            assert_eq!(third.num_rows(), 1);
        }
        assert!(cursor.next_payload_batch(&cancelled).unwrap().is_none());
    }
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}

#[test]
fn merge_cursor_raw_sort_and_seek() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));

    let r1 = make_sorted_run(&mgr, &stats, &schema, &[1, 4, 7], &["a", "d", "g"], None);
    let r2 = make_sorted_run(&mgr, &stats, &schema, &[2, 4, 9], &["b", "d2", "i"], None);
    let r3 = make_sorted_run(&mgr, &stats, &schema, &[3, 5], &["c", "e"], None);

    let mut cursor = MergeCursor::new(
        Arc::clone(&schema),
        vec![
            MergeRunSource::OnDisk(Arc::clone(&r1)),
            MergeRunSource::OnDisk(Arc::clone(&r2)),
            MergeRunSource::OnDisk(Arc::clone(&r3)),
        ],
        MergeMode::RawSort,
        3,
        mem.reserve("test", None),
    )
    .unwrap();

    let mut got = Vec::new();
    while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
        let ks = eb
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vs = eb
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        for i in 0..eb.num_rows() {
            got.push((ks.value(i), vs.value(i).to_string()));
        }
    }
    assert_eq!(
        got,
        vec![
            (1, "a".into()),
            (2, "b".into()),
            (3, "c".into()),
            (4, "d".into()),
            (4, "d2".into()),
            (5, "e".into()),
            (7, "g".into()),
            (9, "i".into()),
        ]
    );

    // Test seek(>= 5).
    let mut target_key = vec![Vec::new(); 1];
    encode_sort_key_column(&Int64Array::from(vec![5i64]), true, false, &mut target_key).unwrap();
    cursor.seek(&target_key[0]).unwrap();
    let mut after_seek = Vec::new();
    while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
        let ks = eb
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..eb.num_rows() {
            after_seek.push(ks.value(i));
        }
    }
    assert_eq!(after_seek, vec![5, 7, 9]);
}

#[test]
fn merge_cursor_rewinds_mixed_sources_after_exhaustion_and_seek_past_end() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let disk = make_sorted_run(
        &mgr,
        &stats,
        &schema,
        &[2, 3, 6],
        &["disk", "shared", "disk"],
        Some(&[4, 5, 6]),
    );
    let mut target_keys = vec![Vec::new(); 3];
    encode_sort_key_column(
        &Int64Array::from(vec![1, 3, 7]),
        true,
        false,
        &mut target_keys,
    )
    .unwrap();
    let raw_rows = [
        (1, "ram", 1),
        (2, "disk", 4),
        (3, "shared", 2),
        (3, "shared", 5),
        (5, "ram", 3),
        (6, "disk", 6),
    ];
    let consolidated_rows = [
        (1, "ram", 1),
        (2, "disk", 4),
        (3, "shared", 7),
        (5, "ram", 3),
        (6, "disk", 6),
    ];
    let drain = |cursor: &mut MergeCursor| {
        let mut rows = Vec::new();
        while let Some((batch, _)) = cursor.next_batch(&cancelled).unwrap() {
            let keys = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let values = batch
                .batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let weights = batch.weights_slice().unwrap();
            rows.extend(
                weights
                    .iter()
                    .enumerate()
                    .map(|(i, &weight)| (keys.value(i), values.value(i).to_owned(), weight)),
            );
        }
        rows
    };

    for (mode, rows) in [
        (MergeMode::RawSort, raw_rows.as_slice()),
        (MergeMode::ZSetConsolidate, consolidated_rows.as_slice()),
    ] {
        let expected: Vec<_> = rows
            .iter()
            .map(|&(key, value, weight)| (key, value.to_owned(), weight))
            .collect();
        let (batch, keys) = make_sorted_batch(
            &schema,
            &[1, 3, 5],
            &["ram", "shared", "ram"],
            Some(&[1, 2, 3]),
        );
        let ram_bytes = exec_batch_memory_bytes(&batch) + keys.memory_bytes();
        let mut reservation = mem.reserve("test_rewind", None);
        reservation.try_grow(ram_bytes).unwrap();
        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            vec![
                MergeRunSource::InMemory { batch, keys },
                MergeRunSource::OnDisk(Arc::clone(&disk)),
            ],
            mode,
            2,
            reservation,
        )
        .unwrap();

        let retained_bytes = ram_bytes + MergeCursor::run_overhead_bytes(2);
        cursor.seek(&target_keys[2]).unwrap();
        assert!(cursor.next_batch(&cancelled).unwrap().is_none());
        assert_eq!(mem.used_bytes(), retained_bytes);

        cursor.seek(&target_keys[0]).unwrap();
        assert_eq!(drain(&mut cursor), expected);
        assert_eq!(mem.used_bytes(), retained_bytes);

        cursor.seek(&target_keys[1]).unwrap();
        assert_eq!(drain(&mut cursor), expected[2..]);
        assert_eq!(mem.used_bytes(), retained_bytes);

        drop(cursor);
        assert_eq!(mem.used_bytes(), 0);
    }
}

#[test]
fn merge_cursor_zset_consolidate_cancels_zero_weights() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));

    let r1 = make_sorted_run(
        &mgr,
        &stats,
        &schema,
        &[1, 2, 3],
        &["a", "b", "c"],
        Some(&[1, 2, 1]),
    );
    let r2 = make_sorted_run(
        &mgr,
        &stats,
        &schema,
        &[1, 2, 3],
        &["a", "b", "x"],
        Some(&[-1, 3, -1]),
    );

    let mut cursor = MergeCursor::new(
        Arc::clone(&schema),
        vec![MergeRunSource::OnDisk(r1), MergeRunSource::OnDisk(r2)],
        MergeMode::ZSetConsolidate,
        16,
        mem.reserve("test_zset", None),
    )
    .unwrap();

    let mut got = Vec::new();
    while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
        let ks = eb
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vs = eb
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let ws = eb.weights_slice().unwrap();
        for (i, &w) in ws.iter().enumerate().take(eb.num_rows()) {
            got.push((ks.value(i), vs.value(i).to_string(), w));
        }
    }
    // (1, "a") cancelled (1 + -1 = 0); (2, "b") summed to 5; (3, "c") and (3, "x") kept separately.
    assert_eq!(
        got,
        vec![(2, "b".into(), 5), (3, "c".into(), 1), (3, "x".into(), -1),]
    );
}

#[test]
fn zset_merge_bounds_batches_with_distinct_payloads_under_one_key() {
    let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let (batch, keys) = make_sorted_batch(
        &schema,
        &[0; 7],
        &[
            "third", "second", "cancel", "first", "second", "cancel", "fourth",
        ],
        Some(&[3, -2, 1, 2, -3, -1, 4]),
    );
    let mut reservation = memory.reserve("test_zset", None);
    reservation
        .try_grow(exec_batch_memory_bytes(&batch) + keys.memory_bytes())
        .unwrap();
    let mut cursor = MergeCursor::new(
        schema,
        vec![MergeRunSource::InMemory { batch, keys }],
        MergeMode::ZSetConsolidate,
        2,
        reservation,
    )
    .unwrap();

    let read = |cursor: &mut MergeCursor| {
        let (batch, keys) = cursor.next_batch(&cancelled).unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(keys.len(), 2);
        assert_eq!(keys.key_at(0), keys.key_at(1));
        let values = batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let weights = batch.weights_slice().unwrap();
        [0, 1].map(|i| (values.value(i).to_owned(), weights[i]))
    };

    assert_eq!(
        read(&mut cursor),
        [("third".into(), 3), ("second".into(), -5)]
    );
    cursor.seek(&[]).unwrap();
    assert_eq!(
        read(&mut cursor),
        [("third".into(), 3), ("second".into(), -5)]
    );
    assert_eq!(
        read(&mut cursor),
        [("first".into(), 2), ("fourth".into(), 4)]
    );
    assert!(cursor.next_batch(&cancelled).unwrap().is_none());
    drop(cursor);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn zset_merge_releases_disk_blocks_from_canceled_groups() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(96 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        Arc::clone(&schema),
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
    let value = "x".repeat(2048);
    for key in 0..96 {
        let (batch, keys) =
            make_sorted_batch(&schema, &[key; 2], &[value.as_str(); 2], Some(&[1, -1]));
        writer
            .append_block(&batch, Some(&keys), Some(&stats))
            .unwrap();
    }
    let reader = writer.finish(Some(&stats)).unwrap();
    let index_bytes = memory.used_bytes();
    let mut cursor = MergeCursor::new(
        schema,
        vec![MergeRunSource::OnDisk(reader)],
        MergeMode::ZSetConsolidate,
        8,
        memory.reserve("test_zset", None),
    )
    .unwrap();
    assert!(
        cursor
            .next_batch(&AtomicBool::new(false))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        memory.used_bytes(),
        index_bytes + MergeCursor::run_overhead_bytes(1)
    );
    drop(cursor);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}

#[test]
fn zset_merge_replays_a_hot_disk_key_under_the_cap_in_first_seen_order() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(96 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        Arc::clone(&schema),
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
    let values: Vec<String> = (0..128)
        .rev()
        .map(|i| format!("{i:03}-{}", "x".repeat(512)))
        .collect();
    for repeat in [false, true] {
        for block in (0..values.len()).step_by(8) {
            let rows = std::array::from_fn::<_, 8, _>(|i| {
                let idx = block + i;
                if repeat { values.len() - 1 - idx } else { idx }
            });
            let payloads = rows.map(|idx| values[idx].as_str());
            let weights = rows.map(|idx| if repeat { [-2, -5, 1][idx % 3] } else { 2 });
            let (batch, keys) = make_sorted_batch(&schema, &[0; 8], &payloads, Some(&weights));
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
        }
    }
    let (after, after_key) = make_sorted_batch(&schema, &[1], &["after"], Some(&[7]));
    writer
        .append_block(&after, Some(&after_key), Some(&stats))
        .unwrap();
    let mut cursor = MergeCursor::new(
        schema,
        vec![MergeRunSource::OnDisk(writer.finish(Some(&stats)).unwrap())],
        MergeMode::ZSetConsolidate,
        3,
        memory.reserve("test_zset", None),
    )
    .unwrap();
    let hot_key = cursor.runs[cursor.heap.peek().unwrap()]
        .current_key()
        .to_vec();
    let mut actual = Vec::new();
    let mut saw_replay = false;
    while let Some((batch, keys)) = cursor.next_batch(&cancelled).unwrap() {
        assert!(batch.num_rows() <= 3);
        assert_eq!(batch.num_rows(), keys.len());
        saw_replay |= cursor
            .zset_group
            .as_ref()
            .is_some_and(|group| group.next_window_start.is_some());
        let values = batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let weights = batch.weights_slice().unwrap();
        for (i, &weight) in weights.iter().enumerate() {
            let value = values.value(i);
            let expected_key = if value == "after" {
                after_key.key_at(0)
            } else {
                hot_key.as_slice()
            };
            assert_eq!(keys.key_at(i), expected_key);
            actual.push((value.to_owned(), weight));
        }
    }
    let mut expected: Vec<_> = values
        .into_iter()
        .enumerate()
        .filter_map(|(i, value)| {
            let weight = [0, -3, 3][i % 3];
            (weight != 0).then_some((value, weight))
        })
        .collect();
    expected.push(("after".to_owned(), 7));
    assert!(saw_replay);
    assert_eq!(actual, expected);
    assert!(cursor.zset_group.is_none());

    cursor.seek(&hot_key).unwrap();
    assert!(cursor.next_batch(&cancelled).unwrap().is_some());
    assert!(
        cursor
            .zset_group
            .as_ref()
            .unwrap()
            .next_window_start
            .is_some()
    );
    cursor.seek(after_key.key_at(0)).unwrap();
    let (batch, keys) = cursor.next_batch(&cancelled).unwrap().unwrap();
    assert_eq!(batch.weights_slice().unwrap(), &[7]);
    assert_eq!(keys, after_key);
    drop(batch);
    assert!(keys.reserved_bytes() > 0);
    drop(keys);
    assert!(cursor.next_batch(&cancelled).unwrap().is_none());

    cursor.seek(&[]).unwrap();
    let (output, _) = cursor.next_batch(&cancelled).unwrap().unwrap();
    assert!(cursor.zset_group.is_some());
    // An early drop retires the disk source and pending window, while the returned
    // batch remains charged for as long as its buffers are owned by the consumer.
    drop(cursor);
    assert_eq!(spill.active_file_count(), 0);
    assert!(memory.used_bytes() > 0);
    drop(output);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn zset_merge_checks_cancellation_while_consuming_one_key() {
    let memory = Arc::new(MemoryManager::new(128 * 1024, 0.75));
    let spill = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let reader = make_sorted_run(&spill, &stats, &schema, &[0; 256], &["same"; 256], None);
    let mut cursor = MergeCursor::new(
        schema,
        vec![MergeRunSource::OnDisk(reader)],
        MergeMode::ZSetConsolidate,
        3,
        memory.reserve("test_zset", None),
    )
    .unwrap();
    // Inject cancellation at a poll after scanning started, without a timing race.
    let mut polls = 0;
    assert!(matches!(
        cursor.next_batch_consolidate_keyed(|| {
            polls += 1;
            if polls == 64 {
                Err(Error::Cancelled)
            } else {
                Ok(())
            }
        }),
        Err(Error::Cancelled)
    ));
    assert!(cursor.zset_group.is_none());
    assert!(cursor.heap.is_empty());
    assert!(cursor.pending_run.is_none());
    assert_eq!(memory.used_bytes(), MergeCursor::run_overhead_bytes(1));
    cursor.seek(&[]).unwrap();
    let (batch, _) = cursor.next_batch(&AtomicBool::new(false)).unwrap().unwrap();
    assert_eq!(batch.weights_slice().unwrap(), &[256]);
}

#[test]
fn zset_merge_accumulates_in_i128_and_narrows_at_final_emission() {
    let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let build_runs = |weight_sets: &[&[i64]], reservation: &mut MemoryReservation| {
        weight_sets
            .iter()
            .map(|weights| {
                let (batch, keys) = make_sorted_batch(
                    &schema,
                    &[0; 2][..weights.len()],
                    &["same"; 2][..weights.len()],
                    Some(weights),
                );
                reservation
                    .try_grow(exec_batch_memory_bytes(&batch) + keys.memory_bytes())
                    .unwrap();
                MergeRunSource::InMemory { batch, keys }
            })
            .collect::<Vec<_>>()
    };

    // Order-independent exact i128 consolidation: `i64::MAX + 1 - 1 = i64::MAX` succeeds!
    let mut res_ok = memory.reserve("test_zset_ok", None);
    let runs_ok = build_runs(&[&[i64::MAX], &[1, -1]], &mut res_ok);
    let mut cursor_ok = MergeCursor::new(
        Arc::clone(&schema),
        runs_ok,
        MergeMode::ZSetConsolidate,
        1,
        res_ok,
    )
    .unwrap();
    let (eb, _) = cursor_ok
        .next_batch(&AtomicBool::new(false))
        .unwrap()
        .unwrap();
    assert_eq!(eb.weights_slice().unwrap(), &[i64::MAX]);
    drop(eb);
    assert!(
        cursor_ok
            .next_batch(&AtomicBool::new(false))
            .unwrap()
            .is_none()
    );
    drop(cursor_ok);

    // True overflow (`i64::MAX + 1`) still fails cleanly at final emission.
    let mut res_err = memory.reserve("test_zset_err", None);
    let runs_err = build_runs(&[&[i64::MAX], &[1]], &mut res_err);
    let mut cursor_err =
        MergeCursor::new(schema, runs_err, MergeMode::ZSetConsolidate, 1, res_err).unwrap();
    assert!(
        matches!(cursor_err.next_batch(&AtomicBool::new(false)), Err(Error::SqlExec(message)) if message.contains("Z-set weight overflow"))
    );
    assert!(cursor_err.zset_group.is_none());
}

#[test]
fn zset_merge_passes_through_singletons_without_payload_encoding() {
    let memory = Arc::new(MemoryManager::new(64 * 1024, 0.75));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        ArrowDataType::UInt32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(UInt32Array::from(vec![10, 20, 30]))],
    )
    .unwrap();
    let batch = ExecBatch::with_weights(batch, Int64Array::from(vec![1, 0, -2])).unwrap();
    let cursor_for = |bytes: [Vec<u8>; 3]| {
        let keys = EncodedKeys::from_row_keys(&bytes).unwrap();
        let mut reservation = memory.reserve("test_zset", None);
        reservation
            .try_grow(exec_batch_memory_bytes(&batch) + keys.memory_bytes())
            .unwrap();
        MergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::InMemory {
                batch: batch.clone(),
                keys,
            }],
            MergeMode::ZSetConsolidate,
            16,
            reservation,
        )
        .unwrap()
    };

    let cancelled = AtomicBool::new(false);
    let mut singletons = cursor_for([vec![1], vec![2], vec![3]]);
    let (output, keys) = singletons.next_batch(&cancelled).unwrap().unwrap();
    assert_eq!(keys.bytes, [1, 3]);
    assert_eq!(output.weights_slice().unwrap(), &[1, -2]);
    let values = output
        .batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    assert_eq!(values.values().as_ref(), &[10, 30]);
    assert!(singletons.next_batch(&cancelled).unwrap().is_none());

    let mut repeated_key = cursor_for([vec![1], vec![1], vec![3]]);
    assert!(matches!(
        repeated_key.next_batch(&cancelled),
        Err(Error::Unsupported(message)) if message.contains("UInt32")
    ));
}

#[test]
fn raw_merge_keeps_two_heads_and_each_refill_funded_under_a_competitor() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(128 * 1024, 1.0));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let width = "x".repeat(4096);
    for funded in [false, true] {
        let readers: Vec<_> = (0..2)
            .map(|parity| {
                let mut writer = RunFileWriter::create_budgeted_spill(
                    &spill,
                    1,
                    Arc::clone(&schema),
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
                for id in (parity..8).step_by(2) {
                    let (batch, keys) =
                        make_sorted_batch(&schema, &[id], &[&width], Some(&[id - 5]));
                    writer.append_block(&batch, Some(&keys), None).unwrap();
                }
                writer.finish(None).unwrap()
            })
            .collect();
        let mut competitor = memory.reserve("competitor", None);
        if !funded {
            competitor.try_grow(memory.available_bytes()).unwrap();
        }
        let cursor = MergeCursor::new_raw_disk(
            Arc::clone(&schema),
            &readers,
            64,
            memory.reserve("spool_sorted_merge", None),
            None,
        );
        if funded {
            let mut cursor = cursor.unwrap();
            competitor.try_grow(memory.available_bytes()).unwrap();
            assert!(competitor.try_grow(1).is_err());
            let mut rows = Vec::new();
            while let Some(batch) = cursor.next_payload_batch(&cancelled).unwrap() {
                let ids = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                rows.extend(
                    ids.values()
                        .iter()
                        .copied()
                        .zip(batch.weights_slice().unwrap().iter().copied()),
                );
            }
            assert_eq!(rows, (0..8).map(|id| (id, id - 5)).collect::<Vec<_>>());
        } else {
            assert!(matches!(cursor, Err(Error::MemoryLimitExceeded { .. })));
            assert!(readers.iter().all(|reader| reader.blocks_decoded() == 0));
        }
        drop((readers, competitor));
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }
}

#[test]
fn intermediate_merge_write_error_removes_the_partial_run() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(128 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let dirs = [SortKeyDir {
        asc: true,
        nulls_first: false,
    }];
    let runs = (0..3)
        .map(|start| {
            make_sorted_run(
                &spill,
                &stats,
                &schema,
                &[start, start + 3],
                &["a", "b"],
                Some(&[1, -2]),
            )
        })
        .collect();
    let before = stats.snapshot().bytes_spilled;
    let result = crate::exec::spill::run_file::fail_run_write_after(1, || {
        reduce_sorted_runs(
            runs,
            &schema,
            &dirs,
            MergeMode::RawSort,
            2,
            1,
            1,
            &memory,
            &spill,
            &stats,
            &cancelled,
        )
    });
    let error = result.unwrap_err();
    assert!(
        error.to_string().contains("injected run write failure"),
        "{error}"
    );
    assert!(stats.snapshot().bytes_spilled > before);
    assert_eq!(spill.active_file_count(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn intermediate_fanin_shrinks_as_a_competitor_grows_between_groups() {
    const RUNS: i64 = 16;
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(1024 * 1024, 1.0));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let dirs = [SortKeyDir {
        asc: true,
        nulls_first: false,
    }];
    let width = "w".repeat(1024);
    // Every run has the same shape, so a group's requirement depends only on its size.
    // Weights are signed and distinct, and keys interleave across all runs.
    let runs: Vec<_> = (0..RUNS)
        .map(|run| {
            make_sorted_run(
                &spill,
                &stats,
                &schema,
                &[run, run + RUNS],
                &[&width, &width],
                Some(&[run - 7, -(run + 1)]),
            )
        })
        .collect();
    let required =
        |n: usize| MergePassBudget::for_readers(&runs[..n]).required(&schema, true, true);
    let (two, three) = (required(2), required(3));
    assert!(2 * three < 2 * required(4) && two < 2 * three);
    assert!(required(8) * 2 < memory.available_bytes());

    // Leave free exactly the bytes for a three-way group, then for a two-way group.
    // A group of three or more holds its workspace and an equal batch allowance at
    // once. The minimum two-way group needs only its workspace.
    let competitor = Rc::new(RefCell::new(memory.reserve("competitor", None)));
    let selected = Rc::new(RefCell::new(Vec::new()));
    let hook = {
        let (competitor, selected, memory) = (
            Rc::clone(&competitor),
            Rc::clone(&selected),
            Arc::clone(&memory),
        );
        move |event| match event {
            MergeGroupEvent::PassStart { pass: 1, .. } => {
                competitor.borrow_mut().release_all();
            }
            MergeGroupEvent::GroupStart { pass: 0, group } if group > 0 => {
                let free = if group == 1 { 2 * three } else { two };
                let mut competitor = competitor.borrow_mut();
                competitor.release_all();
                competitor
                    .try_grow(memory.available_bytes() - free)
                    .unwrap();
                assert_eq!(memory.available_bytes(), free);
            }
            MergeGroupEvent::GroupSelected { pass: 0, runs, .. } => {
                // The workspace covers the group. Claim every remaining byte so the
                // drain proceeds only on protected bytes, and one more byte is refused.
                let mut competitor = competitor.borrow_mut();
                competitor.try_grow(memory.available_bytes()).unwrap();
                assert!(competitor.try_grow(1).is_err());
                selected.borrow_mut().push(runs);
            }
            _ => {}
        }
    };
    let reduced = observe_merge_groups(hook, || {
        reduce_sorted_runs(
            runs,
            &schema,
            &dirs,
            MergeMode::RawSort,
            8,
            64,
            1,
            &memory,
            &spill,
            &stats,
            &cancelled,
        )
    })
    .unwrap();
    // 16 runs: an unconstrained group of eight, then three, then two-way passes,
    // and one run carried unchanged to the next level.
    assert_eq!(*selected.borrow(), [8, 3, 2, 2]);
    assert_eq!(reduced.len(), 5);
    assert_eq!(spill.active_file_count(), reduced.len());

    let mut cursor = MergeCursor::new(
        Arc::clone(&schema),
        reduced.into_iter().map(MergeRunSource::OnDisk).collect(),
        MergeMode::RawSort,
        100,
        memory.reserve("final", None),
    )
    .unwrap();
    let mut rows = Vec::new();
    while let Some((batch, _)) = cursor.next_batch(&cancelled).unwrap() {
        let keys = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        for row in 0..batch.batch.num_rows() {
            assert_eq!(values.value(row), width);
            rows.push((keys.value(row), batch.weights_slice().unwrap()[row]));
        }
    }
    let expected: Vec<_> = (0..RUNS)
        .map(|key| (key, key - 7))
        .chain((0..RUNS).map(|run| (run + RUNS, -(run + 1))))
        .collect();
    assert_eq!(rows, expected);
    drop((cursor, competitor));
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}

#[test]
fn reduce_sorted_runs_multi_pass_fanin_2_unlinks_intermediate_files() {
    const RUN_COUNT: i64 = 27;
    let mgr = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));

    let mut runs = Vec::new();
    for i in (0..RUN_COUNT).rev() {
        runs.push(make_sorted_run(
            &mgr,
            &stats,
            &schema,
            &[i * 2, i * 2 + 1],
            &["a", "b"],
            None,
        ));
    }
    assert_eq!(mgr.active_file_count(), RUN_COUNT as usize);
    let reduced = reduce_sorted_runs(
        runs,
        &schema,
        &[SortKeyDir {
            asc: true,
            nulls_first: false,
        }],
        MergeMode::RawSort,
        2,
        16,
        1,
        &mem,
        &mgr,
        &stats,
        &cancelled,
    )
    .unwrap();
    assert!(reduced.len() <= 2);
    assert_eq!(mgr.active_file_count(), reduced.len());

    let mut cursor = MergeCursor::new(
        Arc::clone(&schema),
        reduced.into_iter().map(MergeRunSource::OnDisk).collect(),
        MergeMode::RawSort,
        100,
        mem.reserve("final", None),
    )
    .unwrap();
    let mut all = Vec::new();
    while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
        let ks = eb
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        all.extend(ks.values().iter().copied());
    }
    assert_eq!(all, (0..2 * RUN_COUNT).collect::<Vec<_>>());
    drop(cursor);
    assert_eq!(mgr.active_file_count(), 0);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn spine_consolidate_splits_intermediate_pieces_and_cancels_across_runs() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));

    // Two runs whose sum for key 1 exceeds i64::MAX (`i64::MAX + 5`), plus key 2 cancelling.
    let r1 = make_sorted_run(
        &mgr,
        &stats,
        &schema,
        &[1, 2],
        &["x", "y"],
        Some(&[i64::MAX, 10]),
    );
    let r2 = make_sorted_run(&mgr, &stats, &schema, &[1, 2], &["x", "y"], Some(&[5, -10]));
    let r3 = make_sorted_run(&mgr, &stats, &schema, &[1], &["x"], Some(&[-12]));

    // Intermediate merge with `split_overflow_pieces = true` succeeds and emits signed pieces
    // `[i64::MAX, 5]` for key 1 while dropping cancelled key 2.
    let mut mid = MergeCursor::new(
        Arc::clone(&schema),
        vec![
            MergeRunSource::OnDisk(Arc::clone(&r1)),
            MergeRunSource::OnDisk(Arc::clone(&r2)),
        ],
        MergeMode::SpineConsolidate {
            split_overflow_pieces: true,
        },
        1, // small batch size to test piece continuation across batches
        mem.reserve("mid", None),
    )
    .unwrap();
    let mut mid_writer = RunFileWriter::create_spine(
        &mgr,
        1,
        1,
        Arc::clone(&schema),
        RunWriteOptions::sorted(
            vec![SortKeyDir {
                asc: true,
                nulls_first: false,
            }],
            true,
        ),
        mem.reserve("mid_writer", None),
    )
    .unwrap();
    let mut mid_weights = Vec::new();
    while let Some((eb, keys)) = mid.next_batch(&cancelled).unwrap() {
        mid_weights.extend_from_slice(eb.weights_slice().unwrap());
        mid_writer.append_block(&eb, Some(&keys), None).unwrap();
    }
    assert_eq!(mid_weights, vec![i64::MAX, 5]);
    drop(mid);
    let mid_run = mid_writer.finish(None).unwrap();

    // Final merge with `r3` (-12) cancels back into valid i64 (`i64::MAX - 7`).
    let mut final_cur = MergeCursor::new(
        Arc::clone(&schema),
        vec![
            MergeRunSource::OnDisk(Arc::clone(&mid_run)),
            MergeRunSource::OnDisk(Arc::clone(&r3)),
        ],
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        16,
        mem.reserve("final", None),
    )
    .unwrap();
    let (eb, _) = final_cur.next_batch(&cancelled).unwrap().unwrap();
    assert_eq!(eb.num_rows(), 1);
    assert_eq!(eb.weights_slice().unwrap(), &[i64::MAX - 7]);
    drop(eb);
    assert!(final_cur.next_batch(&cancelled).unwrap().is_none());

    // Without r3, final merge (`split_overflow_pieces = false`) reports overflow cleanly.
    let mut overflow_cur = MergeCursor::new(
        Arc::clone(&schema),
        vec![MergeRunSource::OnDisk(mid_run)],
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        16,
        mem.reserve("overflow", None),
    )
    .unwrap();
    assert!(matches!(
        overflow_cur.next_batch(&cancelled),
        Err(Error::SqlExec(msg)) if msg.contains("Z-set weight overflow")
    ));

    drop((final_cur, overflow_cur, r1, r2, r3));
    assert_eq!(mem.used_bytes(), 0);
    assert_eq!(mgr.active_file_count(), 0);
}

#[test]
fn prefix_bounded_merge_skips_disk_blocks_at_or_past_exclusive_bound() {
    let mgr = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));

    // Build a 3-block disk run: block 0 has prefix 1, block 1 has prefix 2, block 2 has prefix 3.
    let make_block = |prefix_val: i64, suffix_vals: &[&str], ws: &[i64]| {
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![prefix_val; suffix_vals.len()])),
                Arc::new(StringViewArray::from(suffix_vals.to_vec())),
            ],
        )
        .unwrap();
        let eb = ExecBatch::with_weights(rb, Int64Array::from(ws.to_vec())).unwrap();
        let mut row_keys = vec![Vec::new(); suffix_vals.len()];
        encode_sort_key_column(eb.batch.column(0).as_ref(), true, false, &mut row_keys).unwrap();
        encode_sort_key_column(eb.batch.column(1).as_ref(), true, false, &mut row_keys).unwrap();
        (eb, EncodedKeys::from_row_keys(&row_keys).unwrap())
    };

    let mut writer = RunFileWriter::create_spill(
        &mgr,
        1,
        Arc::clone(&schema),
        RunWriteOptions::sorted(
            vec![
                SortKeyDir {
                    asc: true,
                    nulls_first: false,
                },
                SortKeyDir {
                    asc: true,
                    nulls_first: false,
                },
            ],
            true,
        ),
        &stats,
    )
    .unwrap();
    for (p, vs, ws) in [
        (1i64, &["a", "b"][..], &[1i64, 1][..]),
        (2i64, &["c", "d"][..], &[2i64, 3][..]),
        (3i64, &["e", "f"][..], &[4i64, 5][..]),
    ] {
        let (eb, keys) = make_block(p, vs, ws);
        writer.append_block(&eb, Some(&keys), Some(&stats)).unwrap();
    }
    let disk_run = writer.finish(Some(&stats)).unwrap();

    // Corrupt block 0 and block 2 on disk! If prefix seek for prefix=2 ever reads block 0
    // or block 2, `read_block` will fail with `SpillCorrupt`.
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .open(disk_run.path())
            .unwrap();
        for b_idx in [0usize, 2usize] {
            let entry = disk_run.block_index_entry(b_idx).unwrap().unwrap();
            f.seek(SeekFrom::Start(entry.file_offset + 12)).unwrap();
            f.write_all(&[0xFF, 0xFF, 0xFF, 0xFF]).unwrap();
        }
    }

    // Also mix an in-memory run with prefix 1, 2 (cancelling "c"), and 3.
    let (ram_b1, ram_k1) = make_block(1, &["a"], &[10]);
    let (ram_b2, ram_k2) = make_block(2, &["c", "d"], &[-2, 1]);
    let (ram_b3, ram_k3) = make_block(3, &["e"], &[10]);
    let ram_rb = arrow_select::concat::concat_batches(
        &schema,
        [&ram_b1.batch, &ram_b2.batch, &ram_b3.batch],
    )
    .unwrap();
    let ram_eb = ExecBatch::with_weights(ram_rb, Int64Array::from(vec![10, -2, 1, 10])).unwrap();
    let mut ram_keys = EncodedKeys::new();
    for k in [&ram_k1, &ram_k2, &ram_k3] {
        for r in 0..k.len() {
            ram_keys.push_key(k.key_at(r)).unwrap();
        }
    }

    let mut prefix_2 = vec![Vec::new(); 1];
    encode_sort_key_column(&Int64Array::from(vec![2i64]), true, false, &mut prefix_2).unwrap();

    let mut cursor = MergeCursor::new_for_prefix(
        Arc::clone(&schema),
        vec![
            MergeRunSource::OnDisk(Arc::clone(&disk_run)),
            MergeRunSource::InMemory {
                batch: ram_eb,
                keys: ram_keys,
            },
        ],
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        16,
        &prefix_2[0],
        mem.reserve("prefix_scan", None),
    )
    .unwrap();

    // Must decode ONLY block 1 (never touching corrupted blocks 0 or 2), cancel (2,"c"),
    // and emit only (2,"d") with weight 3 + 1 = 4!
    let mut got = Vec::new();
    while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
        let ks = eb
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vs = eb
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let ws = eb.weights_slice().unwrap();
        for (i, &w) in ws.iter().enumerate().take(eb.num_rows()) {
            got.push((ks.value(i), vs.value(i).to_owned(), w));
        }
    }
    assert_eq!(got, vec![(2, "d".to_string(), 4)]);

    drop((cursor, disk_run));
    assert_eq!(mem.used_bytes(), 0);
    assert_eq!(mgr.active_file_count(), 0);
}

#[test]
fn owned_encoded_keys_tracks_key_charge_independently_of_exec_batch() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(1024 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let long = "K".repeat(512);
    let reader = make_sorted_run(
        &spill,
        &stats,
        &schema,
        &[1, 2, 3, 4],
        &[&long, &long, &long, &long],
        Some(&[1, 1, 1, 1]),
    );

    // Case 1: drop `ExecBatch` first (DistinctPrefixIter pattern) -> `OwnedEncodedKeys` keeps
    // its key bytes charged until dropped.
    let mut cursor = MergeCursor::new(
        Arc::clone(&schema),
        vec![MergeRunSource::OnDisk(Arc::clone(&reader))],
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        16,
        mem.reserve("test_merge_keys", None),
    )
    .unwrap();
    let (eb, keys) = cursor.next_batch(&cancelled).unwrap().unwrap();
    drop(cursor);
    let key_charge = keys.reserved_bytes();
    assert!(key_charge > 0);
    drop(eb);
    assert_eq!(mem.used_bytes(), key_charge);
    drop(keys);
    assert_eq!(mem.used_bytes(), 0);

    // Case 2: drop `OwnedEncodedKeys` first -> key bytes release immediately while `eb` stays
    // charged until dropped.
    let mut cursor2 = MergeCursor::new(
        Arc::clone(&schema),
        vec![MergeRunSource::OnDisk(reader)],
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        16,
        mem.reserve("test_merge_batch", None),
    )
    .unwrap();
    let (eb2, keys2) = cursor2.next_batch(&cancelled).unwrap().unwrap();
    drop(cursor2);
    let both_used = mem.used_bytes();
    let key_charge2 = keys2.reserved_bytes();
    drop(keys2);
    assert_eq!(mem.used_bytes(), both_used - key_charge2);
    assert!(mem.used_bytes() > 0);
    drop(eb2);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn f018_alternating_seek_prefix_and_seek_keeps_reservation_flat() {
    let spill = Arc::new(SpillManager::ephemeral());
    // Tight cap: 1,000 leaked 64-byte bounds would overflow if `seek_prefix` leaked charges.
    let mem = Arc::new(MemoryManager::new(48 * 1024, 0.75));
    let stats = AtomicExecutionStats::default();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, false),
    ]));
    let r1 = make_sorted_run(
        &spill,
        &stats,
        &schema,
        &[1, 3, 5, 7],
        &["a", "c", "e", "g"],
        Some(&[1, 1, 1, 1]),
    );
    let r2 = make_sorted_run(
        &spill,
        &stats,
        &schema,
        &[2, 4, 6, 8],
        &["b", "d", "f", "h"],
        Some(&[1, 1, 1, 1]),
    );

    let mut cursor = MergeCursor::new(
        Arc::clone(&schema),
        vec![MergeRunSource::OnDisk(r1), MergeRunSource::OnDisk(r2)],
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        16,
        mem.reserve("f018_cursor", None),
    )
    .unwrap();

    let pfx_short = vec![0x01u8; 16];
    let pfx_long = vec![0x01u8; 64];

    // Prime one cycle so disk blocks are in steady state.
    cursor.seek_prefix(&pfx_long).unwrap();
    cursor.seek(&[]).unwrap();
    let baseline_used = mem.used_bytes();
    let baseline_cursor_res = cursor.reservation.reserved();
    let baseline_bound_res = cursor.bound_reservation.reserved();
    assert_eq!(baseline_bound_res, 0);

    for i in 0..1_000usize {
        let pfx = if i % 2 == 0 { &pfx_long } else { &pfx_short };
        cursor.seek_prefix(pfx).unwrap();
        assert_eq!(cursor.bound_reservation.reserved(), pfx.len());
        cursor.seek(&[]).unwrap();
        assert_eq!(cursor.bound_reservation.reserved(), 0);
        assert_eq!(cursor.reservation.reserved(), baseline_cursor_res);
    }
    assert_eq!(mem.used_bytes(), baseline_used);
    drop(cursor);
    assert_eq!(mem.used_bytes(), 0);
}

/// Sorted lookups over runs that each hold every fourth key decode each block once. Under a
/// limit with no room for kept blocks, every lookup still succeeds.
#[test]
fn sorted_lookups_keep_the_blocks_of_skipped_runs() {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", ArrowDataType::Int64, false),
        Field::new("val", ArrowDataType::Utf8View, false),
    ]));
    let lookups = |limit: usize| {
        let spill = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let mem = Arc::new(MemoryManager::new(limit, 0.75));
        let mut block_bytes = 0;
        let runs: Vec<_> = (0..4i64)
            .map(|run| {
                let ids: Vec<i64> = (0..100).map(|i| i * 4 + run).collect();
                let vals = vec!["x"; ids.len()];
                let reader = make_sorted_run(&spill, &stats, &schema, &ids, &vals, None);
                assert_eq!(reader.block_count(), 1);
                block_bytes = block_bytes.max(reader.max_retained_block_read_bytes());
                MergeRunSource::OnDisk(reader)
            })
            .collect();
        let mode = MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        };
        let res = mem.reserve("lookup_cursor", None);
        let mut cursor = MergeCursor::new(Arc::clone(&schema), runs, mode, 16, res).unwrap();
        let cancelled = AtomicBool::new(false);
        let (_, profile) = crate::exec::profile::measure(false, || {
            for id in 0..400i64 {
                let (_, keys) = make_sorted_batch(&schema, &[id], &["x"], None);
                cursor.seek_prefix(keys.key_at(0)).unwrap();
                let found = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
                let ids = found.batch.column(0).as_any().downcast_ref::<Int64Array>();
                assert_eq!(ids.unwrap().values().as_ref(), &[id]);
            }
        });
        drop(cursor);
        assert_eq!(mem.used_bytes(), 0);
        let loads = profile.calls.get("merge_block_load").copied();
        (loads.unwrap_or(0), block_bytes)
    };
    // Opening the cursor loads the first block of every run.
    let (loads, block_bytes) = lookups(64 * 1024 * 1024);
    assert_eq!(loads, 0);
    let (loads, _) = lookups(block_bytes * 5);
    assert!(loads >= 100, "{loads} block loads");
}

/// A refused block read releases the blocks kept for later lookups and tries once more. The
/// rows of a shared in-memory run exist only in the cursor, so they must survive that.
#[test]
fn refused_lookup_releases_kept_blocks_but_no_in_memory_run() {
    use crate::exec::spill::memory::{record_admission_sites, refuse_nth_admission};
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", ArrowDataType::Int64, false),
        Field::new("val", ArrowDataType::Utf8View, false),
    ]));
    let spill = Arc::new(SpillManager::ephemeral());
    let stats = AtomicExecutionStats::default();
    let mem = Arc::new(MemoryManager::new(64 * 1024 * 1024, 0.75));
    let batch_of = |run: i64, rows: std::ops::Range<i64>| {
        let ids: Vec<i64> = rows.map(|i| i * 3 + run).collect();
        make_sorted_batch(&schema, &ids, &vec!["x"; ids.len()], None)
    };
    // Run 0 is on disk in two blocks, run 1 on disk in one, and run 2 in memory. Reading the
    // second block of run 0 finds the block of run 1 kept.
    let open = || {
        let mut runs: Vec<_> = (0..2)
            .map(|run| {
                let key = SortKeyDir {
                    asc: true,
                    nulls_first: false,
                };
                let opts = RunWriteOptions::sorted(vec![key], false);
                let schema = Arc::clone(&schema);
                let mut w = RunFileWriter::create_spill(&spill, 1, schema, opts, &stats).unwrap();
                let rows_per_block = if run == 0 { 50 } else { 100 };
                for from in (0..100).step_by(rows_per_block) {
                    let rows = from..from + rows_per_block as i64;
                    let (batch, keys) = batch_of(run, rows);
                    w.append_block(&batch, Some(&keys), None).unwrap();
                }
                MergeRunSource::OnDisk(w.finish(None).unwrap())
            })
            .collect();
        let (batch, keys) = batch_of(2, 0..100);
        let mut owner = mem.reserve("shared_run", None);
        owner.try_grow(1024).unwrap();
        runs.push(MergeRunSource::InMemoryShared {
            batch,
            keys: Arc::new(keys),
            owner: Arc::new(owner),
        });
        let mode = MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        };
        let res = mem.reserve("lookup_cursor", None);
        MergeCursor::new(Arc::clone(&schema), runs, mode, 16, res).unwrap()
    };
    let cancelled = AtomicBool::new(false);
    let lookups = |mut cursor: MergeCursor| {
        for id in 0..300i64 {
            let (_, keys) = make_sorted_batch(&schema, &[id], &["x"], None);
            cursor.seek_prefix(keys.key_at(0)).unwrap();
            let found = cursor.next_payload_batch(&cancelled).unwrap();
            let found = found.unwrap_or_else(|| panic!("row {id} is missing"));
            let ids = found.batch.column(0).as_any().downcast_ref::<Int64Array>();
            assert_eq!(ids.unwrap().values().as_ref(), &[id]);
        }
    };
    let cursor = open();
    let ((), sites) = record_admission_sites(|| lookups(cursor));
    let reads: Vec<usize> = (0..sites.len())
        .filter(|&nth| sites[nth].label == "merge_disk_block")
        .collect();
    assert_eq!(reads.len(), 1, "the second block of run 0");
    let cursor = open();
    let ((), fired) = refuse_nth_admission(reads[0], || lookups(cursor));
    assert_eq!(fired, Some("merge_disk_block"));
    assert_eq!(mem.used_bytes(), 0);
}

/// A1.2.3 minimum two-way merge: with every free byte claimed by a competitor after the
/// pass starts, a protected workspace sized for one block refill still carries the merge
/// through every block boundary of both runs, emitting each row exactly once in order. The
/// same merge without the workspace (negative control) is refused at its first refill.
#[test]
fn two_way_disk_merge_progresses_from_its_protected_refill_workspace() {
    use crate::exec::spill::workspace::{AdmissionOutcome, SpillWorkspace};
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", ArrowDataType::Int64, false),
        Field::new("val", ArrowDataType::Utf8View, false),
    ]));
    for protected in [true, false] {
        let spill = Arc::new(SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let memory = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let pad = "m".repeat(200);
        let mut readers = Vec::new();
        for parity in 0..2i64 {
            let opts = RunWriteOptions::sorted(
                vec![SortKeyDir {
                    asc: true,
                    nulls_first: false,
                }],
                false,
            );
            let mut w =
                RunFileWriter::create_spill(&spill, 1, Arc::clone(&schema), opts, &stats).unwrap();
            for block in 0..5i64 {
                let ids: Vec<i64> = (0..8).map(|i| (block * 8 + i) * 2 + parity).collect();
                let vals: Vec<&str> = ids.iter().map(|_| pad.as_str()).collect();
                let (eb, keys) = make_sorted_batch(&schema, &ids, &vals, None);
                w.append_block(&eb, Some(&keys), Some(&stats)).unwrap();
            }
            readers.push(w.finish(Some(&stats)).unwrap());
        }
        let max_block = readers
            .iter()
            .map(|r| r.max_retained_block_read_bytes())
            .max()
            .unwrap();
        let template = memory.reserve("test_merge", None);
        let mut workspace = SpillWorkspace::new(&template, "test_refill");
        if protected {
            // One refill plus the mandatory first output row and its wrappers.
            assert!(workspace.ensure(max_block * 2 + 4096).unwrap());
        }
        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            readers
                .iter()
                .map(|r| MergeRunSource::OnDisk(Arc::clone(r)))
                .collect(),
            MergeMode::RawSort,
            4,
            template.sibling("test_cursor"),
        )
        .unwrap();
        let mut competing = memory.reserve("test_competing", None);
        competing.try_grow(memory.available_bytes()).unwrap();
        let cancelled = AtomicBool::new(false);
        let mut ids = Vec::new();
        let labels: &[&str] = &["merge_disk_block", "merge_output"];
        let result = workspace.drain_for(labels, || {
            while let Some(batch) = cursor.next_payload_batch(&cancelled)? {
                let col = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                ids.extend(col.values().iter().copied());
            }
            Ok::<_, Error>(())
        });
        if protected {
            if let Err(err) = result {
                let trace = memory.admission_trace();
                panic!("{err:?} {:#?}", &trace[trace.len().saturating_sub(4)..]);
            }
            assert_eq!(ids, (0..80).collect::<Vec<_>>());
            assert!(memory.peak_bytes() <= memory.limit_bytes());
            assert!(memory.admission_outcome_count(AdmissionOutcome::Loaned) >= 10);
        } else {
            assert!(
                matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                "{result:?}"
            );
        }
        drop((cursor, competing, workspace, template));
        assert_eq!(memory.used_bytes(), 0);
    }
}
