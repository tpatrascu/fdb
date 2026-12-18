use arrow_array::Array;
use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{Float64Array, Int64Array, StringViewArray};
use arrow_schema::{DataType as ArrowDataType, Field, Schema};

use super::*;
use crate::index::key::encode_value;
use crate::types::Value;

fn kv_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, true),
        Field::new("v", ArrowDataType::Utf8View, true),
    ]))
}

fn make_kv_batch(schema: &SchemaRef, rows: &[(Option<i64>, Option<&str>, i64)]) -> ExecBatch {
    let mut ks = Vec::with_capacity(rows.len());
    let mut sb = StringViewBuilder::new();
    let mut ws = Vec::with_capacity(rows.len());
    for &(k, v, w) in rows {
        ks.push(k);
        match v {
            Some(s) => sb.append_value(s),
            None => sb.append_null(),
        }
        ws.push(w);
    }
    let rb = RecordBatch::try_new(
        Arc::clone(schema),
        vec![Arc::new(Int64Array::from(ks)), Arc::new(sb.finish())],
    )
    .unwrap();
    ExecBatch::with_weights(rb, Int64Array::from(ws)).unwrap()
}

fn drain_kv(snap: &SpineSnapshot) -> Vec<(Option<i64>, Option<String>, i64)> {
    let cancelled = AtomicBool::new(false);
    let mut iter = snap.scan_all(&cancelled).unwrap();
    let mut out = Vec::new();
    while let Some((eb, _)) = iter.next_batch().unwrap() {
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
            out.push((
                ks.is_valid(i).then(|| ks.value(i)),
                vs.is_valid(i).then(|| vs.value(i).to_owned()),
                w,
            ));
        }
    }
    out
}

#[test]
fn oversized_owned_fixed_width_batch_stages_in_detached_admitted_chunks() {
    const CAP: usize = 256 * 1024;
    const ROWS: i64 = 40_000;
    const KEYS: i64 = 1_000;
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(CAP, 0.75));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        ArrowDataType::Int64,
        false,
    )]));
    // Owned Int64 payload and weight buffers of 320 KB each: far above the cap, while
    // every row is only a few dozen bytes of workspace.
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from_iter_values(
            (0..ROWS).map(|i| i % KEYS),
        ))],
    )
    .unwrap();
    let batch = ExecBatch::with_weights(
        rb,
        Int64Array::from_iter_values((0..ROWS).map(|i| if i % 2 == 0 { 2 } else { -1 })),
    )
    .unwrap();
    assert!(exec_batch_memory_bytes(&batch) > CAP);

    // A zero-copy one-row slice still reports the whole shared buffers; a detached one
    // reports only its own row, so a one-row workspace fits.
    assert!(exec_batch_memory_bytes(&batch.slice(0, 1)) > CAP);
    let one_row = batch.detach_rows(0, 1).unwrap();
    assert!(exec_batch_memory_bytes(&one_row) < 1024);
    let one_keys = SpineKeySpec::FullRow.encode_keys(&one_row.batch).unwrap();
    assert!(
        build_mem_run_keyed_range(
            &schema,
            &one_row,
            0,
            one_row.num_rows(),
            &one_keys,
            0,
            false,
            mem.reserve("test_one_row", None),
        )
        .unwrap()
        .is_some()
    );
    // Key encoding of the whole batch is refused before any keys are allocated.
    assert!(matches!(
        ColumnarSpine::build_standalone_fullrow_mem_run(&schema, &mem, &batch),
        Err(Error::MemoryLimitExceeded { .. })
    ));

    let mut spine = ColumnarSpine::new(
        Arc::clone(&schema),
        SpineKeySpec::FullRow,
        16 * 1024,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        1024,
        None,
    )
    .unwrap();
    spine.insert_delta(&batch).unwrap();
    assert!(mem.peak_bytes() <= CAP);

    let cancelled = AtomicBool::new(false);
    let mut iter = spine.snapshot().scan_all(&cancelled).unwrap();
    let mut got = Vec::new();
    while let Some((eb, _)) = iter.next_batch().unwrap() {
        let ks = eb
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ws = eb.weights_slice().unwrap();
        got.extend((0..eb.num_rows()).map(|i| (ks.value(i), ws[i])));
    }
    // Each key appears 40 times, alternating +2 / -1 by row parity (keys keep parity).
    let want: Vec<(i64, i64)> = (0..KEYS)
        .map(|k| (k, if k % 2 == 0 { 80 } else { -40 }))
        .collect();
    assert_eq!(got, want);
    assert!(mem.peak_bytes() <= CAP);
}

/// Probe 1(c)(v) / 2(d)(iv): a wide `BinaryView` row among short rows whose singleton
/// chunk is refused fails with `MemoryLimitExceeded` without allocating after the retry
/// starts, leaves the spine unchanged, and returns memory to the baseline.
#[test]
fn oversized_spine_singleton_refusal_allocates_nothing_and_leaves_spine_unchanged() {
    use std::cell::RefCell;
    use std::rc::Rc;

    const CAP: usize = 1024 * 1024;
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(CAP, 0.75));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "b",
        ArrowDataType::BinaryView,
        false,
    )]));
    let mut builder = BinaryViewBuilder::new();
    let wide = vec![0u8; 48 * 1024];
    builder.append_value(&wide);
    for i in 0..8u8 {
        builder.append_value([i]);
    }
    let batch = ExecBatch::new(
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(builder.finish())]).unwrap(),
    );
    let mut spine = ColumnarSpine::new(
        Arc::clone(&schema),
        SpineKeySpec::FullRow,
        16 * 1024,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        1024,
        None,
    )
    .unwrap();
    // Leave less headroom than the wide row's key encoding needs.
    let mut held = mem.reserve("competing", None);
    held.try_grow(CAP - 32 * 1024).unwrap();
    let baseline = mem.used_bytes();

    let scope: Rc<RefCell<Option<crate::test_alloc::AllocScope>>> = Rc::default();
    let hook_scope = Rc::clone(&scope);
    set_test_before_spine_spill_retry_hook(Some(Box::new(move || {
        *hook_scope.borrow_mut() = Some(crate::test_alloc::AllocScope::start());
    })));
    let refused = spine.insert_delta(&batch);
    let metrics = scope
        .borrow()
        .as_ref()
        .map(crate::test_alloc::AllocScope::snapshot);
    scope.borrow_mut().take();
    set_test_before_spine_spill_retry_hook(None);

    assert!(
        matches!(refused, Err(Error::MemoryLimitExceeded { .. })),
        "{refused:?}"
    );
    let metrics = metrics.expect("the oversized retry path must run");
    assert_eq!(metrics.alloc_count, 0, "{metrics:?}");
    assert_eq!(mem.used_bytes(), baseline);
    assert!(spine.snapshot().is_physically_empty());
    assert_eq!(spill.active_file_count(), 0);

    drop(held);
    spine.insert_delta(&batch).unwrap();
    assert!(!spine.snapshot().is_physically_empty());
    drop(spine);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn multi_level_compaction_cancels_zeros_preserves_negatives_and_total_cmp_floats() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let global_comp = Arc::new(AtomicU64::new(0));
    let schema = Arc::new(Schema::new(vec![
        Field::new("f", ArrowDataType::Float64, true),
        Field::new("s", ArrowDataType::Utf8View, true),
        Field::new("b", ArrowDataType::BinaryView, true),
    ]));

    let mut spine = ColumnarSpine::new(
        Arc::clone(&schema),
        SpineKeySpec::FullRow,
        16 * 1024, // force L0 -> L1 -> L2 -> L3
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        128,
        Some(Arc::clone(&global_comp)),
    )
    .unwrap();

    let long_s = "long_string_payload_".repeat(16);
    let long_b = vec![0xABu8; 256];
    type FloatRow<'a> = (Option<f64>, Option<&'a str>, Option<&'a [u8]>, i64);
    let make_batch = |rows: &[FloatRow<'_>]| {
        let fs = Float64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>());
        let mut sb = StringViewBuilder::new();
        let mut bb = BinaryViewBuilder::new();
        let mut ws = Vec::with_capacity(rows.len());
        for r in rows {
            match r.1 {
                Some(s) => sb.append_value(s),
                None => sb.append_null(),
            }
            match r.2 {
                Some(b) => bb.append_value(b),
                None => bb.append_null(),
            }
            ws.push(r.3);
        }
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(fs), Arc::new(sb.finish()), Arc::new(bb.finish())],
        )
        .unwrap();
        ExecBatch::with_weights(rb, Int64Array::from(ws)).unwrap()
    };

    // Insert -0.0, +0.0, NaN, NULL, negative weights, and cancelling rows across many steps.
    spine
        .insert_delta(&make_batch(&[
            (Some(-0.0), Some(&long_s), Some(&long_b), 2),
            (Some(0.0), Some(&long_s), Some(&long_b), 3),
            (Some(f64::NAN), Some("nan"), None, 1),
            (None, None, None, -4), // negative weight preserved for EXCEPT
            (Some(42.0), Some("cancel"), Some(b"z"), 5),
        ]))
        .unwrap();

    for i in 0..40 {
        let v = format!("row_{i:03}_{long_s}");
        spine
            .insert_delta(&make_batch(&[(
                Some(i as f64 + 100.0),
                Some(&v),
                Some(&long_b),
                1,
            )]))
            .unwrap();
    }
    // Cancel 42.0 and increment -0.0
    spine
        .insert_delta(&make_batch(&[
            (Some(42.0), Some("cancel"), Some(b"z"), -5),
            (Some(-0.0), Some(&long_s), Some(&long_b), -1),
        ]))
        .unwrap();

    let stats = spine.stats();
    assert!(stats.compactions > 0, "expected compactions, got {stats:?}");
    assert!(
        stats.total_disk_bytes > 0,
        "expected disk runs, got {stats:?}"
    );
    assert!(stats.total_mem_bytes <= spine.mem_budget_bytes());
    assert_eq!(global_comp.load(Ordering::Relaxed), stats.compactions);

    // Scan and verify exact entries.
    let snap = spine.snapshot();
    let cancelled = AtomicBool::new(false);
    let mut iter = snap.scan_all(&cancelled).unwrap();
    let mut seen = Vec::new();
    while let Some((eb, _)) = iter.next_batch().unwrap() {
        let fs = eb
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let ws = eb.weights_slice().unwrap();
        for (i, &w) in ws.iter().enumerate().take(eb.num_rows()) {
            seen.push((fs.is_valid(i).then(|| fs.value(i).to_bits()), w));
        }
    }
    assert_eq!(seen.len(), 44); // -0.0, +0.0, 40 rows, NaN, NULL
    assert!(seen.contains(&(Some((-0.0f64).to_bits()), 1)));
    assert!(seen.contains(&(Some((0.0f64).to_bits()), 3)));
    assert!(seen.contains(&(Some(f64::NAN.to_bits()), 1)));
    assert!(seen.contains(&(None, -4)));
    assert!(!seen.iter().any(|(f, _)| *f == Some(42.0f64.to_bits())));

    drop((iter, snap, spine));
    assert_eq!(spill.active_file_count(), 0);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn snapshot_isolation_preserves_pre_mutation_state_across_compactions() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let schema = kv_schema();
    let mut spine = ColumnarSpine::new(
        Arc::clone(&schema),
        SpineKeySpec::FullRow,
        4096,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        64,
        None,
    )
    .unwrap();

    spine
        .insert_delta(&make_kv_batch(
            &schema,
            &[(Some(1), Some("a"), 1), (Some(2), Some("b"), 2)],
        ))
        .unwrap();
    let snap_before = spine.snapshot();

    for step in 0..20 {
        let s = format!("step_{step:02}_padding_to_trigger_spills_and_compactions");
        spine
            .insert_delta(&make_kv_batch(
                &schema,
                &[(Some(10 + step), Some(&s), 1), (Some(2), Some("b"), 1)],
            ))
            .unwrap();
    }
    // Delete key 1 after taking snapshot.
    spine
        .insert_delta(&make_kv_batch(&schema, &[(Some(1), Some("a"), -1)]))
        .unwrap();

    // Pre-mutation snapshot must still return exact pre-mutation rows!
    assert_eq!(
        drain_kv(&snap_before),
        vec![
            (Some(1), Some("a".into()), 1),
            (Some(2), Some("b".into()), 2),
        ]
    );
    // Live snapshot has all post-mutation updates.
    let live_rows = drain_kv(&spine.snapshot());
    assert_eq!(live_rows.len(), 21); // key 2 (w=22) + 20 inserted keys
    assert!(live_rows.contains(&(Some(2), Some("b".into()), 22)));
    assert!(!live_rows.iter().any(|r| r.0 == Some(1)));

    drop((snap_before, spine));
    assert_eq!(spill.active_file_count(), 0);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn prefix_seek_exact_weight_first_positive_extremum_and_topk_range_across_mixed_levels() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let schema = Arc::new(Schema::new(vec![
        Field::new("grp", ArrowDataType::Int64, false),
        Field::new("val", ArrowDataType::Int64, false),
    ]));
    let make_gv = |rows: &[(i64, i64, i64)]| {
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        ExecBatch::with_weights(
            rb,
            Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>()),
        )
        .unwrap()
    };

    // Test both ASC (MIN) and DESC (MAX) extremum spines across disk + RAM levels.
    for (asc, expected_initial, expected_after_retract) in
        [(true, 10i64, 20i64), (false, 30i64, 20i64)]
    {
        let key_spec = SpineKeySpec::SortPrefix {
            prefix_cols: vec![
                (
                    0,
                    SortKeyDir {
                        asc: true,
                        nulls_first: false,
                    },
                ),
                (
                    1,
                    SortKeyDir {
                        asc,
                        nulls_first: false,
                    },
                ),
            ],
            prefix_types: vec![DataType::Int64, DataType::Int64],
            append_row_tiebreaker: false,
        };
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            key_spec,
            1024, // force spills to disk
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            32,
            None,
        )
        .unwrap();
        // Insert group 1 values (10, 20, 30) and filler groups to push group 1 to disk.
        spine
            .insert_delta(&make_gv(&[(1, 10, 1), (1, 20, 2), (1, 30, 1)]))
            .unwrap();
        for g in 2..30i64 {
            spine.insert_delta(&make_gv(&[(g, g * 10, 1)])).unwrap();
        }

        let mut p1 = Vec::new();
        encode_value(&Value::Int64(1), &mut p1);
        let snap = spine.snapshot();
        let (eb, idx) = snap.first_positive_under_prefix(&p1).unwrap().unwrap();
        let v = eb
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(idx);
        assert_eq!(v, expected_initial);

        // Retract the current extremum in L0 (while old value sits on disk L2)!
        spine
            .insert_delta(&make_gv(&[(1, expected_initial, -1)]))
            .unwrap();
        let snap2 = spine.snapshot();
        let (eb2, idx2) = snap2.first_positive_under_prefix(&p1).unwrap().unwrap();
        let v2 = eb2
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(idx2);
        assert_eq!(v2, expected_after_retract);

        // Verify exact weight lookup across mixed levels.
        let mut key_1_20 = p1.clone();
        crate::index::key::encode_value_ordered(&Value::Int64(20), asc, false, &mut key_1_20);
        assert_eq!(snap2.get_exact_weight(&key_1_20).unwrap(), 2);

        // Verify positive_range_iter counting multiplicities for TopK [offset=1, limit=3).
        let cancelled = AtomicBool::new(false);
        let mut rng = snap2.positive_range_iter(1, 3, &cancelled).unwrap();
        let mut total_w = 0i64;
        while let Some((eb, _)) = rng.next_batch().unwrap() {
            total_w += eb.weights_slice().unwrap().iter().sum::<i64>();
        }
        assert_eq!(total_w, 3);
    }

    assert_eq!(spill.active_file_count(), 0);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn prepared_update_does_not_mutate_live_spine_until_apply() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let schema = kv_schema();
    let mut spine = ColumnarSpine::new(
        Arc::clone(&schema),
        SpineKeySpec::FullRow,
        64 * 1024,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        64,
        None,
    )
    .unwrap();
    spine
        .insert_delta(&make_kv_batch(&schema, &[(Some(1), Some("one"), 1)]))
        .unwrap();

    let prepared = spine
        .prepare_delta(&make_kv_batch(&schema, &[(Some(2), Some("two"), 1)]))
        .unwrap();
    // Live spine still sees only row 1; prepared preview sees rows 1 and 2.
    assert_eq!(drain_kv(&spine.snapshot()).len(), 1);
    assert_eq!(drain_kv(&prepared.snapshot()).len(), 2);

    // Dropping prepared without applying leaves live spine untouched.
    drop(prepared);
    assert_eq!(drain_kv(&spine.snapshot()).len(), 1);

    // Now prepare and apply.
    let prepared2 = spine
        .prepare_delta(&make_kv_batch(&schema, &[(Some(2), Some("two"), 1)]))
        .unwrap();
    let retired = spine.apply_prepared(prepared2);
    assert_eq!(drain_kv(&spine.snapshot()).len(), 2);
    drop(retired);
    drop(spine);
    assert_eq!(spill.active_file_count(), 0);
    assert_eq!(mem.used_bytes(), 0);
}

fn mem_spine(mem: &Arc<MemoryManager>, spill: &Arc<SpillManager>) -> ColumnarSpine {
    ColumnarSpine::new(
        kv_schema(),
        SpineKeySpec::FullRow,
        1024 * 1024,
        Arc::clone(mem),
        SpineBacking::ephemeral(Arc::clone(spill)),
        64,
        None,
    )
    .unwrap()
}

fn in_memory_run_bytes(snap: &SpineSnapshot) -> usize {
    snap.runs()
        .iter()
        .map(|r| match r {
            SpineRun::InMemory(m) => m.mem_bytes(),
            SpineRun::OnDisk(_) => panic!("expected in-memory runs only"),
        })
        .sum()
}

#[test]
fn multi_run_cursor_keeps_run_charges_until_dropped_after_spine_retirement() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(16 * 1024 * 1024, 0.75));
    let schema = kv_schema();
    let mut spine = mem_spine(&mem, &spill);
    spine
        .insert_delta(&make_kv_batch(&schema, &[(Some(1), Some("one"), 1)]))
        .unwrap();
    spine
        .insert_delta(&make_kv_batch(&schema, &[(Some(2), Some("two"), 2)]))
        .unwrap();
    let snap = spine.snapshot();
    assert_eq!(snap.run_count(), 2);
    let run_bytes = in_memory_run_bytes(&snap);
    assert!(run_bytes > 0);

    let mut cursor = snap
        .owned_scan_cursor(mem.reserve("test_scan", None))
        .unwrap();
    // Retire every other owner of the runs: the snapshot, the live spine, its run list.
    drop((snap, spine));
    assert!(
        mem.used_bytes() >= run_bytes,
        "retired runs read by a live cursor must stay charged: used {} < runs {run_bytes}",
        mem.used_bytes()
    );

    let cancelled = AtomicBool::new(false);
    let eb = cursor.next_payload_batch(&cancelled).unwrap().unwrap();
    assert_eq!(eb.weights_slice().unwrap(), &[1, 2]);
    assert!(cursor.next_payload_batch(&cancelled).unwrap().is_none());
    drop(eb);
    drop(cursor);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn single_run_batch_alias_keeps_run_charge_until_alias_dropped() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(16 * 1024 * 1024, 0.75));
    let schema = kv_schema();
    let mut spine = mem_spine(&mem, &spill);
    spine
        .insert_delta(&make_kv_batch(
            &schema,
            &[(Some(1), Some("one"), 1), (Some(2), Some("two"), 3)],
        ))
        .unwrap();
    let snap = spine.snapshot();
    assert_eq!(snap.run_count(), 1);
    let run_bytes = in_memory_run_bytes(&snap);

    let cancelled = AtomicBool::new(false);
    let mut iter = snap.scan_all(&cancelled).unwrap();
    let (alias, _) = iter.next_batch().unwrap().unwrap();
    assert!(matches!(iter.inner, SpineScanInner::SingleMem { .. }));
    drop(iter);
    drop((snap, spine));
    // Only the run's own charge remains: it is co-owned by the escaped batch buffers.
    assert_eq!(mem.used_bytes(), run_bytes);
    assert_eq!(alias.weights_slice().unwrap(), &[1, 3]);

    let slice = alias.slice(1, 1);
    drop(alias);
    assert_eq!(mem.used_bytes(), run_bytes, "slices also keep the charge");
    drop(slice);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn old_snapshot_keeps_run_list_charge_across_republish() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(16 * 1024 * 1024, 0.75));
    let schema = kv_schema();
    let mut spine = mem_spine(&mem, &spill);
    spine
        .insert_delta(&make_kv_batch(&schema, &[(Some(1), Some("one"), 1)]))
        .unwrap();
    let old = spine.snapshot();
    let list_charge = old.runs.charged_bytes();
    assert!(list_charge > 0, "published run list must be charged");
    let run_bytes = in_memory_run_bytes(&old);

    // Republish twice (retiring the old list from the spine), then drop the spine.
    spine
        .insert_delta(&make_kv_batch(&schema, &[(Some(2), Some("two"), 1)]))
        .unwrap();
    spine
        .insert_delta(&make_kv_batch(&schema, &[(Some(3), Some("three"), 1)]))
        .unwrap();
    drop(spine);
    assert_eq!(mem.used_bytes(), run_bytes + list_charge);
    assert_eq!(drain_kv(&old), vec![(Some(1), Some("one".into()), 1)]);

    drop(old);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn hot_prefix_compaction_degrades_bloom_instead_of_failing_under_cap() {
    const CAP: usize = 1024 * 1024;
    const BATCH: i64 = 4096;
    const BATCHES: i64 = 96;
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(CAP, 0.75));
    let schema = Arc::new(Schema::new(vec![
        Field::new("grp", ArrowDataType::Int64, false),
        Field::new("val", ArrowDataType::Int64, false),
    ]));
    let asc = SortKeyDir {
        asc: true,
        nulls_first: false,
    };
    // One Bloom prefix (`grp`) shared by every row; rows stay distinct via the tiebreaker.
    let key_spec = SpineKeySpec::SortPrefix {
        prefix_cols: vec![(0, asc)],
        prefix_types: vec![DataType::Int64],
        append_row_tiebreaker: true,
    };
    let mut spine = ColumnarSpine::new(
        Arc::clone(&schema),
        key_spec,
        64 * 1024,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        1024,
        None,
    )
    .unwrap();
    for b in 0..BATCHES {
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(std::iter::repeat_n(
                    7,
                    BATCH as usize,
                ))),
                Arc::new(Int64Array::from_iter_values(b * BATCH..(b + 1) * BATCH)),
            ],
        )
        .unwrap();
        let eb = ExecBatch::with_weights(
            rb,
            Int64Array::from_iter_values(std::iter::repeat_n(1, BATCH as usize)),
        )
        .unwrap();
        spine.insert_delta(&eb).unwrap();
    }
    assert!(mem.peak_bytes() <= CAP);

    let snap = spine.snapshot();
    let disk: Vec<&Arc<RunFileReader>> = snap
        .runs()
        .iter()
        .filter_map(|r| match r {
            SpineRun::OnDisk(d) => Some(d),
            SpineRun::InMemory(_) => None,
        })
        .collect();
    assert!(!disk.is_empty());
    // Filters are sized by the single distinct prefix, not the row count.
    for r in &disk {
        assert!(r.bloom_block_count().is_some_and(|b| b <= 2));
    }

    let mut p7 = Vec::new();
    encode_value(&Value::Int64(7), &mut p7);
    let cancelled = AtomicBool::new(false);
    let mut iter = snap.seek_prefix_iter(&p7, &cancelled).unwrap();
    let mut vals = Vec::new();
    while let Some((eb, _)) = iter.next_batch().unwrap() {
        let vs = eb
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert!(eb.weights_slice().unwrap().iter().all(|&w| w == 1));
        vals.extend(vs.values().iter().copied());
    }
    drop(iter);
    assert_eq!(vals, (0..BATCH * BATCHES).collect::<Vec<_>>());

    let mut p8 = Vec::new();
    encode_value(&Value::Int64(8), &mut p8);
    let mut iter = snap.seek_prefix_iter(&p8, &cancelled).unwrap();
    assert!(iter.next_batch().unwrap().is_none());
    drop(iter);
    drop(snap);
    drop(spine);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn compact_runs_to_mem_chained_has_no_nested_allocation_2x_leak() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let schema = kv_schema();
    let mut spine = ColumnarSpine::new(
        Arc::clone(&schema),
        SpineKeySpec::FullRow,
        512 * 1024, // Keep compacted runs in RAM across repeated L0 -> L1 compactions.
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        256,
        None,
    )
    .unwrap();
    let payload = "P".repeat(256);
    for round in 0..10i64 {
        let rows: Vec<(Option<i64>, Option<&str>, i64)> = (0..8)
            .map(|j| (Some(round * 8 + j), Some(payload.as_str()), 1))
            .collect();
        spine.insert_delta(&make_kv_batch(&schema, &rows)).unwrap();
    }
    let snap = spine.snapshot();
    let mem_runs: Vec<Arc<MemSpineRun>> = snap
        .runs()
        .iter()
        .filter_map(|r| match r {
            SpineRun::InMemory(m) => Some(Arc::clone(m)),
            SpineRun::OnDisk(_) => None,
        })
        .collect();
    let mem_bytes: usize = mem_runs.iter().map(|m| m.mem_bytes()).sum();
    assert!(mem_bytes > 0);
    // Drop the spine and snapshot (`SpineRuns` handle Vec reservation) while keeping every
    // compacted `MemSpineRun`: each run must be charged to the exact byte (no 2x leak).
    drop(snap);
    drop(spine);
    assert_eq!(mem.used_bytes(), mem_bytes);
    assert_eq!(mem.spine_used_bytes(), mem_bytes);
    drop(mem_runs);
    assert_eq!(mem.used_bytes(), 0);
    assert_eq!(mem.spine_used_bytes(), 0);
}

#[test]
fn zero_col_mem_spine_run_retains_charge_until_dropped() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(1024 * 1024, 0.75));
    let schema = Arc::new(Schema::empty());
    let mut spine = ColumnarSpine::new(
        Arc::clone(&schema),
        SpineKeySpec::FullRow,
        256 * 1024,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        64,
        None,
    )
    .unwrap();
    let rb = crate::exec::batch::zero_col_record_batch(Arc::clone(&schema), 4).unwrap();
    let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1, 1, 1, 1])).unwrap();
    spine.insert_delta(&eb).unwrap();
    let snap = spine.snapshot();
    assert!(mem.spine_used_bytes() > 0);
    let cancelled = AtomicBool::new(false);
    let mut iter = snap.scan_all(&cancelled).unwrap();
    let (out_eb, out_keys) = iter.next_batch().unwrap().unwrap();
    drop(iter);
    drop(snap);
    drop(spine);
    // Even with 0 columns and the spine retired, the returned alias keeps the charge alive.
    assert!(mem.spine_used_bytes() > 0);
    drop(out_keys);
    assert!(mem.spine_used_bytes() > 0);
    drop(out_eb);
    assert_eq!(mem.used_bytes(), 0);
    assert_eq!(mem.spine_used_bytes(), 0);
}

#[test]
fn f020_wide_weight_intermediate_splits_match_i128_oracle() {
    use crate::exec::AtomicExecutionStats;
    use crate::exec::spill::merge::reduce_sorted_runs;

    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(16 * 1024 * 1024, 0.75));
    let schema = kv_schema();
    let cancelled = AtomicBool::new(false);

    // Helper writing one single-key weighted disk run.
    let write_disk_run = |w: i64| -> Arc<RunFileReader> {
        let eb = make_kv_batch(&schema, &[(Some(42), Some("hot"), w)]);
        let keys = SpineKeySpec::FullRow.encode_keys(&eb.batch).unwrap();
        let opts = RunWriteOptions::sorted(Vec::new(), true);
        let sid = spill.alloc_spine_id();
        let mut writer = RunFileWriter::create_spine(
            &spill,
            sid,
            1,
            Arc::clone(&schema),
            opts,
            mem.reserve("f020_disk_run", None),
        )
        .unwrap();
        writer.append_block(&eb, Some(&keys), None).unwrap();
        writer.finish_with_sync(None, false).unwrap()
    };

    // Case 1: Fan-in 2 reduction over [i64::MAX, +1, -1] (SpineConsolidate & ZSetConsolidate).
    // Intermediate merge of [i64::MAX, +1] must split rather than fail; final merge with -1
    // yields exact i64::MAX matching the i128 oracle.
    for mode in [
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        MergeMode::ZSetConsolidate,
    ] {
        let runs = vec![
            write_disk_run(i64::MAX),
            write_disk_run(1),
            write_disk_run(-1),
        ];
        let stats = AtomicExecutionStats::default();
        let reduced = reduce_sorted_runs(
            runs,
            &schema,
            &[],
            mode,
            2,
            16,
            1,
            &mem,
            &spill,
            &stats,
            &cancelled,
        )
        .unwrap();
        assert!(reduced.len() <= 2);
        let sources: Vec<MergeRunSource> =
            reduced.into_iter().map(MergeRunSource::OnDisk).collect();
        let mut cursor = MergeCursor::new(
            Arc::clone(&schema),
            sources,
            mode,
            16,
            mem.reserve("f020_final", None),
        )
        .unwrap();
        let mut out = Vec::new();
        while let Some((eb, _)) = cursor.next_batch(&cancelled).unwrap() {
            let ws = eb.weights_slice().unwrap();
            for &w in ws {
                out.push(w);
            }
        }
        assert_eq!(
            out,
            vec![i64::MAX],
            "mode {mode:?} diverged from i128 oracle"
        );
    }

    // Case 2: Checked spine preparation where `old = -1` and multi-run delta sums to
    // `i64::MAX + 1` (exact i128 net = `i64::MAX`).
    {
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            4 * 1024 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            64,
            None,
        )
        .unwrap();
        spine
            .insert_delta(&make_kv_batch(&schema, &[(Some(42), Some("hot"), -1)]))
            .unwrap();
        let delta_runs = vec![
            SpineRun::OnDisk(write_disk_run(i64::MAX)),
            SpineRun::OnDisk(write_disk_run(1)),
        ];
        let upd = spine
            .prepare_from_staged_runs_inner(delta_runs, true)
            .unwrap();
        let _ = spine.apply_prepared(upd);
        let rows = drain_kv(&spine.snapshot());
        assert_eq!(rows, vec![(Some(42), Some("hot".to_string()), i64::MAX)]);
    }

    // Case 3: 4-insert L0 -> L1 RAM compaction producing split pieces (`i64::MAX + 1`),
    // followed by `-1` cancelling back to exact `i64::MAX`.
    {
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            4 * 1024 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            64,
            None,
        )
        .unwrap();
        // Insert 4 L0 runs via `prepare_from_staged_runs_inner(..., false)` so L0 hits
        // `LEVEL_FANOUT = 4` and compacts into L1 RAM with split pieces for key 42.
        for (k, w) in [
            (42i64, i64::MAX),
            (42i64, 1i64),
            (99i64, 5i64),
            (100i64, 7i64),
        ] {
            let eb = make_kv_batch(&schema, &[(Some(k), Some("v"), w)]);
            let keys = SpineKeySpec::FullRow.encode_keys(&eb.batch).unwrap();
            let run = spine
                .stage_incoming_keyed_batch(&eb, &keys)
                .unwrap()
                .unwrap();
            let upd = spine
                .prepare_from_staged_runs_inner(vec![run], false)
                .unwrap();
            let _ = spine.apply_prepared(upd);
        }
        assert!(
            spine.stats().compactions >= 1,
            "expected L0->L1 RAM compaction on 4th insert"
        );
        // Verify L1 RAM run tracked `has_split_pieces` and `get_exact_weight` returns i64::MAX + 1.
        let probe_eb = make_kv_batch(&schema, &[(Some(42), Some("v"), 1)]);
        let probe_keys = SpineKeySpec::FullRow.encode_keys(&probe_eb.batch).unwrap();
        assert_eq!(
            spine
                .snapshot()
                .get_exact_weight(probe_keys.key_at(0))
                .unwrap(),
            i128::from(i64::MAX) + 1
        );
        // Now cancel by `-1` -> final validated net weight is exact `i64::MAX`.
        spine
            .insert_delta(&make_kv_batch(&schema, &[(Some(42), Some("v"), -1)]))
            .unwrap();
        let rows = drain_kv(&spine.snapshot());
        assert_eq!(
            rows,
            vec![
                (Some(42), Some("v".to_string()), i64::MAX),
                (Some(99), Some("v".to_string()), 5),
                (Some(100), Some("v".to_string()), 7),
            ]
        );
    }

    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn f021_sort_prefix_injectivity_enforced() {
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(1024 * 1024, 0.75));
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", ArrowDataType::Int64, false),
        Field::new("b", ArrowDataType::Int64, false),
    ]));

    // Partial prefix without row tiebreaker is non-injective and MUST be rejected.
    let partial = SpineKeySpec::SortPrefix {
        prefix_cols: vec![(0, SortKeyDir::asc())],
        prefix_types: vec![DataType::Int64],
        append_row_tiebreaker: false,
    };
    assert!(matches!(
        ColumnarSpine::new(
            Arc::clone(&schema),
            partial,
            64 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            64,
            None,
        ),
        Err(Error::InvalidSchema(_))
    ));

    // Duplicate column covering only col 0 without row tiebreaker must ALSO be rejected.
    let dup_partial = SpineKeySpec::SortPrefix {
        prefix_cols: vec![
            (0, SortKeyDir::asc()),
            (
                0,
                SortKeyDir {
                    asc: false,
                    nulls_first: false,
                },
            ),
        ],
        prefix_types: vec![DataType::Int64, DataType::Int64],
        append_row_tiebreaker: false,
    };
    assert!(matches!(
        ColumnarSpine::new(
            Arc::clone(&schema),
            dup_partial,
            64 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            64,
            None,
        ),
        Err(Error::InvalidSchema(_))
    ));

    // Full-coverage prefix without row tiebreaker IS injective and MUST be accepted.
    let full_cov = SpineKeySpec::SortPrefix {
        prefix_cols: vec![
            (0, SortKeyDir::asc()),
            (
                1,
                SortKeyDir {
                    asc: false,
                    nulls_first: false,
                },
            ),
        ],
        prefix_types: vec![DataType::Int64, DataType::Int64],
        append_row_tiebreaker: false,
    };
    let spine = ColumnarSpine::new(
        Arc::clone(&schema),
        full_cov,
        64 * 1024,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        64,
        None,
    );
    assert!(spine.is_ok());
}
