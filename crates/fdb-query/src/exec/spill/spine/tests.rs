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
        let (eb, idx) = snap
            .first_positive_under_prefix(&p1, &AtomicBool::new(false))
            .unwrap()
            .unwrap();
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
        let (eb2, idx2) = snap2
            .first_positive_under_prefix(&p1, &AtomicBool::new(false))
            .unwrap()
            .unwrap();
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

fn p7_2_temporal_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("pfx", ArrowDataType::BinaryView, true),
        Field::new(
            "ts",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("id", ArrowDataType::Int64, false),
    ]))
}

type TemporalRow<P> = (Option<P>, Option<i64>, i64, i64);

fn p7_2_make_temporal_batch(schema: &SchemaRef, rows: &[TemporalRow<&[u8]>]) -> ExecBatch {
    use arrow_array::TimestampMicrosecondArray;
    let mut pb = BinaryViewBuilder::new();
    let mut ts = Vec::with_capacity(rows.len());
    let mut ids = Vec::with_capacity(rows.len());
    let mut ws = Vec::with_capacity(rows.len());
    for &(p, t, id, w) in rows {
        match p {
            Some(b) => pb.append_value(b),
            None => pb.append_null(),
        }
        ts.push(t);
        ids.push(id);
        ws.push(w);
    }
    let rb = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(pb.finish()),
            Arc::new(TimestampMicrosecondArray::from(ts)),
            Arc::new(Int64Array::from(ids)),
        ],
    )
    .unwrap();
    ExecBatch::with_weights(rb, Int64Array::from(ws)).unwrap()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TemporalOracleRow {
    key: Vec<u8>,
    pfx: Option<Vec<u8>>,
    ts: Option<i64>,
    id: i64,
    weight: i64,
}

fn p7_2_extract_rows(eb: &ExecBatch, keys: &OwnedEncodedKeys) -> Vec<TemporalOracleRow> {
    use arrow_array::{BinaryViewArray, TimestampMicrosecondArray};
    let pfxs = eb
        .batch
        .column(0)
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap();
    let tss = eb
        .batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let ids = eb
        .batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let ws = eb.weights_slice();
    let mut out = Vec::with_capacity(eb.num_rows());
    for r in 0..eb.num_rows() {
        out.push(TemporalOracleRow {
            key: keys.key_at(r).to_vec(),
            pfx: pfxs.is_valid(r).then(|| pfxs.value(r).to_vec()),
            ts: tss.is_valid(r).then(|| tss.value(r)),
            id: ids.value(r),
            weight: ws.map_or(1, |s| s[r]),
        });
    }
    out
}

fn p7_2_extract_payload(eb: &ExecBatch) -> Vec<TemporalRow<Vec<u8>>> {
    use arrow_array::{BinaryViewArray, TimestampMicrosecondArray};
    let pfxs = eb
        .batch
        .column(0)
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap();
    let tss = eb
        .batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let ids = eb
        .batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let ws = eb.weights_slice();
    let mut out = Vec::with_capacity(eb.num_rows());
    for r in 0..eb.num_rows() {
        out.push((
            pfxs.is_valid(r).then(|| pfxs.value(r).to_vec()),
            tss.is_valid(r).then(|| tss.value(r)),
            ids.value(r),
            ws.map_or(1, |s| s[r]),
        ));
    }
    out
}

fn p7_2_check_snapshot_against_oracle(
    snap: &SpineSnapshot,
    ts_dir: SortKeyDir,
    prefixes: &[Vec<u8>],
    bloom_compat: bool,
) {
    use crate::exec::keys::{
        decode_ordered_timestamp_at, encode_temporal_bounds, encode_temporal_null_range,
        encode_temporal_predecessor_bounds,
    };

    let cancelled = AtomicBool::new(false);
    // Ground-truth full consolidated scan.
    let mut oracle = Vec::new();
    let mut full_iter = snap.scan_all(&cancelled).unwrap();
    while let Some((eb, keys)) = full_iter.next_batch().unwrap() {
        oracle.extend(p7_2_extract_rows(&eb, &keys));
    }
    // Verify oracle keys are strictly sorted.
    for w in oracle.windows(2) {
        assert!(w[0].key < w[1].key, "oracle scan must be strictly sorted");
    }

    let probes: &[i64] = &[
        i64::MIN,
        i64::MIN + 1,
        -1_000,
        0,
        10,
        20,
        30,
        40,
        50,
        i64::MAX - 1,
        i64::MAX,
    ];
    let mut reusable_range = snap.reusable_range_cursor(3).unwrap();
    let mut reusable_pred = snap.reusable_predecessor_cursor().unwrap();

    for pfx in prefixes {
        // 1. Check NULL timestamp range under this prefix.
        let null_rng = encode_temporal_null_range(pfx, ts_dir, bloom_compat);
        let want_null: Vec<TemporalOracleRow> = oracle
            .iter()
            .filter(|r| {
                r.key.as_slice() >= null_rng.lo.as_slice()
                    && null_rng.hi.as_deref().is_none_or(|h| r.key.as_slice() < h)
            })
            .cloned()
            .collect();
        let mut got_null = Vec::new();
        let mut it = snap
            .seek_range_iter_with_bloom(
                &null_rng.lo,
                null_rng.hi.as_deref(),
                null_rng.bloom_prefix.as_deref(),
                &cancelled,
            )
            .unwrap();
        while let Some((eb, keys)) = it.next_batch().unwrap() {
            got_null.extend(p7_2_extract_rows(&eb, &keys));
        }
        assert_eq!(got_null, want_null);

        // 2. Check all endpoint combinations + disjoint/empty intervals.
        let opt_bounds: Vec<Option<(Value, bool)>> = [None]
            .into_iter()
            .chain(
                [i64::MIN, -1_000, 10, 20, 30, 50, i64::MAX]
                    .into_iter()
                    .flat_map(|t| {
                        [
                            Some((Value::Timestamp(t), true)),
                            Some((Value::Timestamp(t), false)),
                        ]
                    }),
            )
            .collect();

        for lo in &opt_bounds {
            for hi in &opt_bounds {
                let rng = encode_temporal_bounds(
                    pfx,
                    ts_dir,
                    lo.as_ref().map(|(v, inc)| (v, *inc)),
                    hi.as_ref().map(|(v, inc)| (v, *inc)),
                    bloom_compat,
                );
                let (lo_bytes, hi_bytes, bloom_pfx) = match &rng {
                    Some(r) => (r.lo.as_slice(), r.hi.as_deref(), r.bloom_prefix.as_deref()),
                    None => {
                        // Also explicitly exercise an empty/inverted range directly.
                        let empty_lo = [pfx.as_slice(), &[0x02]].concat();
                        let empty_hi = [pfx.as_slice(), &[0x01]].concat();
                        let mut it = snap
                            .seek_range_iter(&empty_lo, Some(&empty_hi), &cancelled)
                            .unwrap();
                        assert!(it.next_batch().unwrap().is_none());
                        continue;
                    }
                };

                let want: Vec<TemporalOracleRow> = oracle
                    .iter()
                    .filter(|r| {
                        r.key.as_slice() >= lo_bytes
                            && hi_bytes.is_none_or(|h| r.key.as_slice() < h)
                    })
                    .cloned()
                    .collect();

                // One-shot seek_range_iter_with_bloom (keyed).
                let mut got_oneshot = Vec::new();
                let mut it = snap
                    .seek_range_iter_with_bloom(lo_bytes, hi_bytes, bloom_pfx, &cancelled)
                    .unwrap();
                while let Some((eb, keys)) = it.next_batch().unwrap() {
                    got_oneshot.extend(p7_2_extract_rows(&eb, &keys));
                }
                assert_eq!(got_oneshot, want);

                // Reusable cursor (keyed + payload-only).
                reusable_range
                    .seek_range(lo_bytes, hi_bytes, bloom_pfx, &cancelled)
                    .unwrap();
                let mut got_reuse_keyed = Vec::new();
                while let Some((eb, keys)) = reusable_range.next_batch(&cancelled).unwrap() {
                    got_reuse_keyed.extend(p7_2_extract_rows(&eb, &keys));
                }
                assert_eq!(got_reuse_keyed, want);

                reusable_range
                    .seek_range(lo_bytes, hi_bytes, bloom_pfx, &cancelled)
                    .unwrap();
                let mut got_reuse_payload = Vec::new();
                while let Some(eb) = reusable_range.next_payload_batch(&cancelled).unwrap() {
                    got_reuse_payload.extend(p7_2_extract_payload(&eb));
                }
                let want_payload: Vec<_> = want
                    .iter()
                    .map(|r| (r.pfx.clone(), r.ts, r.id, r.weight))
                    .collect();
                assert_eq!(got_reuse_payload, want_payload);
            }
        }

        // 3. Check `seek_le`, `seek_le_keyed`, and reusable predecessor cursor against oracle.
        for &target in probes {
            for &inc in &[true, false] {
                let Some(rng) = encode_temporal_predecessor_bounds(
                    pfx,
                    ts_dir,
                    &Value::Timestamp(target),
                    inc,
                    bloom_compat,
                ) else {
                    continue;
                };
                let want_hit = oracle
                    .iter()
                    .rev()
                    .find(|r| {
                        r.weight > 0
                            && r.key.as_slice() >= rng.lo.as_slice()
                            && rng.hi.as_deref().is_none_or(|h| r.key.as_slice() < h)
                    })
                    .cloned();

                let hit_one = snap
                    .seek_le(
                        &rng.lo,
                        rng.hi.as_deref(),
                        rng.bloom_prefix.as_deref(),
                        &cancelled,
                    )
                    .unwrap();
                let hit_keyed = snap
                    .seek_le_keyed(
                        &rng.lo,
                        rng.hi.as_deref(),
                        rng.bloom_prefix.as_deref(),
                        &cancelled,
                    )
                    .unwrap();
                let hit_reuse_payload = reusable_pred
                    .seek_le(
                        &rng.lo,
                        rng.hi.as_deref(),
                        rng.bloom_prefix.as_deref(),
                        &cancelled,
                    )
                    .unwrap();
                let hit_reuse = reusable_pred
                    .seek_le_keyed(
                        &rng.lo,
                        rng.hi.as_deref(),
                        rng.bloom_prefix.as_deref(),
                        &cancelled,
                    )
                    .unwrap();

                match want_hit {
                    None => {
                        assert!(hit_one.is_none());
                        assert!(hit_keyed.is_none());
                        assert!(hit_reuse_payload.is_none());
                        assert!(hit_reuse.is_none());
                    }
                    Some(w) => {
                        for h in [
                            hit_one.as_ref().unwrap(),
                            hit_keyed.as_ref().unwrap(),
                            hit_reuse_payload.as_ref().unwrap(),
                            hit_reuse.as_ref().unwrap(),
                        ] {
                            assert_eq!(h.weight, i128::from(w.weight));
                            let extracted = p7_2_extract_payload(&h.batch);
                            assert_eq!(extracted.len(), 1);
                            assert_eq!(extracted[0], (w.pfx.clone(), w.ts, w.id, w.weight));
                        }
                        assert_eq!(hit_keyed.unwrap().key.unwrap().key_at(0), w.key.as_slice());
                        assert_eq!(hit_reuse.unwrap().key.unwrap().key_at(0), w.key.as_slice());
                    }
                }
            }
        }

        // 4. Check `next_live_timestamp` against oracle.
        for after in [
            None,
            Some(i64::MIN),
            Some(-1_000),
            Some(10),
            Some(20),
            Some(30),
            Some(i64::MAX),
        ] {
            let want_next = oracle
                .iter()
                .filter(|r| r.weight > 0 && r.key.starts_with(pfx))
                .filter_map(|r| {
                    decode_ordered_timestamp_at(&r.key, pfx.len(), ts_dir.asc)
                        .ok()
                        .flatten()
                })
                .find(|&ts| match after {
                    None => true,
                    Some(a) if ts_dir.asc => ts > a,
                    Some(a) => ts < a,
                });
            let got_next = snap
                .next_live_timestamp(pfx, ts_dir, after, bloom_compat, &cancelled)
                .unwrap();
            assert_eq!(
                got_next, want_next,
                "pfx={pfx:?} dir={ts_dir:?} after={after:?}"
            );
            let got_next_reuse = reusable_range
                .next_live_timestamp(pfx, ts_dir, after, bloom_compat, &cancelled)
                .unwrap();
            assert_eq!(got_next_reuse, want_next);
        }
    }
}

struct P72TestDir(PathBuf);

impl P72TestDir {
    fn new(tag: &str) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("fdb_p72_{tag}_{}_{id}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for P72TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn p7_2_range_and_predecessor_oracle_mixed_levels_bloom_compaction_and_reopen() {
    use crate::index::key::encode_value_ordered;

    let schema = p7_2_temporal_schema();
    let binary_pfxs: &[Option<&[u8]>] = &[
        Some(b""),
        Some(b"\x00"),
        Some(b"\x00\x00"),
        Some(b"\x00\xff"),
        Some(b"\xff"),
        Some(b"\xff\xff"),
        None,
    ];

    for &ts_asc in &[true, false] {
        for &enable_bloom in &[false, true] {
            let ts_dir = SortKeyDir {
                asc: ts_asc,
                nulls_first: !ts_asc,
            };
            let spill = Arc::new(SpillManager::ephemeral());
            let mem = Arc::new(MemoryManager::new(16 * 1024 * 1024, 0.75));
            let key_spec = SpineKeySpec::SortPrefix {
                prefix_cols: vec![(0, SortKeyDir::asc()), (1, ts_dir)],
                prefix_types: vec![DataType::VarBytes, DataType::Timestamp],
                append_row_tiebreaker: true,
            };

            let mut spine = ColumnarSpine::new(
                Arc::clone(&schema),
                key_spec.clone(),
                2 * 1024, // Tiny mem budget so inserts spill across L0/L1/L2 mixed RAM+disk runs
                Arc::clone(&mem),
                SpineBacking::ephemeral(Arc::clone(&spill)),
                4, // Tiny block/batch size so duplicate timestamp groups span multiple disk blocks
                None,
            )
            .unwrap();
            spine.set_enable_bloom(enable_bloom);

            // Batch 1: wide variety of binary keys, extreme timestamps, NULLs, duplicates spanning blocks.
            let mut rows1 = Vec::new();
            for &p in binary_pfxs {
                for &t in &[
                    Some(i64::MIN),
                    Some(-1_000),
                    Some(10),
                    Some(20),
                    Some(30),
                    Some(i64::MAX),
                    None,
                ] {
                    for id in 0..5i64 {
                        rows1.push((p, t, id, 2i64));
                    }
                }
            }
            spine
                .insert_delta(&p7_2_make_temporal_batch(&schema, &rows1))
                .unwrap();

            // Batch 2: cancel nearest predecessors (e.g., all rows at ts=30 and some at ts=20),
            // create negative-weight survivors, and add split-weight pieces across levels.
            let mut rows2 = Vec::new();
            for &p in binary_pfxs {
                // Fully cancel all id=0..5 at ts=30 so seek_le(30) must skip cancelled keys to ts=20!
                for id in 0..5i64 {
                    rows2.push((p, Some(30), id, -2));
                }
                // Partially cancel id=4 at ts=20 (net 0) and make id=3 negative (net -1),
                // so the surviving greatest positive key at ts=20 is id=2!
                rows2.push((p, Some(20), 4, -2));
                rows2.push((p, Some(20), 3, -3));
                // Add an extra positive row at ts=25 then cancel it in batch 3.
                rows2.push((p, Some(25), 9, 1));
            }
            spine
                .insert_delta(&p7_2_make_temporal_batch(&schema, &rows2))
                .unwrap();

            // Batch 3 (stays in RAM while earlier runs flushed/compacted to disk): cancel ts=25
            // and add split-piece heavy weights (`i64::MAX` + `1` - `1`) at ts=10.
            let mut rows3 = Vec::new();
            for &p in binary_pfxs {
                rows3.push((p, Some(25), 9, -1));
                rows3.push((p, Some(10), 99, i64::MAX));
            }
            spine
                .insert_delta(&p7_2_make_temporal_batch(&schema, &rows3))
                .unwrap();
            // Add second piece of split weight and net back into i64::MAX in separate L0 runs.
            let mut rows4 = Vec::new();
            let mut rows5 = Vec::new();
            for &p in binary_pfxs {
                rows4.push((p, Some(10), 99, 1));
                rows5.push((p, Some(10), 99, -1));
            }
            spine
                .insert_delta(&p7_2_make_temporal_batch(&schema, &rows4))
                .unwrap();
            spine
                .insert_delta(&p7_2_make_temporal_batch(&schema, &rows5))
                .unwrap();

            let encoded_prefixes: Vec<Vec<u8>> = binary_pfxs
                .iter()
                .map(|p| {
                    let mut buf = Vec::new();
                    let val = match p {
                        Some(b) => Value::VarBytes(b.to_vec()),
                        None => Value::Null,
                    };
                    encode_value_ordered(&val, true, false, &mut buf);
                    buf
                })
                .chain(std::iter::once({
                    // Unmatched prefix to exercise Bloom miss & disjoint range.
                    let mut buf = Vec::new();
                    encode_value_ordered(
                        &Value::VarBytes(b"absent".to_vec()),
                        true,
                        false,
                        &mut buf,
                    );
                    buf
                }))
                .collect();

            // (a) Mixed RAM + disk state before full compaction.
            let snap_mixed = spine.snapshot();
            p7_2_check_snapshot_against_oracle(
                &snap_mixed,
                ts_dir,
                &encoded_prefixes,
                enable_bloom,
            );
            drop(snap_mixed);

            // (b) After flushing all runs to disk / compaction.
            spine.flush_all_to_disk(false).unwrap();
            let snap_flushed = spine.snapshot();
            p7_2_check_snapshot_against_oracle(
                &snap_flushed,
                ts_dir,
                &encoded_prefixes,
                enable_bloom,
            );
            drop(snap_flushed);

            // (c) Checkpoint export -> reopen via `RunFileReader::open_managed` -> `install_restored_run`.
            let ckpt_dir = P72TestDir::new("ckpt");
            let capture = spine.capture();
            let exported = capture
                .export(&spill, ckpt_dir.path(), 1)
                .unwrap()
                .expect("non-empty spine export");
            let exported_path = exported.path().to_path_buf();
            drop(exported);

            let reopened_reader =
                RunFileReader::open_managed(exported_path, &mem, spill.fd_pool()).unwrap();
            assert!(reopened_reader.has_exact_fences());
            let mut restored = ColumnarSpine::new(
                Arc::clone(&schema),
                key_spec,
                64 * 1024,
                Arc::clone(&mem),
                SpineBacking::ephemeral(Arc::clone(&spill)),
                4,
                None,
            )
            .unwrap();
            restored.set_enable_bloom(enable_bloom);
            restored.install_restored_run(reopened_reader).unwrap();
            let snap_restored = restored.snapshot();
            p7_2_check_snapshot_against_oracle(
                &snap_restored,
                ts_dir,
                &encoded_prefixes,
                enable_bloom,
            );
            drop((snap_restored, restored, capture, spine));
            assert_eq!(mem.used_bytes(), 0);
        }
    }

    // Also test empty prefix (`prefix = &[]`) with `SortPrefix { prefix_cols: [(ts, ASC)] }`.
    let spill = Arc::new(SpillManager::ephemeral());
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let mut spine = ColumnarSpine::new(
        Arc::clone(&schema),
        SpineKeySpec::SortPrefix {
            prefix_cols: vec![(1, SortKeyDir::asc())],
            prefix_types: vec![DataType::Timestamp],
            append_row_tiebreaker: true,
        },
        1024,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        4,
        None,
    )
    .unwrap();
    let rows: Vec<_> = (0..24i64)
        .map(|i| (Some(b"x".as_slice()), Some(i * 5), i, 1i64))
        .collect();
    spine
        .insert_delta(&p7_2_make_temporal_batch(&schema, &rows))
        .unwrap();
    spine
        .insert_delta(&p7_2_make_temporal_batch(
            &schema,
            &[(Some(b"x".as_slice()), Some(20), 4, -1)],
        ))
        .unwrap();
    p7_2_check_snapshot_against_oracle(&spine.snapshot(), SortKeyDir::asc(), &[Vec::new()], false);
    drop(spine);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn p7_2_narrow_lookup_blocks_decoded_paged_fences_fd_eviction_and_raw_reverse() {
    use crate::exec::keys::{encode_temporal_bounds, encode_temporal_predecessor_bounds};
    use crate::index::key::encode_value_ordered;

    // Force FD eviction with a 1-FD pool across two 64-block disk runs sealed with paged fences.
    let fd_pool = Arc::new(RunFdPool::new(1));
    let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&fd_pool)));
    let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
    let schema = p7_2_temporal_schema();
    let dir = P72TestDir::new("paged");

    let key_spec = SpineKeySpec::SortPrefix {
        prefix_cols: vec![(0, SortKeyDir::asc()), (1, SortKeyDir::asc())],
        prefix_types: vec![DataType::VarBytes, DataType::Timestamp],
        append_row_tiebreaker: true,
    };
    let dirs = key_spec.sort_dirs(&schema);

    let write_paged_run = |name: &str, id_offset: i64, weight: i64| -> Arc<RunFileReader> {
        let mut opts = RunWriteOptions::sorted(dirs.clone(), true);
        opts.enable_bloom = false;
        opts.bloom_extractor = key_spec.bloom_extractor();
        let mut w = RunFileWriter::create_directory_spine_in_pool(
            dir.path().join(name),
            Arc::clone(&fd_pool),
            Arc::clone(&schema),
            opts,
            mem.reserve("p7_2_paged_write", None),
        )
        .unwrap();
        w.set_compact_in_memory_fences();
        // 64 blocks × 4 rows each = 256 rows across timestamps 0..2560 (step 10).
        for blk in 0..64i64 {
            let rows: Vec<_> = (0..4i64)
                .map(|j| {
                    let ts = (blk * 4 + j) * 10;
                    (
                        Some(b"sym".as_slice()),
                        Some(ts),
                        id_offset + blk * 4 + j,
                        weight,
                    )
                })
                .collect();
            let eb = p7_2_make_temporal_batch(&schema, &rows);
            let keys = key_spec.encode_keys(&eb.batch).unwrap();
            w.append_block(&eb, Some(&keys), None).unwrap();
        }
        w.finish_with_sync(None, false).unwrap()
    };

    let run_a = write_paged_run("run_a.spine", 0, 1);
    let run_b = write_paged_run("run_b.spine", 1_000, 1);
    assert!(
        run_a.has_paged_index(),
        "compact fences must seal into RunIndex::Paged"
    );
    assert!(run_a.has_exact_fences());
    assert!(run_b.has_paged_index());
    assert_eq!(run_a.block_count(), 64);
    assert_eq!(run_b.block_count(), 64);

    let mut sym_pfx = Vec::new();
    encode_value_ordered(&Value::VarBytes(b"sym".to_vec()), true, false, &mut sym_pfx);
    let cancelled = AtomicBool::new(false);

    // 1. Narrow forward range seek in the middle (ts in [1500, 1530]) skips almost all 64 blocks.
    let rng = encode_temporal_bounds(
        &sym_pfx,
        SortKeyDir::asc(),
        Some((&Value::Timestamp(1500), true)),
        Some((&Value::Timestamp(1530), true)),
        false,
    )
    .unwrap();
    let before_a = run_a.blocks_decoded();
    let before_b = run_b.blocks_decoded();
    let mut fwd = MergeCursor::new_for_range(
        Arc::clone(&schema),
        vec![
            MergeRunSource::OnDisk(Arc::clone(&run_a)),
            MergeRunSource::OnDisk(Arc::clone(&run_b)),
        ],
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        16,
        &rng.lo,
        rng.hi.as_deref(),
        None,
        mem.reserve("p7_2_narrow_fwd", None),
    )
    .unwrap();
    let mut fwd_ids = Vec::new();
    while let Some((eb, _)) = fwd.next_batch(&cancelled).unwrap() {
        for (_, _, id, _) in p7_2_extract_payload(&eb) {
            fwd_ids.push(id);
        }
    }
    drop(fwd);
    let dec_a = run_a.blocks_decoded() - before_a;
    let dec_b = run_b.blocks_decoded() - before_b;
    assert_eq!(fwd_ids, vec![150, 1150, 151, 1151, 152, 1152, 153, 1153]);
    assert!(
        dec_a <= 3,
        "expected O(1) decoded blocks in run_a, got {dec_a}"
    );
    assert!(
        dec_b <= 3,
        "expected O(1) decoded blocks in run_b, got {dec_b}"
    );

    // 2. Narrow reverse predecessor seek (ts <= 2005) decodes at most 2 blocks per run!
    let pred_rng = encode_temporal_predecessor_bounds(
        &sym_pfx,
        SortKeyDir::asc(),
        &Value::Timestamp(2005),
        true,
        false,
    )
    .unwrap();
    let before_a = run_a.blocks_decoded();
    let before_b = run_b.blocks_decoded();
    let mut rev = ReverseMergeCursor::new(
        Arc::clone(&schema),
        vec![
            MergeRunSource::OnDisk(Arc::clone(&run_a)),
            MergeRunSource::OnDisk(Arc::clone(&run_b)),
        ],
        MergeMode::SpineConsolidate {
            split_overflow_pieces: false,
        },
        mem.reserve("p7_2_narrow_rev", None),
    )
    .unwrap();
    let hit = rev
        .seek_le(&pred_rng.lo, pred_rng.hi.as_deref(), None, &cancelled)
        .unwrap()
        .expect("predecessor at ts=2000");
    assert_eq!(p7_2_extract_payload(&hit.batch)[0].1, Some(2000));
    assert_eq!(p7_2_extract_payload(&hit.batch)[0].2, 1200);
    drop((hit, rev));
    let rev_dec_a = run_a.blocks_decoded() - before_a;
    let rev_dec_b = run_b.blocks_decoded() - before_b;
    assert!(
        rev_dec_a <= 2,
        "expected <=2 blocks decoded on seek_le in run_a, got {rev_dec_a}"
    );
    assert!(
        rev_dec_b <= 2,
        "expected <=2 blocks decoded on seek_le in run_b, got {rev_dec_b}"
    );
    // FD pool cap=1 forced real evictions across the two disk runs.
    assert!(fd_pool.stats().evictions >= 1);

    // 3. RawSort reverse merge preserves duplicate raw rows across mixed RAM + disk runs.
    let dup_rows = [
        (Some(b"sym".as_slice()), Some(100), 10, 1),
        (Some(b"sym".as_slice()), Some(100), 10, 1),
    ];
    let mem_eb = p7_2_make_temporal_batch(&schema, &dup_rows);
    let mem_keys = key_spec.encode_keys(&mem_eb.batch).unwrap();
    let mut raw_rev = ReverseMergeCursor::new(
        Arc::clone(&schema),
        vec![
            MergeRunSource::InMemory {
                batch: mem_eb,
                keys: mem_keys,
            },
            MergeRunSource::OnDisk(Arc::clone(&run_a)),
        ],
        MergeMode::RawSort,
        mem.reserve("p7_2_raw_rev", None),
    )
    .unwrap();
    let raw_rng = encode_temporal_bounds(
        &sym_pfx,
        SortKeyDir::asc(),
        Some((&Value::Timestamp(90), true)),
        Some((&Value::Timestamp(100), true)),
        false,
    )
    .unwrap();
    raw_rev
        .seek_reverse_range(&raw_rng.lo, raw_rng.hi.as_deref(), None, &cancelled)
        .unwrap();
    let mut raw_out = Vec::new();
    while let Some(hit) = raw_rev.next_reverse_raw(false, &cancelled).unwrap() {
        let (_, ts, id, _) = p7_2_extract_payload(&hit.batch)[0];
        raw_out.push((ts.unwrap(), id));
    }
    // ts=100, id=10 appears twice in RAM and once in run_a -> all 3 preserved, followed by ts=90, id=9.
    assert_eq!(raw_out, vec![(100, 10), (100, 10), (100, 10), (90, 9)]);

    // A cutoff within the last block skips 63 expired blocks in each run.
    // The pinned snapshot must still see the complete pre-rewrite history.
    let mut spine = ColumnarSpine::new(
        schema.clone(),
        key_spec,
        1024 * 1024,
        mem.clone(),
        SpineBacking::ephemeral(spill.clone()),
        32,
        None,
    )
    .unwrap();
    let prepared = spine
        .prepare_from_staged_runs_inner(
            vec![
                SpineRun::OnDisk(run_a.clone()),
                SpineRun::OnDisk(run_b.clone()),
            ],
            false,
        )
        .unwrap();
    drop(spine.apply_prepared(prepared));
    let before = spine.snapshot();
    let decoded = || run_a.blocks_decoded() + run_b.blocks_decoded();
    let start = decoded();
    let prefix_len = sym_pfx.len();
    let prepared = spine
        .retain_since(2540, true, i64::MIN, false, move |_| Ok(prefix_len))
        .unwrap();
    assert_eq!(decoded() - start, 2);
    drop(spine.apply_prepared(prepared));
    let count = |snap: &SpineSnapshot| {
        let mut scan = snap.scan_all(&cancelled).unwrap();
        let mut n = 0;
        while let Some((batch, _)) = scan.next_batch().unwrap() {
            n += batch.num_rows();
        }
        n
    };
    assert_eq!(count(&spine.snapshot()), 4);
    assert_eq!(count(&before), 512);
    drop((before, spine));
    drop((raw_rev, run_a, run_b, spill));
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn p7_2_failed_reseeks_corrupt_fences_and_cancellation_release_cleanly() {
    use crate::index::key::encode_value_ordered;

    let schema = p7_2_temporal_schema();
    let key_spec = SpineKeySpec::SortPrefix {
        prefix_cols: vec![(0, SortKeyDir::asc()), (1, SortKeyDir::asc())],
        prefix_types: vec![DataType::VarBytes, DataType::Timestamp],
        append_row_tiebreaker: true,
    };
    let dirs = key_spec.sort_dirs(&schema);
    let cancelled = AtomicBool::new(false);

    // 1. Failed reseeks under OOM leave cursor clean and drop to 0 bytes.
    {
        let mem = Arc::new(MemoryManager::new(256 * 1024, 0.75));
        let rows: Vec<_> = (0..16i64)
            .map(|i| (Some(b"a".as_slice()), Some(i * 10), i, 1))
            .collect();
        let eb = p7_2_make_temporal_batch(&schema, &rows);
        let keys = key_spec.encode_keys(&eb.batch).unwrap();
        let mut fwd = MergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::InMemory {
                batch: eb.clone(),
                keys: keys.clone(),
            }],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            8,
            mem.reserve("p7_2_oom_fwd", None),
        )
        .unwrap();
        let mut rev = ReverseMergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::InMemory { batch: eb, keys }],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            mem.reserve("p7_2_oom_rev", None),
        )
        .unwrap();

        let mut competitor = mem.reserve("p7_2_comp", None);
        competitor.try_grow(mem.available_bytes()).unwrap();
        let huge_bound = vec![0xFFu8; 4096];
        assert!(matches!(
            fwd.seek_range(b"\x00", Some(&huge_bound)),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        assert!(matches!(
            rev.seek_reverse_range(b"\x00", Some(&huge_bound), None, &cancelled),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        drop((competitor, fwd, rev));
        assert_eq!(mem.used_bytes(), 0);
    }

    // 2. Corrupt fence in a sealed disk run triggers `SpillCorrupt` and releases cleanly.
    {
        let dir = P72TestDir::new("corrupt");
        let fd_pool = Arc::new(RunFdPool::new(4));
        let mem = Arc::new(MemoryManager::new(4 * 1024 * 1024, 0.75));
        let path = dir.path().join("corrupt_fence.spine");

        let mut opts = RunWriteOptions::sorted(dirs.clone(), true);
        opts.enable_bloom = false;
        opts.bloom_extractor = key_spec.bloom_extractor();
        let mut w = RunFileWriter::create_directory_spine_in_pool(
            path.clone(),
            Arc::clone(&fd_pool),
            Arc::clone(&schema),
            opts,
            mem.reserve("p7_2_corrupt_write", None),
        )
        .unwrap();
        w.set_compact_in_memory_fences();
        // Write enough blocks (> anchor cap) so anchors are strided and seeks must binary-search
        // exact on-disk fences via `paged_fence_cmp`.
        for blk in 0..300i64 {
            let rows = [(Some(b"k".as_slice()), Some((blk + 1) * 100), blk, 1)];
            let eb = p7_2_make_temporal_batch(&schema, &rows);
            let keys = key_spec.encode_keys(&eb.batch).unwrap();
            w.append_block(&eb, Some(&keys), None).unwrap();
        }
        let reader = w.finish_with_sync(None, false).unwrap();
        assert!(reader.has_paged_index());

        // Corrupt the on-disk index bytes of the paged run so `paged_fence_cmp` reads invalid
        // key lengths during forward and reverse seeks.
        let mut raw = std::fs::read(&path).unwrap();
        let index_offset = u64::from_le_bytes(raw[24..32].try_into().unwrap()) as usize;
        let index_end = raw.len() - crate::exec::spill::RUN_FOOTER_LEN - 4;
        for b in &mut raw[index_offset + 4..index_end] {
            *b = 0xFF;
        }
        std::fs::write(&path, &raw).unwrap();

        let mut fwd = MergeCursor::new_for_range(
            Arc::clone(&schema),
            vec![MergeRunSource::OnDisk(Arc::clone(&reader))],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            8,
            &[],
            Some(&[]),
            None,
            mem.reserve("p7_2_corrupt_fwd", None),
        )
        .unwrap();
        let mut pfx = Vec::new();
        encode_value_ordered(&Value::VarBytes(b"k".to_vec()), true, false, &mut pfx);
        let mut mid = pfx.clone();
        encode_value_ordered(&Value::Timestamp(15_050), true, false, &mut mid);
        assert!(matches!(
            fwd.seek_range(&mid, None),
            Err(Error::SpillCorrupt { .. })
        ));

        let mut rev = ReverseMergeCursor::new(
            Arc::clone(&schema),
            vec![MergeRunSource::OnDisk(Arc::clone(&reader))],
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            mem.reserve("p7_2_corrupt_rev", None),
        )
        .unwrap();
        assert!(matches!(
            rev.seek_le(&pfx, Some(&mid), None, &cancelled),
            Err(Error::SpillCorrupt { .. })
        ));

        drop((fwd, rev, reader));
        assert_eq!(mem.used_bytes(), 0);
    }

    // 3. Cancellation during a long run of cancelled keys exits cleanly and releases memory.
    {
        let spill = Arc::new(SpillManager::ephemeral());
        let mem = Arc::new(MemoryManager::new(8 * 1024 * 1024, 0.75));
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            key_spec,
            1024 * 1024,
            Arc::clone(&mem),
            SpineBacking::ephemeral(Arc::clone(&spill)),
            16,
            None,
        )
        .unwrap();
        let pos_rows: Vec<_> = (0..512i64)
            .map(|i| (Some(b"c".as_slice()), Some(i), i, 1))
            .collect();
        let neg_rows: Vec<_> = (0..512i64)
            .map(|i| (Some(b"c".as_slice()), Some(i), i, -1))
            .collect();
        spine
            .insert_delta(&p7_2_make_temporal_batch(&schema, &pos_rows))
            .unwrap();
        spine
            .insert_delta(&p7_2_make_temporal_batch(&schema, &neg_rows))
            .unwrap();

        let snap = spine.snapshot();
        // Pre-cancelled seek checks.
        let cancel_flag = AtomicBool::new(true);
        assert!(matches!(
            snap.seek_le(&[], None, None, &cancel_flag),
            Err(Error::Cancelled)
        ));
        assert!(matches!(
            snap.seek_range_iter(&[], None, &cancel_flag),
            Err(Error::Cancelled)
        ));
        // Mid-scan cancellation inside ReverseMergeCursor & MergeCursor after positioning
        // over a long run of cancelled keys.
        let live_flag = AtomicBool::new(false);
        let mut rev = ReverseMergeCursor::new(
            Arc::clone(&schema),
            snap.runs().iter().map(SpineRun::to_merge_source).collect(),
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            mem.reserve("p7_2_cancel_rev", None),
        )
        .unwrap();
        rev.seek_reverse_range(&[], None, None, &live_flag).unwrap();
        live_flag.store(true, Ordering::Relaxed);
        assert!(matches!(
            rev.next_reverse_consolidated(true, false, &live_flag),
            Err(Error::Cancelled)
        ));
        live_flag.store(false, Ordering::Relaxed);
        let mut fwd = MergeCursor::new_for_range(
            Arc::clone(&schema),
            snap.runs().iter().map(SpineRun::to_merge_source).collect(),
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            16,
            &[],
            None,
            None,
            mem.reserve("p7_2_cancel_fwd", None),
        )
        .unwrap();
        live_flag.store(true, Ordering::Relaxed);
        assert!(matches!(fwd.next_batch(&live_flag), Err(Error::Cancelled)));

        drop((fwd, rev, snap, spine));
        assert_eq!(mem.used_bytes(), 0);
    }
}

// ---- RAM-only spines ----

fn ram_spine(limit: usize) -> (Arc<MemoryManager>, Arc<SpillManager>, ColumnarSpine) {
    let mem = Arc::new(MemoryManager::new(limit, 1.0));
    let spill = Arc::new(SpillManager::refusing(
        Arc::new(RunFdPool::default()),
        Arc::clone(&mem),
    ));
    let spine = ColumnarSpine::new(
        kv_schema(),
        SpineKeySpec::FullRow,
        limit,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::clone(&spill)),
        64,
        None,
    )
    .unwrap();
    assert!(spine.is_ram_only());
    (mem, spill, spine)
}

fn spillable_spine(budget: usize) -> (Arc<MemoryManager>, ColumnarSpine) {
    let mem = Arc::new(MemoryManager::new(64 << 20, 0.75));
    let spine = ColumnarSpine::new(
        kv_schema(),
        SpineKeySpec::FullRow,
        budget,
        Arc::clone(&mem),
        SpineBacking::ephemeral(Arc::new(SpillManager::ephemeral())),
        64,
        None,
    )
    .unwrap();
    (mem, spine)
}

/// Deterministic inserts, updates and deletes that keep about `keys` rows alive.
type ChurnRow = (Option<i64>, Option<String>, i64);

fn churn(seed: u64, keys: i64, steps: usize) -> Vec<Vec<ChurnRow>> {
    let mut state = seed | 1;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut live: std::collections::BTreeMap<i64, String> = Default::default();
    (0..steps)
        .map(|_| {
            let mut delta = Vec::new();
            for _ in 0..1 + next() % 5 {
                let k = (next() % keys as u64) as i64;
                if let Some(old) = live.remove(&k) {
                    delta.push((Some(k), Some(old), -1));
                }
                if !next().is_multiple_of(4) {
                    let v = format!("value-{}-{}", next() % 1000, "x".repeat((k % 40) as usize));
                    live.insert(k, v.clone());
                    delta.push((Some(k), Some(v), 1));
                }
            }
            delta
        })
        .collect()
}

fn insert_rows(spine: &mut ColumnarSpine, rows: &[(Option<i64>, Option<String>, i64)]) {
    let rows: Vec<_> = rows
        .iter()
        .map(|(k, v, w)| (*k, v.as_deref(), *w))
        .collect();
    if !rows.is_empty() {
        let batch = make_kv_batch(&kv_schema(), &rows);
        spine.insert_delta(&batch).unwrap();
    }
}

#[test]
fn a_ram_only_spine_holds_the_same_rows_as_a_spilling_one() {
    for seed in 1..=8 {
        let (mem, spill, mut ram) = ram_spine(32 << 20);
        let (_mem, mut disk) = spillable_spine(8 << 10);
        for (step, delta) in churn(seed * 7919, 300, 400).iter().enumerate() {
            insert_rows(&mut ram, delta);
            insert_rows(&mut disk, delta);
            if step % 57 == 0 {
                assert_eq!(drain_kv(&ram.snapshot()), drain_kv(&disk.snapshot()));
            }
            if step == 200 {
                assert!(ram.flush_all_to_disk(false).unwrap().is_empty());
                assert!(ram.stats().mem_runs <= 1);
            }
        }
        assert!(disk.stats().disk_runs > 0, "the other spine must spill");
        assert_eq!(drain_kv(&ram.snapshot()), drain_kv(&disk.snapshot()));
        assert_eq!(ram.stats().disk_runs, 0);
        assert_eq!(spill.files_refused(), 0);
        drop(ram);
        assert_eq!(mem.used_bytes(), 0);
    }
}

#[test]
fn a_ram_only_spine_merges_split_weights_exactly() {
    let (_, _, mut spine) = ram_spine(8 << 20);
    let schema = kv_schema();
    for w in [i64::MAX, i64::MAX, 5, i64::MIN, -3] {
        let batch = make_kv_batch(&schema, &[(Some(1), Some("a"), w), (Some(2), None, 1)]);
        spine.insert_delta(&batch).unwrap();
    }
    // One more than a scan can return, so it takes two rows until a later delta lowers it.
    spine.flush_all_to_disk(false).unwrap();
    assert_eq!(spine.published_runs.len(), 1);
    assert_eq!(spine.published_runs[0].row_count(), 3);
    let batch = make_kv_batch(&schema, &[(Some(1), Some("a"), -10)]);
    spine.insert_delta(&batch).unwrap();
    spine.flush_all_to_disk(false).unwrap();
    assert_eq!(
        drain_kv(&spine.snapshot()),
        vec![
            (Some(1), Some("a".into()), i64::MAX - 9),
            (Some(2), None, 5)
        ]
    );
}

#[test]
fn a_small_ram_only_spine_does_not_grow_with_its_history() {
    let (mem, spill, mut spine) = ram_spine(16 << 20);
    let mut most = 0;
    for (step, delta) in churn(42, 200, 12_000).iter().enumerate() {
        insert_rows(&mut spine, delta);
        if step > 1000 {
            most = most.max(mem.used_bytes());
        }
        assert!(spine.published_runs.len() <= RAM_MAX_RUNS);
    }
    spine.flush_all_to_disk(false).unwrap();
    let compact = mem.used_bytes();
    // Half again for later runs, and small fixed costs of up to a dozen runs.
    assert!(
        most <= compact * 2 + 32 * 1024,
        "{most} bytes at most, {compact} when compact"
    );
    assert_eq!(spill.files_refused(), 0);
}

#[test]
fn a_ram_only_spine_puts_off_merges_that_do_not_fit() {
    let (mem, _, mut spine) = ram_spine(4 << 20);
    let rows: Vec<_> = (0..1000)
        .map(|k| (Some(k), Some(format!("{k:0>100}")), 1))
        .collect();
    insert_rows(&mut spine, &rows);
    let SpineRun::InMemory(base) = spine.published_runs[0].clone() else {
        panic!("on disk")
    };
    // Leave room for deltas half as large as the state, but not for a second copy of it.
    let mut other = mem.reserve("other", None);
    other
        .try_grow(mem.limit_bytes() - mem.used_bytes() - 160_000)
        .unwrap();
    let mut refused = None;
    let mut inserted = 1000;
    for chunk in 0..200 {
        let rows: Vec<_> = (0..20)
            .map(|i| (Some(10_000 + chunk * 20 + i), Some("y".repeat(20)), 1))
            .collect();
        let rows: Vec<_> = rows
            .iter()
            .map(|(k, v, w)| (*k, v.as_deref(), *w))
            .collect();
        match spine.prepare_delta(&make_kv_batch(&kv_schema(), &rows)) {
            Ok(update) => {
                drop(spine.apply_prepared(update));
                inserted += 20;
            }
            Err(err) => {
                refused = Some(err);
                break;
            }
        }
    }
    assert!(
        matches!(refused, Some(Error::MemoryLimitExceeded { .. })),
        "{refused:?}"
    );
    assert!(has_run(&spine, &base));
    assert!(
        spine.total_mem_bytes > base.mem_bytes() * 3 / 2,
        "no merge was due"
    );
    // With room again, the same spine goes on.
    drop(other);
    assert_eq!(drain_kv(&spine.snapshot()).len(), inserted);
    insert_rows(&mut spine, &[(Some(-1), None, 1)]);
    assert!(!has_run(&spine, &base));
    assert_eq!(drain_kv(&spine.snapshot()).len(), inserted + 1);
}

#[test]
fn a_ram_only_spine_adopts_foreign_and_disk_runs() {
    let rows: Vec<_> = (0..500)
        .map(|k| (Some(k), Some(format!("row {k} {}", "z".repeat(30))), 1))
        .collect();
    for budget in [1usize << 20, 1024] {
        let (foreign, mut source) = spillable_spine(budget);
        insert_rows(&mut source, &rows);
        let on_disk = source.stats().disk_runs > 0;
        assert_eq!(on_disk, budget == 1024);

        let (mem, spill, mut spine) = ram_spine(8 << 20);
        let runs = source.snapshot().runs().to_vec();
        let update = spine.prepare_from_staged_runs(runs).unwrap();
        drop(spine.apply_prepared(update));
        let expected = drain_kv(&source.snapshot());
        drop(source);
        assert_eq!(foreign.used_bytes(), 0, "the source is free again");
        assert!(mem.used_bytes() > 0);
        assert_eq!(drain_kv(&spine.snapshot()), expected);

        // Its own runs stay as they are.
        let own = spine.snapshot().runs()[0].clone();
        let SpineRun::InMemory(own) = own else {
            panic!("on disk")
        };
        let adopted = spine
            .adopt_run(SpineRun::InMemory(Arc::clone(&own)))
            .unwrap();
        assert!(matches!(adopted, Some(SpineRun::InMemory(m)) if Arc::ptr_eq(&m, &own)));
        assert_eq!(spill.files_refused(), 0);
    }
}

#[test]
fn ram_staging_merges_many_batches_into_one_run() {
    let (mem, spill, spine) = ram_spine(32 << 20);
    let schema = kv_schema();
    let mut stager = spine.run_stager();
    for chunk in 0..300i64 {
        let rows: Vec<_> = (0..50)
            .map(|i| (Some((i * 7919 + chunk) % 5000), Some("v"), 1))
            .collect();
        let batch = make_kv_batch(&schema, &rows);
        let keys = SpineKeySpec::FullRow.encode_keys(&batch.batch).unwrap();
        stager.push(&batch, &keys).unwrap();
    }
    let runs = stager.finish().unwrap();
    assert_eq!(runs.len(), 1);
    let snap = SpineSnapshot::from_runs(schema, runs, Arc::clone(&mem), 64);
    assert_eq!(drain_kv(&snap).iter().map(|r| r.2).sum::<i64>(), 15_000);
    assert_eq!(spill.files_refused(), 0);
    drop(snap);
    assert_eq!(mem.used_bytes(), 0);
}

/// Every refused allocation of an update is a clean error or a merge put off, never a changed
/// spine or a lost row.
#[test]
fn a_ram_only_update_survives_the_refusal_of_any_allocation() {
    use crate::exec::spill::memory::refuse_nth_admission;
    let deltas = churn(99, 50, 40);
    let (last, before) = deltas.split_last().unwrap();
    let rows: Vec<_> = last
        .iter()
        .map(|(k, v, w)| (*k, v.as_deref(), *w))
        .collect();
    let batch = make_kv_batch(&kv_schema(), &rows);
    let (_mem, mut reference) = spillable_spine(8 << 20);
    deltas.iter().for_each(|d| insert_rows(&mut reference, d));
    let expected = drain_kv(&reference.snapshot());
    let mut completed = false;
    for n in 1..200 {
        let (_, _, mut spine) = ram_spine(8 << 20);
        before.iter().for_each(|d| insert_rows(&mut spine, d));
        let old = drain_kv(&spine.snapshot());
        let (result, label) = refuse_nth_admission(n, || spine.prepare_delta(&batch));
        match result {
            Ok(update) => {
                assert_eq!(drain_kv(&spine.snapshot()), old);
                drop(spine.apply_prepared(update));
            }
            Err(Error::MemoryLimitExceeded { .. }) => {
                assert_eq!(drain_kv(&spine.snapshot()), old, "{label:?}");
                spine.insert_delta(&batch).unwrap();
            }
            Err(err) => panic!("{label:?}: {err}"),
        }
        assert_eq!(drain_kv(&spine.snapshot()), expected, "{label:?}");
        if label.is_none() {
            completed = true;
            break;
        }
    }
    assert!(completed);
}

/// Whether `spine` still holds the very run `base`.
fn has_run(spine: &ColumnarSpine, base: &Arc<MemSpineRun>) -> bool {
    let runs = spine.published_runs.iter();
    runs.clone()
        .any(|run| matches!(run, SpineRun::InMemory(r) if Arc::ptr_eq(r, base)))
}

/// A RAM-only spine with `rows` rows in one run, and that run.
fn ram_spine_with_base(rows: i64) -> (ColumnarSpine, Arc<MemSpineRun>) {
    let (_, _, mut spine) = ram_spine(32 << 20);
    let rows: Vec<_> = (0..rows)
        .map(|k| (Some(k), Some(format!("row {k}")), 1))
        .collect();
    insert_rows(&mut spine, &rows);
    let SpineRun::InMemory(base) = spine.published_runs[0].clone() else {
        panic!("on disk")
    };
    (spine, base)
}

/// What an update of row `k` does to the state.
fn update_row(k: i64) -> [ChurnRow; 2] {
    [
        (Some(k), Some(format!("row {k}")), -1),
        (Some(k), Some(format!("new {k}")), 1),
    ]
}

#[test]
fn a_few_changes_never_rewrite_a_large_run() {
    let (mut spine, base) = ram_spine_with_base(10_000);
    assert!(spine.levels[0].is_empty(), "the large run is in no level");
    let mut rewritten = None;
    for k in 0..10_000 {
        insert_rows(&mut spine, &update_row(k));
        assert!(spine.published_runs.len() <= 1 + 3 * 6);
        if !has_run(&spine, &base) {
            rewritten = Some(k);
            break;
        }
    }
    // Each update adds two rows, so that is half of the large run, less what small runs cost.
    let rewritten = rewritten.expect("many changes do rewrite it");
    assert!((1_500..=2_600).contains(&rewritten), "after {rewritten}");
    assert_eq!(spine.published_runs.len(), 1);
    assert_eq!(drain_kv(&spine.snapshot()).len(), 10_000);
}

#[test]
fn merges_of_many_spines_are_spread_over_commits() {
    const SPINES: usize = 16;
    let mut spines: Vec<_> = (0..SPINES).map(|_| ram_spine_with_base(8_000)).collect();
    let (_, mut reference) = spillable_spine(8 << 20);
    let rows: Vec<_> = (0..8_000)
        .map(|k| (Some(k), Some(format!("row {k}")), 1))
        .collect();
    insert_rows(&mut reference, &rows);
    // Bytes that each commit merged: with the budget, and what all spines at once would take.
    let (mut most, mut largest_merge, mut put_off) = (0, 0, 0);
    for k in 0..1_100 {
        insert_rows(&mut reference, &update_row(k));
        let budget = CommitMergeBudget::start();
        let mut merged = 0;
        for (spine, _) in &mut spines {
            let before: Vec<_> = spine.levels.iter().map(Vec::len).collect();
            let old = spine.snapshot();
            insert_rows(spine, &update_row(k));
            // Runs that are gone were merged. Those of up to 64 KiB do not count.
            let gone: usize = old
                .runs()
                .iter()
                .filter(|run| matches!(run, SpineRun::InMemory(r) if !has_run(spine, r)))
                .map(SpineRun::mem_bytes)
                .sum();
            if gone > 128 << 10 {
                merged += gone;
                largest_merge = largest_merge.max(gone);
            }
            put_off += usize::from(
                before.iter().skip(1).any(|&runs| runs >= LEVEL_FANOUT) && gone < 64 << 10,
            );
            assert!(spine.published_runs.len() < RAM_MAX_RUNS);
        }
        drop(budget);
        most = most.max(merged);
    }
    assert!(largest_merge > 0 && put_off > 0);
    assert!(
        most <= (1 << 20) + largest_merge,
        "one commit merged {most} bytes, the largest merge has {largest_merge}"
    );
    assert!(most < SPINES * largest_merge / 2);
    let expected = drain_kv(&reference.snapshot());
    for (spine, base) in &spines {
        assert!(has_run(spine, base));
        assert_eq!(drain_kv(&spine.snapshot()), expected);
    }
}

#[test]
fn a_spine_that_never_gets_its_turn_merges_before_it_has_too_many_runs() {
    let (mut spine, _) = ram_spine_with_base(20_000);
    let mut most = 0;
    for commit in 0..60 {
        let budget = CommitMergeBudget::start();
        // Another view has used up the whole budget.
        CommitMergeBudget::spend(usize::MAX);
        let rows: Vec<_> = (0..400)
            .map(|i| (Some(100_000 + commit * 400 + i), Some("x".repeat(50)), 1))
            .collect();
        insert_rows(&mut spine, &rows);
        drop(budget);
        most = most.max(spine.published_runs.len());
        assert!(
            spine.levels[0].len() < LEVEL_FANOUT,
            "optimistic commits need room"
        );
    }
    assert!((LEVEL_FANOUT + 1..RAM_MAX_RUNS).contains(&most), "{most}");
    assert_eq!(drain_kv(&spine.snapshot()).len(), 20_000 + 60 * 400);
}

#[test]
fn a_spine_with_too_many_runs_merges_only_its_smallest_full_level() {
    let (spine, base) = ram_spine_with_base(20_000);
    let run = |i: i64| {
        let rows: Vec<_> = (0..200).map(|k| (Some(i * 200 + k), None, 1)).collect();
        let run = spine.build_mem_run(&make_kv_batch(&kv_schema(), &rows));
        SpineRun::InMemory(run.unwrap().unwrap())
    };
    let levels = |small: i64, large: i64| {
        vec![
            Vec::new(),
            (0..small).map(run).collect::<Vec<_>>(),
            (0..large).map(run).collect(),
            vec![SpineRun::InMemory(Arc::clone(&base))],
        ]
    };
    let settle = |mut levels: Vec<Vec<SpineRun>>| {
        let merges = spine.settle_ram_levels(&mut levels).unwrap();
        (merges, levels.iter().map(Vec::len).collect::<Vec<_>>())
    };
    let _budget = CommitMergeBudget::start();
    CommitMergeBudget::spend(usize::MAX);
    assert_eq!(settle(levels(6, 6)), (0, vec![0, 6, 6, 1]));
    assert_eq!(settle(levels(12, 12)), (1, vec![0, 0, 13, 1]));
    // One level is not enough here.
    assert_eq!(settle(levels(4, 27)), (2, vec![0, 0, 0, 2]));
}

#[test]
fn a_window_reads_no_more_rows_at_once_than_it_needs() {
    let (mut spine, _) = ram_spine_with_base(500);
    insert_rows(&mut spine, &update_row(3));
    let cancelled = AtomicBool::new(false);
    let snapshot = spine.snapshot();
    assert_eq!(snapshot.run_count(), 2, "the scan has to merge");
    for (offset, limit, rows) in [(1, 2, 3), (0, 1, 1), (10, 1000, 64), (0, usize::MAX, 64)] {
        let mut window = snapshot
            .positive_range_iter(offset, limit, &cancelled)
            .unwrap();
        let batch = window.inner.next_payload_batch().unwrap().unwrap();
        assert_eq!(batch.num_rows(), rows, "OFFSET {offset} LIMIT {limit}");
    }
}
