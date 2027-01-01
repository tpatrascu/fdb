use super::*;
use crate::exec::spill::{MemoryManager, SpillManager};
use crate::sql::binder::{AggKind, WindowFrameSpec, WindowFuncKind};
use crate::sql::expr::BinaryOp;
use crate::sql::ir::MirAggExpr;
use crate::types::ColumnDef;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct TestDir(PathBuf);
impl TestDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "fdb_dbsp_circuit_test_{}_{}_{n}",
            label,
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn make_factory(mem_limit: usize, spine_budget: usize) -> (TestDir, SpineFactory) {
    let dir = TestDir::new("factory");
    let mem = Arc::new(MemoryManager::new(mem_limit, 0.75));
    let spill = Arc::new(SpillManager::open_for_database(&dir.0, None, None).unwrap());
    let factory = SpineFactory::ephemeral(mem, spill, spine_budget, 64, None);
    (dir, factory)
}

fn snap_to_multiset(snap: &SpineSnapshot) -> BTreeMap<Vec<crate::types::OrdValue>, i64> {
    let cancelled = AtomicBool::new(false);
    let mut iter = snap.scan_all(&cancelled).unwrap();
    let mut map = BTreeMap::new();
    while let Some(eb) = iter.next_payload_batch().unwrap() {
        let ws = eb.weights_slice();
        for r in 0..eb.num_rows() {
            let w = ws.map_or(1i64, |s| s[r]);
            let vals: Vec<crate::types::OrdValue> =
                crate::dbsp::ops::extract_row_values(&eb.batch, r)
                    .unwrap()
                    .into_iter()
                    .map(crate::types::OrdValue)
                    .collect();
            *map.entry(vals).or_insert(0) += w;
        }
    }
    map.retain(|_, w| *w != 0);
    map
}

fn make_batch(schema: &SchemaRef, rows: &[(Vec<Value>, i64)]) -> ExecBatch {
    if rows.is_empty() {
        return ExecBatch::empty(Arc::clone(schema));
    }
    let val_rows: Vec<Vec<Value>> = rows.iter().map(|(r, _)| r.clone()).collect();
    let ws: Vec<i64> = rows.iter().map(|(_, w)| *w).collect();
    let rb = rows_to_record_batch(schema, &val_rows).unwrap();
    ExecBatch::with_weights(rb, Int64Array::from(ws)).unwrap()
}

fn batch_to_snap(factory: &SpineFactory, eb: &ExecBatch) -> SpineSnapshot {
    let mut cons = factory.create_temp_consolidator(eb.schema());
    cons.push_batch(eb).unwrap();
    cons.finish().unwrap()
}

#[test]
fn a3_operator_inputs_and_zero_limit_respect_their_contracts() {
    use crate::exec::spill::SortKeyDir;
    let (_dir, factory) = make_factory(8 << 20, 1 << 20);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "x",
        ArrowDataType::Int64,
        false,
    )]));
    let input = make_batch(
        &schema,
        &[(vec![Value::Int64(4)], 1), (vec![Value::Int64(9)], 1)],
    );
    let mut sorted = factory
        .create_spine(
            schema.clone(),
            SpineKeySpec::SortPrefix {
                prefix_cols: vec![(
                    0,
                    SortKeyDir {
                        asc: false,
                        nulls_first: true,
                    },
                )],
                prefix_types: vec![DataType::Int64],
                append_row_tiebreaker: true,
            },
        )
        .unwrap();
    sorted.insert_delta(&input).unwrap();
    let delta = sorted.snapshot();
    let mut distinct = SpineDistinctOp::new(schema.clone(), &factory);
    for expected in [2, 0] {
        let step = distinct.prepare_step(&delta, &factory).unwrap();
        let (out, _) = distinct.apply_prepared(step);
        assert_eq!(snap_to_multiset(&out).len(), expected);
    }
    let mut outer = SpineOuterJoinOp::new(
        schema.clone(),
        schema.clone(),
        JoinKeySpec::empty(),
        vec![],
        &factory,
    );
    let empty = batch_to_snap(&factory, &ExecBatch::empty(schema.clone()));
    let step = outer.prepare_step(&delta, &empty, &factory).unwrap();
    let (out, _) = outer.apply_prepared(step);
    assert!(out.schema().field(1).is_nullable());
    assert_eq!(snap_to_multiset(&out).len(), 2);
    assert!(matches!(
        SpineGroupByOp::new(
            schema.clone(),
            schema.clone(),
            vec![],
            vec![DataType::Int64],
            vec![],
            &factory
        ),
        Err(Error::InvalidSchema(_))
    ));
    let expr = VecExpr::Binary {
        left: Box::new(VecExpr::Literal(Value::Int64(1))),
        op: BinaryOp::Div,
        right: Box::new(VecExpr::Literal(Value::Int64(0))),
    };
    let mut top = SpineTopKOp::new(
        schema,
        vec![SortKeySpec {
            expr,
            asc: true,
            nulls_first: false,
        }],
        0,
        5,
        &factory,
    );
    let step = top.prepare_step(&delta, &factory).unwrap();
    assert!(top.apply_prepared(step).0.is_physically_empty());
}

#[test]
fn distinct_op_tracks_negative_weights_and_rejects_overflow_without_mutating() {
    let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        ArrowDataType::Int64,
        true,
    )]));
    let mut op = SpineDistinctOp::new(Arc::clone(&schema), &factory);

    // Insert k=1 (w=2), k=2 (w=-1, like EXCEPT right side).
    let d1 = batch_to_snap(
        &factory,
        &make_batch(
            &schema,
            &[(vec![Value::Int64(1)], 2), (vec![Value::Int64(2)], -1)],
        ),
    );
    let s1 = op.prepare_step(&d1, &factory).unwrap();
    let (out1, _) = op.apply_prepared(s1);
    assert_eq!(
        snap_to_multiset(&out1),
        BTreeMap::from([(vec![crate::types::OrdValue(Value::Int64(1))], 1)])
    );

    // Add k=2 (w=+1): net weight goes -1 -> 0, STILL not emitted!
    let d2 = batch_to_snap(
        &factory,
        &make_batch(&schema, &[(vec![Value::Int64(2)], 1)]),
    );
    let s2 = op.prepare_step(&d2, &factory).unwrap();
    let (out2, _) = op.apply_prepared(s2);
    assert!(snap_to_multiset(&out2).is_empty());

    // Add k=2 (w=+1): net weight goes 0 -> +1 -> emits +1!
    let d3 = batch_to_snap(
        &factory,
        &make_batch(&schema, &[(vec![Value::Int64(2)], 1)]),
    );
    let s3 = op.prepare_step(&d3, &factory).unwrap();
    let (out3, _) = op.apply_prepared(s3);
    assert_eq!(
        snap_to_multiset(&out3),
        BTreeMap::from([(vec![crate::types::OrdValue(Value::Int64(2))], 1)])
    );

    // Overflow on k=1 (2 + i64::MAX) fails in prepare_step without mutating live spine!
    let d_ovf = batch_to_snap(
        &factory,
        &make_batch(&schema, &[(vec![Value::Int64(1)], i64::MAX)]),
    );
    assert!(op.prepare_step(&d_ovf, &factory).is_err());

    // Verify live spine still has exact weight 2 for k=1 by retracting -2 -> emits -1.
    let d4 = batch_to_snap(
        &factory,
        &make_batch(&schema, &[(vec![Value::Int64(1)], -2)]),
    );
    let s4 = op.prepare_step(&d4, &factory).unwrap();
    let (out4, _) = op.apply_prepared(s4);
    assert_eq!(
        snap_to_multiset(&out4),
        BTreeMap::from([(vec![crate::types::OrdValue(Value::Int64(1))], -1)])
    );
}

#[test]
fn outer_and_semi_anti_joins_handle_nulls_residuals_and_simultaneous_updates() {
    let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
    let l_schema = Arc::new(Schema::new(vec![
        Field::new("lk", ArrowDataType::Int64, true),
        Field::new("lv", ArrowDataType::Int64, true),
    ]));
    let r_schema = Arc::new(Schema::new(vec![
        Field::new("rk", ArrowDataType::Int64, true),
        Field::new("rv", ArrowDataType::Int64, true),
    ]));
    let key_spec = JoinKeySpec {
        left_exprs: vec![VecExpr::Column {
            index: 0,
            name: "lk".into(),
            data_type: DataType::Int64,
        }],
        right_exprs: vec![VecExpr::Column {
            index: 0,
            name: "rk".into(),
            data_type: DataType::Int64,
        }],
        null_safe: vec![false],
        bloom_types: Some(vec![DataType::Int64]),
    };
    // Residual: lv < rv (cols 1 and 3 in joined schema)
    let residual = vec![VecExpr::Binary {
        left: Box::new(VecExpr::Column {
            index: 1,
            name: "lv".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Lt,
        right: Box::new(VecExpr::Column {
            index: 3,
            name: "rv".into(),
            data_type: DataType::Int64,
        }),
    }];

    let mut left_op = SpineOuterJoinOp::new(
        Arc::clone(&l_schema),
        Arc::clone(&r_schema),
        key_spec.clone(),
        residual.clone(),
        &factory,
    );
    let mut anti_op = SpineSemiJoinOp::new(
        JoinKind::Anti,
        Arc::clone(&l_schema),
        Arc::clone(&r_schema),
        key_spec,
        residual,
        &factory,
    )
    .unwrap();

    let dl1 = batch_to_snap(
        &factory,
        &make_batch(
            &l_schema,
            &[
                (vec![Value::Int64(1), Value::Int64(10)], 2), // duplicate left row
                (vec![Value::Int64(1), Value::Int64(50)], 1),
                (vec![Value::Null, Value::Int64(5)], 1), // NULL join key
            ],
        ),
    );
    let dr1 = batch_to_snap(
        &factory,
        &make_batch(&r_schema, &[(vec![Value::Int64(1), Value::Int64(20)], 1)]),
    );

    let ls1 = left_op.prepare_step(&dl1, &dr1, &factory).unwrap();
    let (lo1, _) = left_op.apply_prepared(ls1);
    let as1 = anti_op.prepare_step(&dl1, &dr1, &factory).unwrap();
    let (ao1, _) = anti_op.apply_prepared(as1);

    // (1, 10) matches (1, 20) with w=2; (1, 50) & (NULL, 5) are unmatched!
    let lo1_map = snap_to_multiset(&lo1);
    assert_eq!(lo1_map.len(), 3);
    assert_eq!(
        lo1_map[&vec![
            crate::types::OrdValue(Value::Int64(1)),
            crate::types::OrdValue(Value::Int64(10)),
            crate::types::OrdValue(Value::Int64(1)),
            crate::types::OrdValue(Value::Int64(20)),
        ]],
        2
    );
    assert_eq!(
        lo1_map[&vec![
            crate::types::OrdValue(Value::Int64(1)),
            crate::types::OrdValue(Value::Int64(50)),
            crate::types::OrdValue(Value::Null),
            crate::types::OrdValue(Value::Null),
        ]],
        1
    );
    assert_eq!(
        lo1_map[&vec![
            crate::types::OrdValue(Value::Null),
            crate::types::OrdValue(Value::Int64(5)),
            crate::types::OrdValue(Value::Null),
            crate::types::OrdValue(Value::Null),
        ]],
        1
    );
    let ao1_map = snap_to_multiset(&ao1);
    assert_eq!(ao1_map.len(), 2);

    // Now simultaneously delete (1, 20) from right AND delete 1 copy of (1, 10) from left!
    let dl2 = batch_to_snap(
        &factory,
        &make_batch(&l_schema, &[(vec![Value::Int64(1), Value::Int64(10)], -1)]),
    );
    let dr2 = batch_to_snap(
        &factory,
        &make_batch(&r_schema, &[(vec![Value::Int64(1), Value::Int64(20)], -1)]),
    );
    let ls2 = left_op.prepare_step(&dl2, &dr2, &factory).unwrap();
    let (lo2, _) = left_op.apply_prepared(ls2);
    let as2 = anti_op.prepare_step(&dl2, &dr2, &factory).unwrap();
    let (ao2, _) = anti_op.apply_prepared(as2);

    // Net delta for Left: retract 2*(1,10,1,20) and insert 1*(1,10,NULL,NULL).
    let lo2_map = snap_to_multiset(&lo2);
    assert_eq!(
        lo2_map[&vec![
            crate::types::OrdValue(Value::Int64(1)),
            crate::types::OrdValue(Value::Int64(10)),
            crate::types::OrdValue(Value::Int64(1)),
            crate::types::OrdValue(Value::Int64(20)),
        ]],
        -2
    );
    assert_eq!(
        lo2_map[&vec![
            crate::types::OrdValue(Value::Int64(1)),
            crate::types::OrdValue(Value::Int64(10)),
            crate::types::OrdValue(Value::Null),
            crate::types::OrdValue(Value::Null),
        ]],
        1
    );
    // Net delta for Anti: +1*(1, 10) enters Anti result!
    let ao2_map = snap_to_multiset(&ao2);
    assert_eq!(
        ao2_map,
        BTreeMap::from([(
            vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(10)),
            ],
            1
        )])
    );
}

#[test]
fn groupby_op_exact_float_retraction_distinct_extrema_and_overflow_non_mutation() {
    let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
    let in_schema = Arc::new(Schema::new(vec![
        Field::new("g", ArrowDataType::Int64, true),
        Field::new("x", ArrowDataType::Int64, true),
        Field::new("f", ArrowDataType::Float64, true),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("g", ArrowDataType::Int64, true),
        Field::new("cnt", ArrowDataType::Int64, true),
        Field::new("sum_x", ArrowDataType::Int64, true),
        Field::new("sum_dist_x", ArrowDataType::Int64, true),
        Field::new("min_x", ArrowDataType::Int64, true),
        Field::new("max_x", ArrowDataType::Int64, true),
        Field::new("sum_f", ArrowDataType::Float64, true),
    ]));
    let col_x = VecExpr::Column {
        index: 1,
        name: "x".into(),
        data_type: DataType::Int64,
    };
    let col_f = VecExpr::Column {
        index: 2,
        name: "f".into(),
        data_type: DataType::Float64,
    };
    let mut op = SpineGroupByOp::new(
        Arc::clone(&in_schema),
        Arc::clone(&out_schema),
        vec![VecExpr::Column {
            index: 0,
            name: "g".into(),
            data_type: DataType::Int64,
        }],
        vec![DataType::Int64],
        vec![
            VecAggSpec {
                kind: AggKind::CountStar,
                args: Vec::new(),
                filter: None,
                distinct: false,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            },
            VecAggSpec {
                kind: AggKind::Sum,
                args: vec![col_x.clone()],
                filter: None,
                distinct: false,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            },
            VecAggSpec {
                kind: AggKind::Sum,
                args: vec![col_x.clone()],
                filter: None,
                distinct: true,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            },
            VecAggSpec {
                kind: AggKind::Min,
                args: vec![col_x.clone()],
                filter: None,
                distinct: false,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            },
            VecAggSpec {
                kind: AggKind::Max,
                args: vec![col_x],
                filter: None,
                distinct: false,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            },
            VecAggSpec {
                kind: AggKind::Sum,
                args: vec![col_f],
                filter: None,
                distinct: false,
                output_type: DataType::Float64,
                key_type: None,
                order_by: Vec::new(),
            },
        ],
        &factory,
    )
    .unwrap();

    // Insert 1e300, 1.0, NaN, and duplicate x=5 -> then retract 1e300 & NaN -> exact 1.0 recovered!
    let d1 = batch_to_snap(
        &factory,
        &make_batch(
            &in_schema,
            &[
                (
                    vec![Value::Int64(1), Value::Int64(5), Value::Float64(1e300)],
                    1,
                ),
                (
                    vec![Value::Int64(1), Value::Int64(5), Value::Float64(1.0)],
                    1,
                ),
                (
                    vec![Value::Int64(1), Value::Int64(10), Value::Float64(f64::NAN)],
                    1,
                ),
            ],
        ),
    );
    let s1 = op.prepare_step(&d1, &factory).unwrap();
    let (out1, _) = op.apply_prepared(s1);
    let m1 = snap_to_multiset(&out1);
    assert_eq!(m1.len(), 1);
    let row1 = m1.keys().next().unwrap();
    assert_eq!(row1[1].0, Value::Int64(3)); // cnt
    assert_eq!(row1[2].0, Value::Int64(20)); // sum_x
    assert_eq!(row1[3].0, Value::Int64(15)); // sum_dist_x (5 + 10)
    assert_eq!(row1[4].0, Value::Int64(5)); // min_x
    assert_eq!(row1[5].0, Value::Int64(10)); // max_x
    assert!(matches!(row1[6].0, Value::Float64(v) if v.is_nan()));

    // Overflow attempt must fail without mutating state!
    let d_ovf = batch_to_snap(
        &factory,
        &make_batch(
            &in_schema,
            &[(
                vec![Value::Int64(1), Value::Int64(i64::MAX), Value::Float64(0.0)],
                1,
            )],
        ),
    );
    assert!(op.prepare_step(&d_ovf, &factory).is_err());

    // Retract 1e300 and NaN (x=10): sum_f must recover exact 1.0, max_x drops to 5, sum_dist_x drops to 5!
    let d2 = batch_to_snap(
        &factory,
        &make_batch(
            &in_schema,
            &[
                (
                    vec![Value::Int64(1), Value::Int64(5), Value::Float64(1e300)],
                    -1,
                ),
                (
                    vec![Value::Int64(1), Value::Int64(10), Value::Float64(f64::NAN)],
                    -1,
                ),
            ],
        ),
    );
    let s2 = op.prepare_step(&d2, &factory).unwrap();
    let (out2, _) = op.apply_prepared(s2);
    let m2 = snap_to_multiset(&out2);
    assert_eq!(m2.len(), 2); // -1 old row, +1 new row
    let inserted = m2.iter().find(|(_, w)| **w == 1).unwrap().0;
    assert_eq!(inserted[1].0, Value::Int64(1));
    assert_eq!(inserted[2].0, Value::Int64(5));
    assert_eq!(inserted[3].0, Value::Int64(5));
    assert_eq!(inserted[4].0, Value::Int64(5));
    assert_eq!(inserted[5].0, Value::Int64(5));
    assert_eq!(inserted[6].0, Value::Float64(1.0));
}

fn assert_hard_denial<T>(
    label: &'static str,
    outcome: (Result<T>, Option<crate::exec::spill::memory::HardDenial>),
) {
    let (result, denial) = outcome;
    let denial = denial.unwrap_or_else(|| panic!("{label} was never admitted"));
    match result {
        Err(Error::MemoryLimitExceeded { .. }) => {}
        Err(error) => panic!("{label}: {error}"),
        Ok(_) => panic!("{label}: admitted after a hard denial"),
    }
    assert!(denial.refusals >= 1, "{label}: {denial:?}");
    assert_eq!(denial.allocations_after, 0, "{label}: {denial:?}");
}

/// A1.1 probe (c)(ii): a wide `MAX` transition refused at either finalize admission fails
/// without allocating, leaves no charge behind, and the same delta applies exactly later.
#[test]
fn refused_wide_max_transition_allocates_nothing_and_retries_exactly() {
    use crate::exec::spill::memory::deny_from_label;

    let in_schema = Arc::new(Schema::new(vec![
        Field::new("g", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, true),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("g", ArrowDataType::Int64, false),
        Field::new("max_v", ArrowDataType::Utf8View, true),
    ]));
    let make_op = |factory: &SpineFactory| {
        SpineGroupByOp::new(
            Arc::clone(&in_schema),
            Arc::clone(&out_schema),
            vec![VecExpr::Column {
                index: 0,
                name: "g".into(),
                data_type: DataType::Int64,
            }],
            vec![DataType::Int64],
            vec![VecAggSpec {
                kind: AggKind::Max,
                args: vec![VecExpr::Column {
                    index: 1,
                    name: "v".into(),
                    data_type: DataType::VarChar,
                }],
                filter: None,
                distinct: false,
                output_type: DataType::VarChar,
                key_type: None,
                order_by: Vec::new(),
            }],
            factory,
        )
        .unwrap()
    };
    let wide = |fill: char| Value::VarChar(fill.to_string().repeat(64 * 1024));
    let seed = [(vec![Value::Int64(1), wide('a')], 1)];
    // A strictly greater wide value replaces the cached extremum.
    let delta = [(vec![Value::Int64(1), wide('b')], 1)];
    for label in ["dbsp_agg_state_transition", "dbsp_agg_out_transition"] {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let mut op = make_op(&factory);
        let mut reference = make_op(&factory);
        let d1 = batch_to_snap(&factory, &make_batch(&in_schema, &seed));
        for op in [&mut op, &mut reference] {
            let (out, retired) = op.apply_prepared(op.prepare_step(&d1, &factory).unwrap());
            drop((out, retired));
        }
        drop(d1);
        let d2 = batch_to_snap(&factory, &make_batch(&in_schema, &delta));
        let expected = {
            let (out, _) = reference.apply_prepared(reference.prepare_step(&d2, &factory).unwrap());
            snap_to_multiset(&out)
        };
        assert_eq!(expected.len(), 2);

        let used = factory.memory.used_bytes();
        assert_hard_denial(
            label,
            deny_from_label(label, || op.prepare_step(&d2, &factory)),
        );
        assert_eq!(factory.memory.used_bytes(), used, "{label}");

        let (out, retired) = op.apply_prepared(op.prepare_step(&d2, &factory).unwrap());
        assert_eq!(snap_to_multiset(&out), expected, "{label}");
        drop((out, retired, d2, op, reference));
        assert_eq!(factory.memory.used_bytes(), 0, "{label}");
    }
}

/// A refused old-state read releases the step's own buffered transitions and retries once.
/// Found by the 8 MiB DBSP benchmark, where the lookup was 5 KiB short while the group-by
/// held about 220 KiB of buffered transitions.
#[test]
fn refused_old_state_lookup_releases_buffered_transitions_and_retries() {
    use crate::exec::spill::memory::{record_admission_sites, refuse_nth_admission};

    let in_schema = Arc::new(Schema::new(vec![
        Field::new("g", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, true),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("g", ArrowDataType::Int64, false),
        Field::new("max_v", ArrowDataType::Utf8View, true),
        Field::new("cnt", ArrowDataType::Int64, false),
    ]));
    let make_op = |factory: &SpineFactory| {
        SpineGroupByOp::new(
            Arc::clone(&in_schema),
            Arc::clone(&out_schema),
            vec![VecExpr::Column {
                index: 0,
                name: "g".into(),
                data_type: DataType::Int64,
            }],
            vec![DataType::Int64],
            vec![
                VecAggSpec {
                    kind: AggKind::Max,
                    args: vec![VecExpr::Column {
                        index: 1,
                        name: "v".into(),
                        data_type: DataType::VarChar,
                    }],
                    filter: None,
                    distinct: false,
                    output_type: DataType::VarChar,
                    key_type: None,
                    order_by: Vec::new(),
                },
                VecAggSpec {
                    kind: AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    output_type: DataType::Int64,
                    key_type: None,
                    order_by: Vec::new(),
                },
            ],
            factory,
        )
        .unwrap()
    };
    // Wide cached maxima make the persisted group states span several disk blocks.
    let value =
        |g: i64, tag: char| Value::VarChar(format!("{g:04}{}", tag.to_string().repeat(4096)));
    const GROUPS: i64 = 256;
    let seed: Vec<_> = (0..GROUPS)
        .map(|g| (vec![Value::Int64(g), value(g, 'a')], 1))
        .collect();
    let delta: Vec<_> = (0..GROUPS)
        .map(|g| (vec![Value::Int64(g), value(g, 'b')], 1))
        .collect();
    let (_dir, factory) = make_factory(8 * 1024 * 1024, 64 * 1024);
    let mut op = make_op(&factory);
    let mut reference = make_op(&factory);
    let d1 = batch_to_snap(&factory, &make_batch(&in_schema, &seed));
    for op in [&mut op, &mut reference] {
        drop(op.apply_prepared(op.prepare_step(&d1, &factory).unwrap()));
        op.flush_to_disk(false).unwrap();
    }
    drop(d1);
    let d2 = batch_to_snap(&factory, &make_batch(&in_schema, &delta));
    let (step, sites) = record_admission_sites(|| reference.prepare_step(&d2, &factory));
    let expected = snap_to_multiset(step.unwrap().out_delta());
    assert_eq!(expected.len() as i64, 2 * GROUPS);
    for phase in ["old_state_lookup", "extremum_probe"] {
        let reads: Vec<usize> = sites
            .iter()
            .enumerate()
            .filter(|(_, site)| site.label == "merge_disk_block" && site.phase == phase)
            .map(|(nth, _)| nth)
            .collect();
        assert!(reads.len() > 1, "{phase}: {reads:?}");
        // The last read follows groups that buffered their transitions.
        let nth = *reads.last().unwrap();
        let used = factory.memory.used_bytes();
        let (step, fired) = refuse_nth_admission(nth, || op.prepare_step(&d2, &factory));
        assert_eq!(fired, Some("merge_disk_block"), "{phase}");
        let step = step.unwrap_or_else(|error| panic!("{phase}: {error}"));
        assert_eq!(snap_to_multiset(step.out_delta()), expected, "{phase}");
        drop(step);
        assert_eq!(factory.memory.used_bytes(), used, "{phase}");
    }
    let (out, _) = op.apply_prepared(op.prepare_step(&d2, &factory).unwrap());
    assert_eq!(snap_to_multiset(&out), expected);
}

/// A1.1 probe (c)(iii): a long window partition prefix refused while the touched prefixes
/// are collected, or while one is copied for replay, fails without allocating, and the
/// same delta applies exactly later.
#[test]
fn refused_long_window_prefix_allocates_nothing_and_retries_exactly() {
    use crate::exec::spill::memory::deny_from_label;

    let in_schema = Arc::new(Schema::new(vec![
        Field::new("p", ArrowDataType::Utf8View, true),
        Field::new("o", ArrowDataType::Int64, true),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("p", ArrowDataType::Utf8View, true),
        Field::new("o", ArrowDataType::Int64, true),
        Field::new("rn", ArrowDataType::Int64, true),
    ]));
    let make_op = |factory: &SpineFactory| {
        SpineWindowOp::new(
            Arc::clone(&in_schema),
            Arc::clone(&out_schema),
            vec![VecExpr::Column {
                index: 0,
                name: "p".into(),
                data_type: DataType::VarChar,
            }],
            vec![SortKeySpec {
                expr: VecExpr::Column {
                    index: 1,
                    name: "o".into(),
                    data_type: DataType::Int64,
                },
                asc: true,
                nulls_first: false,
            }],
            vec![VecWindowFunc {
                func: WindowFuncKind::RowNumber,
                args: vec![],
                frame: WindowFrameSpec {
                    units: WindowFrameUnits::Range,
                    start: WindowFrameBoundSpec::UnboundedPreceding,
                    end: WindowFrameBoundSpec::CurrentRow,
                },
                output_type: DataType::Int64,
            }],
            factory,
        )
        .unwrap()
    };
    let partition = |fill: char| Value::VarChar(fill.to_string().repeat(32 * 1024));
    let seed: Vec<_> = ['a', 'b']
        .into_iter()
        .flat_map(|fill| (1..=3).map(move |o| (vec![partition(fill), Value::Int64(o)], 1)))
        .collect();
    // Touch both long partitions: one row moves every row number in `a`, one retracts in `b`.
    let delta = [
        (vec![partition('a'), Value::Int64(0)], 1),
        (vec![partition('b'), Value::Int64(2)], -1),
    ];
    for label in ["dbsp_window_prefixes", "dbsp_window_part_prefix"] {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        let mut op = make_op(&factory);
        let mut reference = make_op(&factory);
        let d1 = batch_to_snap(&factory, &make_batch(&in_schema, &seed));
        for op in [&mut op, &mut reference] {
            let (out, retired) = op.apply_prepared(op.prepare_step(&d1, &factory).unwrap());
            drop((out, retired));
        }
        drop(d1);
        let d2 = batch_to_snap(&factory, &make_batch(&in_schema, &delta));
        let expected = {
            let (out, _) = reference.apply_prepared(reference.prepare_step(&d2, &factory).unwrap());
            snap_to_multiset(&out)
        };
        assert!(expected.len() >= 8, "{expected:?}");

        let used = factory.memory.used_bytes();
        assert_hard_denial(
            label,
            deny_from_label(label, || op.prepare_step(&d2, &factory)),
        );
        assert_eq!(factory.memory.used_bytes(), used, "{label}");

        let (out, retired) = op.apply_prepared(op.prepare_step(&d2, &factory).unwrap());
        assert_eq!(snap_to_multiset(&out), expected, "{label}");
        drop((out, retired, d2, op, reference));
        assert_eq!(factory.memory.used_bytes(), 0, "{label}");
    }
}

/// Refuse every finalize admission boundary of one operator step, once as a single
/// refusal and once as a hard denial from that point on. A step either produces the
/// reference delta or fails with its charge released; no attempt changes the operator,
/// so the final step still matches the reference.
#[allow(clippy::too_many_arguments)]
fn sweep_step_admission_boundaries<Op, Step>(
    name: &str,
    factory: &SpineFactory,
    make_op: impl Fn(&SpineFactory) -> Op,
    prepare: impl Fn(&mut Op, &SpineSnapshot, &SpineFactory) -> Result<Step>,
    output: impl Fn(&Step) -> &SpineSnapshot,
    apply: impl Fn(&mut Op, Step) -> SpineSnapshot,
    seed: &ExecBatch,
    delta: &ExecBatch,
) -> BTreeMap<&'static str, [usize; 3]> {
    use crate::exec::spill::memory::{
        deny_from_label, record_admission_labels, refuse_nth_admission,
    };

    let mut op = make_op(factory);
    let mut reference = make_op(factory);
    let d1 = batch_to_snap(factory, seed);
    for op in [&mut op, &mut reference] {
        let step = prepare(op, &d1, factory).unwrap();
        drop(apply(op, step));
    }
    drop(d1);
    let d2 = batch_to_snap(factory, delta);
    let (step, labels) = record_admission_labels(|| prepare(&mut reference, &d2, factory));
    let expected = snap_to_multiset(&apply(&mut reference, step.unwrap()));
    assert!(!expected.is_empty(), "{name}");

    let used = factory.memory.used_bytes();
    // Per label: recovered single refusals, refused single refusals, refused denials.
    let mut outcomes: BTreeMap<&'static str, [usize; 3]> = BTreeMap::new();
    let mut first_seen = BTreeMap::new();
    for (nth, label) in labels.iter().enumerate() {
        first_seen.entry(*label).or_insert(nth);
    }
    let mut check = |label: &'static str, result: Result<Step>, slot: Option<usize>| {
        let entry = outcomes.entry(label).or_default();
        match (result, slot) {
            (Ok(step), Some(slot)) => {
                // Dropping the prepared step leaves the operator unchanged.
                entry[slot] += 1;
                assert_eq!(snap_to_multiset(output(&step)), expected, "{name}: {label}");
            }
            (Ok(_), None) => panic!("{name}: {label} admitted after a hard denial"),
            (Err(Error::MemoryLimitExceeded { .. }), Some(_)) => entry[1] += 1,
            (Err(Error::MemoryLimitExceeded { .. }), None) => entry[2] += 1,
            (Err(error), _) => panic!("{name}: {label}: {error}"),
        }
        assert_eq!(factory.memory.used_bytes(), used, "{name}: {label}");
    };
    for (&label, &nth) in &first_seen {
        let (result, fired) = refuse_nth_admission(nth, || prepare(&mut op, &d2, factory));
        assert_eq!(fired, Some(label), "{name}: admission {nth}");
        check(label, result, Some(0));
        let (result, denial) = deny_from_label(label, || prepare(&mut op, &d2, factory));
        assert!(denial.is_some(), "{name}: {label}");
        check(label, result, None);
    }
    let step = prepare(&mut op, &d2, factory).unwrap();
    assert_eq!(snap_to_multiset(&apply(&mut op, step)), expected, "{name}");
    outcomes
}

/// A1.3.6: every admission boundary while a DBSP aggregate or window step finalizes,
/// for 1, 4 and 16 KiB rows.
#[test]
fn dbsp_finalize_refusal_at_each_boundary_keeps_operator_state() {
    let agg_in = Arc::new(Schema::new(vec![
        Field::new("g", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Utf8View, true),
        Field::new("n", ArrowDataType::Int64, true),
    ]));
    let agg_out = Arc::new(Schema::new(vec![
        Field::new("g", ArrowDataType::Int64, false),
        Field::new("max_v", ArrowDataType::Utf8View, true),
        Field::new("sum_n", ArrowDataType::Int64, true),
        Field::new("cnt", ArrowDataType::Int64, false),
    ]));
    let column = |index: usize, name: &str, data_type: DataType| VecExpr::Column {
        index,
        name: name.into(),
        data_type,
    };
    let make_agg = |factory: &SpineFactory| {
        SpineGroupByOp::new(
            Arc::clone(&agg_in),
            Arc::clone(&agg_out),
            vec![column(0, "g", DataType::Int64)],
            vec![DataType::Int64],
            vec![
                VecAggSpec {
                    kind: AggKind::Max,
                    args: vec![column(1, "v", DataType::VarChar)],
                    filter: None,
                    distinct: false,
                    output_type: DataType::VarChar,
                    key_type: None,
                    order_by: Vec::new(),
                },
                VecAggSpec {
                    kind: AggKind::Sum,
                    args: vec![column(2, "n", DataType::Int64)],
                    filter: None,
                    distinct: false,
                    output_type: DataType::Int64,
                    key_type: None,
                    order_by: Vec::new(),
                },
                VecAggSpec {
                    kind: AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    output_type: DataType::Int64,
                    key_type: None,
                    order_by: Vec::new(),
                },
            ],
            factory,
        )
        .unwrap()
    };
    let win_in = Arc::new(Schema::new(vec![
        Field::new("p", ArrowDataType::Int64, true),
        Field::new("o", ArrowDataType::Int64, true),
        Field::new("pad", ArrowDataType::Utf8View, true),
    ]));
    let win_out = Arc::new(Schema::new(vec![
        Field::new("p", ArrowDataType::Int64, true),
        Field::new("o", ArrowDataType::Int64, true),
        Field::new("pad", ArrowDataType::Utf8View, true),
        Field::new("rn", ArrowDataType::Int64, true),
    ]));
    let make_window = |factory: &SpineFactory| {
        SpineWindowOp::new(
            Arc::clone(&win_in),
            Arc::clone(&win_out),
            vec![column(0, "p", DataType::Int64)],
            vec![SortKeySpec {
                expr: column(1, "o", DataType::Int64),
                asc: true,
                nulls_first: false,
            }],
            vec![VecWindowFunc {
                func: WindowFuncKind::RowNumber,
                args: vec![],
                frame: WindowFrameSpec {
                    units: WindowFrameUnits::Range,
                    start: WindowFrameBoundSpec::UnboundedPreceding,
                    end: WindowFrameBoundSpec::CurrentRow,
                },
                output_type: DataType::Int64,
            }],
            factory,
        )
        .unwrap()
    };
    for width in [1024, 4 * 1024, 16 * 1024] {
        let pad = |id: i64| Value::VarChar(format!("{id:04}{}", "w".repeat(width - 4)));
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
        // Groups 0..4: one gains a new maximum, one loses its maximum, one cancels, and
        // one appears. Signed weights reach the SUM and COUNT accumulators.
        let seed: Vec<_> = (0..4)
            .flat_map(|g| {
                (0..3).map(move |i| {
                    (
                        vec![Value::Int64(g), pad(g * 10 + i), Value::Int64(i - 1)],
                        1,
                    )
                })
            })
            .collect();
        let delta = [
            (vec![Value::Int64(0), pad(99), Value::Int64(7)], 1),
            (vec![Value::Int64(1), pad(12), Value::Int64(1)], -1),
            (vec![Value::Int64(2), pad(20), Value::Int64(-1)], -1),
            (vec![Value::Int64(2), pad(21), Value::Int64(0)], -1),
            (vec![Value::Int64(2), pad(22), Value::Int64(1)], -1),
            (vec![Value::Int64(5), pad(50), Value::Int64(-4)], 2),
        ];
        let outcomes = sweep_step_admission_boundaries(
            "aggregate",
            &factory,
            make_agg,
            |op, delta, factory| op.prepare_step(delta, factory),
            PreparedGroupByStep::out_delta,
            |op, step| op.apply_prepared(step).0,
            &make_batch(&agg_in, &seed),
            &make_batch(&agg_in, &delta),
        );
        for label in ["dbsp_agg_state_transition", "dbsp_agg_out_transition"] {
            assert!(outcomes.contains_key(label), "{width}: {outcomes:?}");
        }
        eprintln!("aggregate width={width} {outcomes:?}");

        let seed: Vec<_> = (0..3)
            .flat_map(|p| {
                (1..=3).map(move |o| (vec![Value::Int64(p), Value::Int64(o), pad(p * 10 + o)], 1))
            })
            .collect();
        let delta = [
            (vec![Value::Int64(0), Value::Int64(0), pad(0)], 1),
            (vec![Value::Int64(1), Value::Int64(2), pad(12)], -1),
            (vec![Value::Int64(3), Value::Int64(1), pad(31)], 1),
        ];
        let outcomes = sweep_step_admission_boundaries(
            "window",
            &factory,
            make_window,
            |op, delta, factory| op.prepare_step(delta, factory),
            PreparedWindowStep::out_delta,
            |op, step| op.apply_prepared(step).0,
            &make_batch(&win_in, &seed),
            &make_batch(&win_in, &delta),
        );
        for label in ["dbsp_window_prefixes", "dbsp_window_part_prefix"] {
            assert!(outcomes.contains_key(label), "{width}: {outcomes:?}");
        }
        eprintln!("window width={width} {outcomes:?}");
        assert_eq!(factory.memory.used_bytes(), 0);
    }
}

#[test]
fn window_op_partitioned_and_spilled_partition_replay() {
    // Tiny memory budget forces `WindowPartition` to spill an oversized partition and replay!
    let (_dir, factory) = make_factory(1024 * 1024, 32 * 1024);
    let in_schema = Arc::new(Schema::new(vec![
        Field::new("p", ArrowDataType::Int64, true),
        Field::new("o", ArrowDataType::Int64, true),
        Field::new("pad", ArrowDataType::Utf8View, true),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("p", ArrowDataType::Int64, true),
        Field::new("o", ArrowDataType::Int64, true),
        Field::new("pad", ArrowDataType::Utf8View, true),
        Field::new("rn", ArrowDataType::Int64, true),
        Field::new("run_sum", ArrowDataType::Int64, true),
    ]));
    let mut op = SpineWindowOp::new(
        Arc::clone(&in_schema),
        Arc::clone(&out_schema),
        vec![VecExpr::Column {
            index: 0,
            name: "p".into(),
            data_type: DataType::Int64,
        }],
        vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 1,
                name: "o".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }],
        vec![
            VecWindowFunc {
                func: WindowFuncKind::RowNumber,
                args: vec![],
                frame: WindowFrameSpec {
                    units: WindowFrameUnits::Range,
                    start: WindowFrameBoundSpec::UnboundedPreceding,
                    end: WindowFrameBoundSpec::CurrentRow,
                },
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![VecExpr::Column {
                    index: 1,
                    name: "o".into(),
                    data_type: DataType::Int64,
                }],
                frame: WindowFrameSpec {
                    units: WindowFrameUnits::Range,
                    start: WindowFrameBoundSpec::UnboundedPreceding,
                    end: WindowFrameBoundSpec::CurrentRow,
                },
                output_type: DataType::Int64,
            },
        ],
        &factory,
    )
    .unwrap();

    let big_pad = "x".repeat(2048);
    let rows: Vec<(Vec<Value>, i64)> = (1..=400i64)
        .map(|i| {
            (
                vec![
                    Value::Int64(1),
                    Value::Int64(i),
                    Value::VarChar(big_pad.clone()),
                ],
                1,
            )
        })
        .collect();
    let d1 = batch_to_snap(&factory, &make_batch(&in_schema, &rows));
    let s1 = op.prepare_step(&d1, &factory).unwrap();
    let (out1, retired1) = op.apply_prepared(s1);
    drop(retired1);
    drop(d1);
    let m1 = snap_to_multiset(&out1);
    drop(out1);
    assert_eq!(m1.len(), 400);
    // Check last row (o=400): rn=400, run_sum=400*401/2=80200.
    assert_eq!(
        m1[&vec![
            crate::types::OrdValue(Value::Int64(1)),
            crate::types::OrdValue(Value::Int64(400)),
            crate::types::OrdValue(Value::VarChar(big_pad.clone())),
            crate::types::OrdValue(Value::Int64(400)),
            crate::types::OrdValue(Value::Int64(80200)),
        ]],
        1
    );

    // Retract o=1 -> rn shifts down by 1 for all remaining rows, sum shifts down by 1!
    let d2 = batch_to_snap(
        &factory,
        &make_batch(
            &in_schema,
            &[(
                vec![
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::VarChar(big_pad.clone()),
                ],
                -1,
            )],
        ),
    );
    let s2 = op.prepare_step(&d2, &factory).unwrap();
    let (out2, retired2) = op.apply_prepared(s2);
    drop(retired2);
    drop(d2);
    let mut combined = m1;
    for (k, w) in snap_to_multiset(&out2) {
        *combined.entry(k).or_insert(0) += w;
    }
    drop(out2);
    combined.retain(|_, w| *w != 0);
    assert_eq!(combined.len(), 399);
    assert_eq!(
        combined[&vec![
            crate::types::OrdValue(Value::Int64(1)),
            crate::types::OrdValue(Value::Int64(400)),
            crate::types::OrdValue(Value::VarChar(big_pad)),
            crate::types::OrdValue(Value::Int64(399)),
            crate::types::OrdValue(Value::Int64(80199)),
        ]],
        1
    );
    drop(op);
    assert_eq!(factory.memory.used_bytes(), 0);
}

#[test]
fn topk_op_handles_offset_limit_and_duplicate_multiplicities() {
    let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        ArrowDataType::Int64,
        true,
    )]));
    let mut op = SpineTopKOp::new(
        Arc::clone(&schema),
        vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "v".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }],
        2, // limit
        1, // offset
        &factory,
    );

    // Input multiset: {10: 2, 20: 1, 30: 1} -> sorted [10, 10, 20, 30] -> OFFSET 1 LIMIT 2 = [10, 20].
    let d1 = batch_to_snap(
        &factory,
        &make_batch(
            &schema,
            &[
                (vec![Value::Int64(10)], 2),
                (vec![Value::Int64(20)], 1),
                (vec![Value::Int64(30)], 1),
            ],
        ),
    );
    let s1 = op.prepare_step(&d1, &factory).unwrap();
    let (out1, _) = op.apply_prepared(s1);
    assert_eq!(
        snap_to_multiset(&out1),
        BTreeMap::from([
            (vec![crate::types::OrdValue(Value::Int64(10))], 1),
            (vec![crate::types::OrdValue(Value::Int64(20))], 1),
        ])
    );

    // Insert 5 (w=1): sorted [5, 10, 10, 20, 30] -> OFFSET 1 LIMIT 2 = [10, 10] -> delta = +1*(10), -1*(20).
    let d2 = batch_to_snap(
        &factory,
        &make_batch(&schema, &[(vec![Value::Int64(5)], 1)]),
    );
    let s2 = op.prepare_step(&d2, &factory).unwrap();
    let (out2, _) = op.apply_prepared(s2);
    assert_eq!(
        snap_to_multiset(&out2),
        BTreeMap::from([
            (vec![crate::types::OrdValue(Value::Int64(10))], 1),
            (vec![crate::types::OrdValue(Value::Int64(20))], -1),
        ])
    );
}

struct MockCatalog {
    tables: HashMap<TableId, TableSchema>,
}

impl CircuitCatalog for MockCatalog {
    fn lookup_table_schema(&self, table_id: TableId) -> Result<TableSchema> {
        self.tables
            .get(&table_id)
            .cloned()
            .ok_or_else(|| Error::TableNotFound(format!("{table_id:?}")))
    }
    fn lookup_view_info(&self, _view_name: &str) -> Option<ViewLookupInfo> {
        None
    }
}

#[test]
fn circuit_initializes_empty_ungrouped_agg_and_transitions_on_insert_delete() {
    let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
    let tid = TableId(1);
    let table_schema = TableSchema {
        table_id: tid,
        name: "t".into(),
        version: 1,
        columns: vec![ColumnDef::new("x", DataType::Int64, true)],
    };
    let mut tables = HashMap::new();
    tables.insert(tid, table_schema);
    let catalog = MockCatalog { tables };

    let mut g = PlanGraph::new();
    let c_x = g.mint_col("x", DataType::Int64, true);
    let scan = g.add_node(RelNode::Scan {
        table_id: tid,
        table_name: "t".into(),
        schema_version: 1,
        cols: vec![(TableColRef::User(0), c_x)],
        row_id_range: None,
        pushed_filters: vec![],
        index_hint: None,
    });
    let c_cnt = g.mint_col("cnt", DataType::Int64, false);
    let c_sum = g.mint_col("s", DataType::Int64, true);
    let agg = g.add_node(RelNode::Aggregate {
        input: scan,
        group_by: vec![],
        aggs: vec![
            (
                c_cnt,
                MirAggExpr {
                    kind: AggKind::CountStar,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            ),
            (
                c_sum,
                MirAggExpr {
                    kind: AggKind::Sum,
                    args: vec![MirExpr::Col(c_x)],
                    filter: None,
                    distinct: false,
                    order_by: Vec::new(),
                    output_type: DataType::Int64,
                },
            ),
        ],
    });
    g.root = agg;
    g.output_cols = vec![c_cnt, c_sum];

    let meta = PlanMeta {
        output_schema: g.compute_output_schemas().unwrap(),
        ref_counts: g.compute_ref_counts(),
        unique_keys: vec![vec![]; g.nodes.len()],
        stats: vec![
            crate::sql::ir::PlanStats {
                est_rows: 1.0,
                est_row_bytes: 16
            };
            g.nodes.len()
        ],
        dbsp_compat: vec![DbspCompat::Linear, DbspCompat::Stateful],
        col_stats: Default::default(),
    };

    let mut circuit =
        lower_plan_graph_to_circuit(&g, &meta, &catalog, ViewRefreshMode::Sync, factory).unwrap();

    circuit
        .bootstrap_from_snapshot(|_, _, _| Ok(()), &HashMap::new())
        .unwrap();
    // Empty table initially has 1 row: (0, NULL)!
    assert_eq!(
        snap_to_multiset(&circuit.snapshot_output()),
        BTreeMap::from([(
            vec![
                crate::types::OrdValue(Value::Int64(0)),
                crate::types::OrdValue(Value::Null),
            ],
            1
        )])
    );

    // Insert x=42 -> (1, 42)
    let t_schema = Arc::new(Schema::new(vec![Field::new(
        "x",
        ArrowDataType::Int64,
        true,
    )]));
    let mut td = HashMap::new();
    td.insert(tid, make_batch(&t_schema, &[(vec![Value::Int64(42)], 1)]));
    let step = circuit.prepare_step(&td, &HashMap::new()).unwrap();
    let _ = circuit.apply_prepared(step);
    assert_eq!(
        snap_to_multiset(&circuit.snapshot_output()),
        BTreeMap::from([(
            vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::Int64(42)),
            ],
            1
        )])
    );

    // Delete x=42 -> back to (0, NULL)!
    td.insert(tid, make_batch(&t_schema, &[(vec![Value::Int64(42)], -1)]));
    let step2 = circuit.prepare_step(&td, &HashMap::new()).unwrap();
    let _ = circuit.apply_prepared(step2);
    assert_eq!(
        snap_to_multiset(&circuit.snapshot_output()),
        BTreeMap::from([(
            vec![
                crate::types::OrdValue(Value::Int64(0)),
                crate::types::OrdValue(Value::Null),
            ],
            1
        )])
    );

    // Verify EXPLAIN DBSP output mentions ColumnarSpine & Refresh mode.
    let explain = circuit.explain_dbsp(ViewRefreshMode::Sync);
    assert!(explain.contains("DbspCircuit (Refresh: Sync"));
    assert!(explain.contains("Aggregate(ungrouped)"));
    assert!(explain.contains("ColumnarSpine"));
}

/// `F-013`: stateless evaluation reads payload-only batches, so no scan materializes the
/// encoded sort keys it never uses.
#[test]
fn stateless_snapshot_eval_scans_payload_without_building_keys() {
    let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("v", ArrowDataType::Int64, false),
    ]));
    // More rows than the factory's 64-row scan batch, so keyed scans must slice keys.
    let rows: Vec<(Vec<Value>, i64)> = (0..200)
        .map(|i| (vec![Value::Int64(i), Value::Int64(i * 10)], 1 + i % 3))
        .collect();
    let snap = batch_to_snap(&factory, &make_batch(&schema, &rows));
    let cancelled = AtomicBool::new(false);
    let project = [VecExpr::Column {
        index: 1,
        name: "v".into(),
        data_type: DataType::Int64,
    }];
    let project_schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        ArrowDataType::Int64,
        false,
    )]));

    // The payload scan the stateless evaluators use slices no keys, while a keyed scan of
    // the same sliced run does (positive control). Output consolidation builds its own keys.
    crate::exec::block::reset_scan_output_keys_built();
    let mut payload = snap.scan_all(&cancelled).unwrap();
    let mut scanned = 0;
    while let Some(eb) = payload.next_payload_batch().unwrap() {
        scanned += eb.num_rows();
    }
    drop(payload);
    assert_eq!(scanned, 200);
    assert_eq!(crate::exec::block::scan_output_keys_built(), 0);
    let mut keyed = snap.scan_all(&cancelled).unwrap();
    while keyed.next_batch().unwrap().is_some() {}
    drop(keyed);
    assert!(crate::exec::block::scan_output_keys_built() > 0);

    let negated = eval_stateless_op_snapshot(
        StatelessStep::Negate,
        &[StreamId(0)],
        &schema,
        std::slice::from_ref(&snap),
        &factory,
        &cancelled,
    )
    .unwrap();
    let projected = eval_stateless_op_snapshot(
        StatelessStep::Project {
            exprs: &project,
            output_types: &[DataType::Int64],
            output_schema: &project_schema,
        },
        &[StreamId(0)],
        &project_schema,
        std::slice::from_ref(&snap),
        &factory,
        &cancelled,
    )
    .unwrap();
    let expected = snap_to_multiset(&snap);
    let negated = snap_to_multiset(&negated);
    assert_eq!(negated.len(), expected.len());
    for (row, w) in &expected {
        assert_eq!(negated.get(row), Some(&-w));
    }
    let projected = snap_to_multiset(&projected);
    assert_eq!(projected.len(), 200);
    assert_eq!(
        projected.values().copied().sum::<i64>(),
        expected.values().sum::<i64>()
    );
}

#[test]
fn linear_selected_projection_preserves_signed_weights() {
    let (_dir, factory) = make_factory(8 << 20, 1 << 20);
    let schema = crate::exec::arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("discard", DataType::VarChar, false),
    ]);
    let output_schema = crate::exec::arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let rows: Vec<_> = [0, 3, 1, 4, 2, 5]
        .into_iter()
        .map(|k| {
            (
                vec![Value::Int64(k), Value::VarChar("p".repeat(150))],
                k * 2 - 3,
            )
        })
        .collect();
    let table = TableId(42);
    let deltas = HashMap::from([(table, make_batch(&schema, &rows))]);
    let col = VecExpr::Column {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    };
    let eval = LinearCircuitEval {
        ops: vec![
            LinearOpSpec::Scan {
                table_id: table,
                cols: [DataType::Int64, DataType::VarChar]
                    .into_iter()
                    .enumerate()
                    .map(|(col_idx, data_type)| ScanColSource::User {
                        col_idx,
                        default_val: Value::Null,
                        data_type,
                    })
                    .collect(),
                output_schema: schema,
                pushed_filter: Some(
                    VecExpr::Binary {
                        left: Box::new(col.clone()),
                        op: BinaryOp::Lt,
                        right: Box::new(VecExpr::Literal(Value::Int64(3))),
                    }
                    .compile(),
                ),
            },
            LinearOpSpec::Project {
                input: StreamId(0),
                exprs: vec![col],
                output_types: vec![DataType::Int64],
                output_schema: output_schema.clone(),
            },
        ],
        root: StreamId(1),
        output_schema,
        spill: factory.spill.clone(),
        target_batch_size: 128,
        target_batch_bytes: 16384,
        optimistic_budget_bytes: 1 << 20,
    };
    for baseline in [true, false] {
        let (out, p) = crate::exec::profile::measure(baseline, || {
            eval.eval_table_deltas(&deltas, &factory.memory, factory.cancelled())
                .unwrap()
        });
        let LinearEvalOutcome::Output(out) = out else {
            panic!("expected linear output")
        };
        assert_eq!(out.weights_slice().unwrap(), [-3, -1, 1]);
        assert_eq!(
            out.batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[0, 1, 2]
        );
        eprintln!("linear reference={baseline} {p:?}");
        assert_eq!(p.bytes["selected_output"], if baseline { 96 } else { 48 });
        assert_eq!(
            p.bytes.get("view_compact").copied().unwrap_or(0),
            if baseline { 450 } else { 0 }
        );
        drop(out);
        assert_eq!(factory.memory.used_bytes(), 0);
    }
}

/// The optimistic linear path reports `NeedsExactFallback` (releasing everything it held)
/// when a step outgrows its budget, and returns one charged output otherwise.
#[test]
fn linear_eval_falls_back_when_step_exceeds_optimistic_budget() {
    let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", ArrowDataType::Int64, false),
        Field::new("pad", ArrowDataType::Utf8View, false),
    ]));
    let rows: Vec<(Vec<Value>, i64)> = (0..512)
        .map(|i| (vec![Value::Int64(i), Value::VarChar("p".repeat(200))], 1))
        .collect();
    let delta = make_batch(&schema, &rows);
    let delta = ExecBatch::new(delta.batch.clone());
    let table = TableId(7);
    let deltas = HashMap::from([(table, delta)]);
    let eval = |budget: usize| LinearCircuitEval {
        ops: vec![LinearOpSpec::Scan {
            table_id: table,
            cols: (0..2)
                .map(|col_idx| ScanColSource::User {
                    col_idx,
                    default_val: Value::Null,
                    data_type: if col_idx == 0 {
                        DataType::Int64
                    } else {
                        DataType::VarChar
                    },
                })
                .collect(),
            output_schema: Arc::clone(&schema),
            pushed_filter: None,
        }],
        root: StreamId(0),
        output_schema: Arc::clone(&schema),
        spill: Arc::clone(&factory.spill),
        target_batch_size: 64,
        target_batch_bytes: 16 * 1024,
        optimistic_budget_bytes: budget,
    };
    let memory = Arc::clone(&factory.memory);
    let before = memory.used_bytes();

    let small = eval(8 * 1024)
        .eval_table_deltas(&deltas, &memory, factory.cancelled())
        .unwrap();
    assert!(
        matches!(small, LinearEvalOutcome::NeedsExactFallback),
        "{small:?}"
    );
    assert_eq!(memory.used_bytes(), before);

    match eval(4 * 1024 * 1024)
        .eval_table_deltas(&deltas, &memory, factory.cancelled())
        .unwrap()
    {
        LinearEvalOutcome::Output(out) => {
            assert_eq!(out.num_rows(), 512);
            assert!(out.is_charged_or_pinned());
            assert!(memory.used_bytes() > before);
            drop(out);
        }
        other => panic!("expected output, got {other:?}"),
    }
    assert_eq!(memory.used_bytes(), before);
}

#[test]
fn f014_wide_cancelled_join_pair_stages_o1_rows() {
    let (_dir, factory) = make_factory(8 * 1024 * 1024, 1024 * 1024);
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("lv", ArrowDataType::Int64, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("rv", ArrowDataType::Int64, false),
    ]));
    let keys = JoinKeySpec {
        left_exprs: vec![VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        }],
        right_exprs: vec![VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        }],
        null_safe: vec![false],
        bloom_types: Some(vec![DataType::Int64]),
    };
    let mut op = SpineBilinearJoinOp::new(
        JoinKind::Inner,
        Arc::clone(&left_schema),
        Arc::clone(&right_schema),
        keys,
        Vec::new(),
        None,
        &factory,
    )
    .unwrap();

    // Seed right side with weight 10^9 while left is empty (no join output yet).
    let w_right = 1_000_000_000i64;
    let w_left = 100_000_000_000i64; // product = 10^20 > 10 * i64::MAX (~9.22e19)!
    assert!(i128::from(w_left) * i128::from(w_right) > 10 * i128::from(i64::MAX));

    let empty_l = factory.empty_snapshot(Arc::clone(&left_schema));
    let seed_r = batch_to_snap(
        &factory,
        &make_batch(
            &right_schema,
            &[(vec![Value::Int64(1), Value::Int64(10)], w_right)],
        ),
    );
    let s0 = op.prepare_step(&empty_l, &seed_r, &factory).unwrap();
    let (out0, _) = op.apply_prepared(s0);
    assert!(out0.is_physically_empty());

    // Single simultaneous step: ΔL = +10^11 and ΔR = -10^9.
    // Term 1 (ΔL ⋈ R_old) emits +10^20 (> 10 * i64::MAX); Term 2 (L_new ⋈ ΔR) emits -10^20.
    // Both cancel in `DeltaConsolidator` in O(1) staged rows (< 16), never expanding `|w| / i64::MAX`.
    let d_left = batch_to_snap(
        &factory,
        &make_batch(
            &left_schema,
            &[(vec![Value::Int64(1), Value::Int64(7)], w_left)],
        ),
    );
    let d_right = batch_to_snap(
        &factory,
        &make_batch(
            &right_schema,
            &[(vec![Value::Int64(1), Value::Int64(10)], -w_right)],
        ),
    );
    // A wide, non-cancelling candidate rejected by the predicate has
    // no observable i64 weight and must not raise an overflow.
    let filtered = SpineBilinearJoinOp::new(
        JoinKind::Inner,
        left_schema.clone(),
        right_schema.clone(),
        JoinKeySpec::empty(),
        vec![VecExpr::Literal(Value::Bool(false))],
        None,
        &factory,
    )
    .unwrap();
    let step = filtered.prepare_step(&d_left, &seed_r, &factory).unwrap();
    assert!(step.out_delta().is_physically_empty());
    factory.reset_consolidator_staged_rows();
    let s1 = op.prepare_step(&d_left, &d_right, &factory).unwrap();
    let staged_rows = factory.consolidator_staged_rows();
    let (out1, _) = op.apply_prepared(s1);
    assert!(
        out1.is_physically_empty(),
        "cancelling wide join product must produce empty output delta"
    );
    assert!(
        staged_rows < 16,
        "expected O(1) intermediate rows (< 16) for cancelled >10*i64::MAX join product, got {staged_rows}"
    );

    // Also verify wide + narrow cancellation leaving a small non-zero survivor (`+7`),
    // and verify uncancelled wide product returns an overflow error cleanly.
    let mut cons = factory.create_temp_consolidator(Arc::clone(&left_schema));
    let wide_rb =
        rows_to_record_batch(&left_schema, &[vec![Value::Int64(9), Value::Int64(99)]]).unwrap();
    let huge = 20 * i128::from(i64::MAX);
    cons.push_wide_weighted_batch(wide_rb.clone(), &[huge])
        .unwrap();
    cons.push_wide_weighted_batch(wide_rb.clone(), &[-huge])
        .unwrap();
    cons.push_batch(&make_batch(
        &left_schema,
        &[(vec![Value::Int64(9), Value::Int64(99)], 7)],
    ))
    .unwrap();
    assert!(cons.staged_rows_written() < 16);
    let snap = cons.finish().unwrap();
    assert_eq!(
        snap_to_multiset(&snap),
        BTreeMap::from([(
            vec![
                crate::types::OrdValue(Value::Int64(9)),
                crate::types::OrdValue(Value::Int64(99)),
            ],
            7
        )])
    );

    let mut cons_overflow = factory.create_temp_consolidator(Arc::clone(&left_schema));
    cons_overflow
        .push_wide_weighted_batch(wide_rb, &[huge])
        .unwrap();
    assert!(cons_overflow.finish().is_err());
}

#[test]
fn f022_hot_prefix_minmax_and_joins_decode_o1_blocks() {
    // ---- Part A: Hot-group MIN/MAX after 5,000 cancellations ----
    {
        let (_dir, factory) = make_factory(8 * 1024 * 1024, 32 * 1024);
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, false),
            Field::new("v", ArrowDataType::Utf8View, true),
        ]));
        let out_schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowDataType::Int64, false),
            Field::new("min_v", ArrowDataType::Utf8View, true),
            Field::new("max_v", ArrowDataType::Utf8View, true),
        ]));
        let mut op = SpineGroupByOp::new(
            Arc::clone(&in_schema),
            Arc::clone(&out_schema),
            vec![VecExpr::Column {
                index: 0,
                name: "g".into(),
                data_type: DataType::Int64,
            }],
            vec![DataType::Int64],
            vec![
                VecAggSpec {
                    kind: AggKind::Min,
                    args: vec![VecExpr::Column {
                        index: 1,
                        name: "v".into(),
                        data_type: DataType::VarChar,
                    }],
                    filter: None,
                    distinct: false,
                    output_type: DataType::VarChar,
                    key_type: None,
                    order_by: Vec::new(),
                },
                VecAggSpec {
                    kind: AggKind::Max,
                    args: vec![VecExpr::Column {
                        index: 1,
                        name: "v".into(),
                        data_type: DataType::VarChar,
                    }],
                    filter: None,
                    distinct: false,
                    output_type: DataType::VarChar,
                    key_type: None,
                    order_by: Vec::new(),
                },
            ],
            &factory,
        )
        .unwrap();

        let pad = "P".repeat(120);
        let fmt_val = |i: usize| format!("k{i:06}_{pad}");

        // Insert 5,000 rows (1..=5000) + two survivors (5001, 5002) and flush to disk across
        // many blocks so unaccelerated scans would decode dozens of blocks.
        let mut seed_rows = Vec::with_capacity(5002);
        for i in 1..=5002usize {
            seed_rows.push((vec![Value::Int64(1), Value::VarChar(fmt_val(i))], 1i64));
        }
        let d_seed = batch_to_snap(&factory, &make_batch(&in_schema, &seed_rows));
        let s_seed = op.prepare_step(&d_seed, &factory).unwrap();
        let _ = op.apply_prepared(s_seed);
        op.flush_to_disk(false).unwrap();
        drop(d_seed);

        // Cancel all 5,000 leading keys (1..=5000). This triggers proactive tombstone compaction
        // on the MIN extremum spine so subsequent probes see zero dead tombstone prefix.
        let cancel_rows: Vec<(Vec<Value>, i64)> = (1..=5000usize)
            .map(|i| (vec![Value::Int64(1), Value::VarChar(fmt_val(i))], -1i64))
            .collect();
        let d_cancel = batch_to_snap(&factory, &make_batch(&in_schema, &cancel_rows));
        let s_cancel = op.prepare_step(&d_cancel, &factory).unwrap();
        let (out_cancel, _) = op.apply_prepared(s_cancel);
        drop(d_cancel);
        // Verify MIN advanced to 5001 and MAX stayed 5002.
        let cancel_map = snap_to_multiset(&out_cancel);
        assert_eq!(
            cancel_map.get(&vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::VarChar(fmt_val(5001))),
                crate::types::OrdValue(Value::VarChar(fmt_val(5002))),
            ]),
            Some(&1)
        );

        // Step A1: Non-winning update (`5001 < 5001_mid < 5002`) hits cached extremum -> O(1) blocks!
        let mid_val = format!("k005001_z_{pad}");
        let d_mid = batch_to_snap(
            &factory,
            &make_batch(
                &in_schema,
                &[(vec![Value::Int64(1), Value::VarChar(mid_val)], 1)],
            ),
        );
        let before_cached = factory.spill.blocks_decoded();
        let s_mid = op.prepare_step(&d_mid, &factory).unwrap();
        let decoded_cached = factory.spill.blocks_decoded() - before_cached;
        let (out_mid, _) = op.apply_prepared(s_mid);
        assert!(out_mid.is_physically_empty());
        assert!(
            decoded_cached <= 4,
            "cached MIN/MAX update decoded {decoded_cached} blocks (expected O(1) <= 4)"
        );

        // Step A2: Retract the current minimum (`5001`) -> must probe in O(1) blocks because
        // the 5,000 tombstones were purged!
        let d_retract_min = batch_to_snap(
            &factory,
            &make_batch(
                &in_schema,
                &[(vec![Value::Int64(1), Value::VarChar(fmt_val(5001))], -1)],
            ),
        );
        let before_retract = factory.spill.blocks_decoded();
        let s_ret = op.prepare_step(&d_retract_min, &factory).unwrap();
        let decoded_retract = factory.spill.blocks_decoded() - before_retract;
        let (out_ret, _) = op.apply_prepared(s_ret);
        let ret_map = snap_to_multiset(&out_ret);
        assert_eq!(
            ret_map.get(&vec![
                crate::types::OrdValue(Value::Int64(1)),
                crate::types::OrdValue(Value::VarChar(format!("k005001_z_{pad}"))),
                crate::types::OrdValue(Value::VarChar(fmt_val(5002))),
            ]),
            Some(&1)
        );
        assert!(
            decoded_retract <= 6,
            "post-tombstone MIN retraction decoded {decoded_retract} blocks (expected O(1) <= 6)"
        );
    }

    // ---- Part B: Residual-free Semi / Anti / Left join on a 10,000-row right prefix ----
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("lid", ArrowDataType::Int64, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::Int64, false),
        Field::new("rid", ArrowDataType::Int64, false),
        Field::new("rpad", ArrowDataType::Utf8View, false),
    ]));
    let make_join_keys = || JoinKeySpec {
        left_exprs: vec![VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        }],
        right_exprs: vec![VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        }],
        null_safe: vec![false],
        bloom_types: Some(vec![DataType::Int64]),
    };
    let rpad = "R".repeat(128);
    let right_10k_rows: Vec<(Vec<Value>, i64)> = (0..10_000i64)
        .map(|i| {
            (
                vec![
                    Value::Int64(1),
                    Value::Int64(i),
                    Value::VarChar(rpad.clone()),
                ],
                1i64,
            )
        })
        .collect();
    let right_10k_batch = make_batch(&right_schema, &right_10k_rows);

    // B1 & B2: Semi and Anti joins on 10,000-row hot right prefix.
    for kind in [JoinKind::Semi, JoinKind::Anti] {
        let (_dir, factory) = make_factory(16 * 1024 * 1024, 32 * 1024);
        let mut op = SpineSemiJoinOp::new(
            kind,
            Arc::clone(&left_schema),
            Arc::clone(&right_schema),
            make_join_keys(),
            Vec::new(),
            &factory,
        )
        .unwrap();

        let d_l0 = batch_to_snap(
            &factory,
            &make_batch(&left_schema, &[(vec![Value::Int64(1), Value::Int64(1)], 1)]),
        );
        let d_r0 = batch_to_snap(&factory, &right_10k_batch);
        let s0 = op.prepare_step(&d_l0, &d_r0, &factory).unwrap();
        let _ = op.apply_prepared(s0);
        op.flush_to_disk(false).unwrap();
        let (_, r_stats, rc_stats) = op.stats();
        assert!(
            r_stats.total_disk_bytes > 1_000_000,
            "expected >1 MiB multi-block right spine for {kind:?}"
        );
        assert!(rc_stats.is_some());
        drop((d_l0, d_r0));

        // Touch 1 left row AND 1 right row under the 10,000-row hot prefix `k = 1`.
        let d_l1 = batch_to_snap(
            &factory,
            &make_batch(&left_schema, &[(vec![Value::Int64(1), Value::Int64(2)], 1)]),
        );
        let d_r1 = batch_to_snap(
            &factory,
            &make_batch(
                &right_schema,
                &[(
                    vec![
                        Value::Int64(1),
                        Value::Int64(99_999),
                        Value::VarChar(rpad.clone()),
                    ],
                    1,
                )],
            ),
        );
        let before = factory.spill.blocks_decoded();
        let s1 = op.prepare_step(&d_l1, &d_r1, &factory).unwrap();
        let decoded = factory.spill.blocks_decoded() - before;
        let (out1, _) = op.apply_prepared(s1);
        let out_map = snap_to_multiset(&out1);
        if kind == JoinKind::Semi {
            assert_eq!(
                out_map,
                BTreeMap::from([(
                    vec![
                        crate::types::OrdValue(Value::Int64(1)),
                        crate::types::OrdValue(Value::Int64(2)),
                    ],
                    1
                )])
            );
        } else {
            assert!(out_map.is_empty());
        }
        assert!(
            decoded <= 8,
            "{kind:?} hot-prefix probe decoded {decoded} blocks on 10k-row right prefix (expected O(1) <= 8)"
        );
    }

    // B3: Residual-free Left join on 10,000-row hot right prefix (right-side delta).
    {
        let (_dir, factory) = make_factory(16 * 1024 * 1024, 32 * 1024);
        let mut op = SpineOuterJoinOp::new(
            Arc::clone(&left_schema),
            Arc::clone(&right_schema),
            make_join_keys(),
            Vec::new(),
            &factory,
        );

        let d_l0 = batch_to_snap(
            &factory,
            &make_batch(&left_schema, &[(vec![Value::Int64(1), Value::Int64(1)], 1)]),
        );
        let d_r0 = batch_to_snap(&factory, &right_10k_batch);
        let s0 = op.prepare_step(&d_l0, &d_r0, &factory).unwrap();
        let _ = op.apply_prepared(s0);
        op.flush_to_disk(false).unwrap();
        drop((d_l0, d_r0));

        let empty_l = factory.empty_snapshot(Arc::clone(&left_schema));
        let d_r1 = batch_to_snap(
            &factory,
            &make_batch(
                &right_schema,
                &[(
                    vec![
                        Value::Int64(1),
                        Value::Int64(99_999),
                        Value::VarChar(rpad.clone()),
                    ],
                    1,
                )],
            ),
        );
        let before = factory.spill.blocks_decoded();
        let s1 = op.prepare_step(&empty_l, &d_r1, &factory).unwrap();
        let decoded = factory.spill.blocks_decoded() - before;
        let (out1, _) = op.apply_prepared(s1);
        assert_eq!(
            snap_to_multiset(&out1),
            BTreeMap::from([(
                vec![
                    crate::types::OrdValue(Value::Int64(1)),
                    crate::types::OrdValue(Value::Int64(1)),
                    crate::types::OrdValue(Value::Int64(1)),
                    crate::types::OrdValue(Value::Int64(99_999)),
                    crate::types::OrdValue(Value::VarChar(rpad)),
                ],
                1
            )])
        );
        assert!(
            decoded <= 8,
            "Left join hot-prefix right delta decoded {decoded} blocks on 10k-row right prefix (expected O(1) <= 8)"
        );
    }
}

#[test]
fn p7_5_fixed_point_cancellation_and_budget_leave_live_state_untouched() {
    use crate::dbsp::ops::fixed_point::{FixedPointOp, InnerJoinSpec, InnerStepOp};

    use crate::exec::vec_expr::VecExpr;

    let (_dir, factory) = make_factory(8 << 20, 32 * 1024);
    let node_schema = Arc::new(Schema::new(vec![Field::new(
        "n",
        ArrowDataType::Int64,
        true,
    )]));
    let edge_schema = Arc::new(Schema::new(vec![
        Field::new("src", ArrowDataType::Int64, true),
        Field::new("dst", ArrowDataType::Int64, true),
    ]));
    let joined_schema = Arc::new(Schema::new(vec![
        Field::new("n", ArrowDataType::Int64, true),
        Field::new("src", ArrowDataType::Int64, true),
        Field::new("dst", ArrowDataType::Int64, true),
    ]));

    let key_spec = JoinKeySpec {
        left_exprs: vec![VecExpr::Column {
            index: 0,
            name: "n".into(),
            data_type: DataType::Int64,
        }],
        right_exprs: vec![VecExpr::Column {
            index: 0,
            name: "src".into(),
            data_type: DataType::Int64,
        }],
        null_safe: vec![false],
        bloom_types: Some(vec![DataType::Int64]),
    };

    let mut op = FixedPointOp::new(
        vec![RecMemberSpec {
            name: "reach".into(),
            distinct: true,
            schema: node_schema.clone(),
            step_branches: vec![vec![
                InnerStepOp::Read {
                    member: 0,
                    role: crate::sql::ir::RecursiveSelfRole::Delta,
                    schema: node_schema.clone(),
                },
                InnerStepOp::Join {
                    input: 0,
                    other: None,
                    join_idx: 0,
                },
                InnerStepOp::Project {
                    input: 1,
                    exprs: vec![VecExpr::Column {
                        index: 2,
                        name: "dst".into(),
                        data_type: DataType::Int64,
                    }],
                    output_types: vec![DataType::Int64],
                    output_schema: Arc::clone(&node_schema),
                },
            ]],
        }],
        vec![InnerJoinSpec {
            captured_idx: Some(0),
            self_is_left: true,
            kind: JoinKind::Inner,
            keys: key_spec,
            residual: Vec::new(),
            self_in_schema: Arc::clone(&node_schema),
            side_schema: Arc::clone(&edge_schema),
            joined_schema,
        }],
        &factory,
    )
    .unwrap();

    // Seed roots = {1}, edges = {1->2, 2->3}.
    let b0 = batch_to_snap(
        &factory,
        &make_batch(&node_schema, &[(vec![Value::Int64(1)], 1)]),
    );
    let e0 = batch_to_snap(
        &factory,
        &make_batch(
            &edge_schema,
            &[
                (vec![Value::Int64(1), Value::Int64(2)], 1),
                (vec![Value::Int64(2), Value::Int64(3)], 1),
            ],
        ),
    );
    let step0 = op.prepare_step(&[Some(&b0)], &[&e0], &factory).unwrap();
    let mut retired = RetireSlots::with_capacity(step0.retired_spine_count());
    let out0 = op.apply_prepared_into(step0, &mut retired);
    assert_eq!(snap_to_multiset(&out0).len(), 3);

    // Budget enforcement: adding 3->4 exceeds limit=3 and MUST leave live spines untouched.
    let empty_b = factory.empty_snapshot(Arc::clone(&node_schema));
    let e_ext = batch_to_snap(
        &factory,
        &make_batch(&edge_schema, &[(vec![Value::Int64(3), Value::Int64(4)], 1)]),
    );
    let mut limited = factory.clone();
    limited.max_recursion_rounds = 3;
    let err = op.prepare_step(&[Some(&empty_b)], &[&e_ext], &limited);
    assert!(matches!(
        err,
        Err(Error::RecursionLimitExceeded {
            ref cte,
            kind: crate::error::RecursionLimitKind::Rounds, count: 4,
            limit: 3
        }) if cte == "reach"
    ));

    // Mid-step cancellation: set cancel token, verify Error::Cancelled and non-mutation.
    factory.cancellation().store(true, Ordering::Release);
    let err = op.prepare_step(&[Some(&empty_b)], &[&e_ext], &factory);
    assert!(matches!(err, Err(Error::Cancelled)));
    factory.cancellation().store(false, Ordering::Release);

    // Retrying with default budget succeeds and emits only {4: +1} (proving prior failures
    // left live spines completely untouched).
    let step1 = op
        .prepare_step(&[Some(&empty_b)], &[&e_ext], &factory)
        .unwrap();
    let mut retired = RetireSlots::with_capacity(step1.retired_spine_count());
    let out1 = op.apply_prepared_into(step1, &mut retired);
    assert_eq!(
        snap_to_multiset(&out1),
        BTreeMap::from([(vec![crate::types::OrdValue(Value::Int64(4))], 1)])
    );
}

/// A step that changes many keys must find the same rows as a join of all rows, whatever the
/// kind of join and however little memory there is. Its lookups may not read a block again for
/// each key.
#[test]
fn joins_look_up_many_changed_keys_in_few_blocks() {
    type Row = (i64, i64);
    let schema = |id: &str| {
        Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int64, true),
            Field::new(id, ArrowDataType::Int64, true),
        ]))
    };
    // These keys are stored as `NULL`, so that rows with the same value occur several times.
    let is_null = |key: i64| key % 50 == 7;
    let key_value = |key: i64| match is_null(key) {
        true => Value::Null,
        false => Value::Int64(key),
    };
    let column = |index: usize, name: &str| VecExpr::Column {
        index,
        name: name.into(),
        data_type: DataType::Int64,
    };
    let is_match = |l: Row, r: Row, has_residual: bool| {
        l.0 == r.0 && !is_null(l.0) && (!has_residual || l.1 < r.1)
    };
    let (left, right) = (schema("l"), schema("r"));
    // With 2 MiB, blocks are kept at first and given up later.
    for (limit, max_blocks) in [
        (64 << 20, 250),
        (2 << 20, usize::MAX),
        (128 << 10, usize::MAX),
    ] {
        for (kind, has_residual) in [
            (JoinKind::Inner, false),
            (JoinKind::Inner, true),
            (JoinKind::Left, false),
            (JoinKind::Left, true),
            (JoinKind::Full, false),
            (JoinKind::Full, true),
            (JoinKind::Semi, false),
            (JoinKind::Semi, true),
            (JoinKind::Anti, false),
            (JoinKind::Anti, true),
        ] {
            let (_dir, factory) = make_factory(limit, 32 * 1024);
            let mut residual = Vec::new();
            if has_residual {
                residual.push(VecExpr::Binary {
                    left: Box::new(column(1, "l")),
                    op: BinaryOp::Lt,
                    right: Box::new(column(3, "r")),
                });
            }
            let keys = JoinKeySpec {
                left_exprs: vec![column(0, "k")],
                right_exprs: vec![column(0, "k")],
                null_safe: vec![false],
                bloom_types: Some(vec![DataType::Int64]),
            };
            #[allow(clippy::large_enum_variant)]
            enum Op {
                Inner(SpineBilinearJoinOp),
                Left(SpineOuterJoinOp),
                Semi(SpineSemiJoinOp),
            }
            let (l, r) = (Arc::clone(&left), Arc::clone(&right));
            let mut op = match kind {
                JoinKind::Inner => Op::Inner(
                    SpineBilinearJoinOp::new(kind, l, r, keys, residual, None, &factory).unwrap(),
                ),
                JoinKind::Left => Op::Left(SpineOuterJoinOp::new(l, r, keys, residual, &factory)),
                JoinKind::Full => Op::Left(
                    SpineOuterJoinOp::new(l, r, keys, residual, &factory)
                        .preserve_right(&factory)
                        .unwrap(),
                ),
                _ => Op::Semi(SpineSemiJoinOp::new(kind, l, r, keys, residual, &factory).unwrap()),
            };
            let mut rows: [std::collections::BTreeSet<Row>; 2] = Default::default();
            let mut output = BTreeMap::new();
            for step in 0..4i64 {
                // First all rows, then changes of many keys, about ten in each block.
                let changes: [Vec<(Row, i64)>; 2] = std::array::from_fn(|side| {
                    let side = side as i64;
                    match step {
                        0 => (0..12_000)
                            .map(|i| ((i % 4000, i * (7 - side) % 50), 1))
                            .collect(),
                        _ if step == 3 && side == 0 => Vec::new(),
                        _ => (0..200)
                            .flat_map(|i| {
                                let key = i * 2 + step * (300 + side);
                                let old = rows[side as usize].range((key, 0)..).next();
                                [(*old.unwrap(), -1), ((key, 60 - step * 20 - side), 1)]
                            })
                            .collect(),
                    }
                });
                let deltas = std::array::from_fn::<_, 2, _>(|side| {
                    let mut net = BTreeMap::new();
                    for &(row, weight) in &changes[side] {
                        // Each table holds a row once.
                        let is_new = match weight {
                            1 => rows[side].insert(row),
                            _ => rows[side].remove(&row),
                        };
                        *net.entry(row).or_insert(0) += if is_new { weight } else { 0 };
                    }
                    let values: Vec<_> = net
                        .into_iter()
                        .filter(|(_, weight)| *weight != 0)
                        .map(|((k, v), weight)| (vec![key_value(k), Value::Int64(v)], weight))
                        .collect();
                    batch_to_snap(&factory, &make_batch([&left, &right][side], &values))
                });
                let before = factory.spill.blocks_decoded();
                let step_output = match &mut op {
                    Op::Inner(op) => {
                        let step = op.prepare_step(&deltas[0], &deltas[1], &factory).unwrap();
                        op.apply_prepared(step).0
                    }
                    Op::Left(op) => {
                        let step = op.prepare_step(&deltas[0], &deltas[1], &factory).unwrap();
                        op.apply_prepared(step).0
                    }
                    Op::Semi(op) => {
                        let step = op.prepare_step(&deltas[0], &deltas[1], &factory).unwrap();
                        op.apply_prepared(step).0
                    }
                };
                let blocks = factory.spill.blocks_decoded() - before;
                for (row, weight) in snap_to_multiset(&step_output) {
                    *output.entry(row).or_insert(0) += weight;
                }
                output.retain(|_, weight| *weight != 0);
                let mut expected = BTreeMap::new();
                for &r in rows[1].iter().filter(|_| kind == JoinKind::Full) {
                    let mut same_key = rows[0].range((r.0, i64::MIN)..=(r.0, i64::MAX));
                    if !same_key.any(|&l| is_match(l, r, has_residual)) {
                        let row = [Value::Null, Value::Null, key_value(r.0), Value::Int64(r.1)];
                        *expected
                            .entry(row.map(crate::types::OrdValue).to_vec())
                            .or_insert(0) += 1;
                    }
                }
                for &l in &rows[0] {
                    let found: Vec<Row> = (rows[1].range((l.0, i64::MIN)..=(l.0, i64::MAX)))
                        .copied()
                        .filter(|&r| is_match(l, r, has_residual))
                        .collect();
                    let l = [key_value(l.0), Value::Int64(l.1)];
                    let mut add = |more: &[Value]| {
                        let row = l.iter().chain(more).cloned();
                        *expected
                            .entry(row.map(crate::types::OrdValue).collect::<Vec<_>>())
                            .or_insert(0) += 1;
                    };
                    match kind {
                        JoinKind::Semi if !found.is_empty() => add(&[]),
                        JoinKind::Anti if found.is_empty() => add(&[]),
                        JoinKind::Semi | JoinKind::Anti => {}
                        JoinKind::Left | JoinKind::Full if found.is_empty() => {
                            add(&[Value::Null, Value::Null])
                        }
                        _ => {
                            for r in found {
                                add(&[key_value(r.0), Value::Int64(r.1)]);
                            }
                        }
                    }
                }
                let what = format!("{kind:?}, residual {has_residual}, limit {limit}, step {step}");
                assert!(output == expected, "{what}: wrong rows");
                if step == 0 {
                    match &mut op {
                        Op::Inner(op) => op.flush_to_disk(false).unwrap(),
                        Op::Left(op) => op.flush_to_disk(false).unwrap(),
                        Op::Semi(op) => op.flush_to_disk(false).unwrap(),
                    }
                } else {
                    // It also looks up the rows of the other side.
                    let sides = if kind == JoinKind::Full { 2 } else { 1 };
                    assert!(
                        blocks as usize <= max_blocks.saturating_mul(sides),
                        "{what}: read {blocks} blocks"
                    );
                }
            }
        }
    }
}
