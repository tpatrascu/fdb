use std::sync::atomic::AtomicBool;

use super::*;
use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
use crate::exec::pipeline::spool::SpoolSource;
use crate::exec::pipeline::window::{VecWindowFunc, WindowSink};
use crate::exec::pipeline::{Pipeline, PipelineSource, execute_pipeline};
use crate::exec::{AtomicExecutionStats, ExecutionConfig};
use crate::sql::binder::{WindowFrameBoundSpec, WindowFrameSpec, WindowFrameUnits, WindowFuncKind};
use crate::sql::expr::BoundExpr;
use crate::types::DataType;

fn late_dynamic_key() -> (SchemaRef, SortKeySpec, Vec<ExecBatch>) {
    let schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("use_int", DataType::Bool, false),
        ("int_key", DataType::Int64, false),
        ("float_key", DataType::Float64, true),
        ("pad", DataType::VarChar, false),
    ]);
    let batches: Vec<_> = (0..6)
        .map(|batch| {
            let len = if batch == 5 { 31 } else { 128 };
            let rows: Vec<_> = (0..len)
                .map(|row| {
                    let id = (batch * 128 + row) as i64;
                    let use_int = batch < 4 || (batch == 5 && row % 2 == 0);
                    let int_key = if batch < 4 {
                        (1i64 << 53) + id % 9
                    } else {
                        -id
                    };
                    let float_key = match id % 9 {
                        0 => Value::Null,
                        1 => Value::Float64(-0.0),
                        2 => Value::Float64(0.0),
                        3 => Value::Float64(f64::from_bits(0xfff8_0000_0000_0001)),
                        4 => Value::Float64(f64::from_bits(0x7ff8_0000_0000_0001)),
                        5 => Value::Float64((1u64 << 53) as f64),
                        _ => Value::Float64((id % 9 - 4) as f64),
                    };
                    vec![
                        Value::Int64(id),
                        Value::Bool(use_int),
                        Value::Int64(int_key),
                        float_key,
                        Value::VarChar(format!("p{id:04}_{}", "x".repeat(800))),
                    ]
                })
                .collect();
            ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
        })
        .collect();
    let col = |index, name: &str, data_type| VecExpr::Column {
        index,
        name: name.into(),
        data_type,
    };
    let key = SortKeySpec {
        expr: VecExpr::Case {
            operand: None,
            when_then: vec![(
                col(1, "use_int", DataType::Bool),
                col(2, "int_key", DataType::Int64),
            )],
            else_expr: Some(Box::new(col(3, "float_key", DataType::Float64))),
        },
        asc: true,
        nulls_first: false,
    };
    assert!(matches!(
        key.expr.eval(&batches.last().unwrap().batch, &[]).unwrap(),
        ColumnarValue::Dynamic(_)
    ));
    (schema, key, batches)
}

fn execute_sort_fixture<S: PipelineSink>(
    sink: S,
    out: Arc<SpoolBuffer>,
    batches: &[ExecBatch],
    spill: bool,
) -> Vec<Vec<Value>> {
    let cfg = sort_fixture_config(spill);
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let mut local = sink.init_local(&ctx).unwrap();
    let (tail, prefix) = batches.split_last().unwrap();
    for batch in prefix {
        assert!(sink.consume(batch.clone(), &mut local, &ctx).unwrap());
    }
    assert_eq!(stats.snapshot().bytes_spilled > 0, spill, "prefix spill");
    assert!(sink.consume(tail.clone(), &mut local, &ctx).unwrap());
    sink.combine(local, &ctx).unwrap();
    sink.finalize(&ctx).unwrap();
    drop(sink);
    let mut rows = Vec::new();
    let source = SpoolSource::new_ordered(out);
    let mut local = source.init_local(&ctx).unwrap();
    while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
        batch.append_rows(&mut rows).unwrap();
    }
    drop(local);
    drop(source);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
    rows
}

fn sort_fixture_config(spill: bool) -> ExecutionConfig {
    ExecutionConfig {
        memory_limit_bytes: if spill { 384 * 1024 } else { 64 * 1024 * 1024 },
        spill_trigger_ratio: 0.7,
        target_batch_size: 24,
        worker_threads: 1,
        ..ExecutionConfig::default()
    }
}

/// A gather over several batches copies the survivors' payload only, keeps their order,
/// nulls and weights, and leaves no view pointing into a staged batch.
#[test]
fn topk_gather_copies_only_the_surviving_rows() {
    use crate::exec::profile::measure;
    let schema = crate::exec::batch::arrow_schema_from_types(&[
        ("id", crate::types::DataType::Int64, true),
        ("pad", crate::types::DataType::VarChar, true),
    ]);
    let cfg = crate::exec::ExecutionConfig::default();
    let stats = crate::exec::AtomicExecutionStats::default();
    let cancelled = std::sync::atomic::AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let pad = |batch: i64, row: i64| format!("{batch}-{row}-{}", "p".repeat(1_000));
    let batches: Vec<StagedBatch> = (0..4i64)
        .map(|b| {
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter(
                        (0..50).map(|r| (r != 7).then_some(b * 100 + r)),
                    )),
                    Arc::new(StringViewArray::from_iter(
                        (0..50).map(|r| (r != 7).then(|| pad(b, r))),
                    )),
                ],
            )
            .unwrap();
            let batch = if b == 2 {
                ExecBatch::with_weights(rb, Int64Array::from_iter_values(1..=50)).unwrap()
            } else {
                ExecBatch::new(rb)
            };
            let mut memory = ctx.reserve_memory("test_topk_batch");
            memory.try_grow(exec_batch_memory_bytes(&batch)).unwrap();
            StagedBatch::from_parts(batch, memory)
        })
        .collect();
    let picks = [(0u32, 3u32), (0, 7), (2, 0), (2, 49), (3, 12)];
    let survivors = picks.map(|(batch, row)| (batch, row, 0));
    let (gathered, profile) = measure(false, || {
        gather_survivors_into_batch(&schema, &batches, &survivors).unwrap()
    });
    let payload: usize = [(0, 3), (2, 0), (2, 49), (3, 12)]
        .iter()
        .map(|&(b, r)| pad(b, r).len())
        .sum();
    assert_eq!(profile.bytes["view_detach"], payload);
    drop(batches);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    let mut rows = Vec::new();
    gathered.append_rows(&mut rows).unwrap();
    let expected: Vec<Vec<Value>> = picks
        .iter()
        .map(|&(b, r)| {
            if r == 7 {
                return vec![Value::Null, Value::Null];
            }
            let (b, r) = (i64::from(b), i64::from(r));
            vec![Value::Int64(b * 100 + r), Value::VarChar(pad(b, r))]
        })
        .collect();
    assert_eq!(rows, expected);
    assert_eq!(gathered.weights.unwrap().values(), &[1, 1, 1, 50, 1]);
    let views = gathered
        .batch
        .column(1)
        .as_any()
        .downcast_ref::<StringViewArray>();
    let held: usize = views.unwrap().data_buffers().iter().map(|b| b.len()).sum();
    assert_eq!(held, payload);
}

#[test]
fn external_sort_keeps_late_dynamic_numeric_rows() {
    let (schema, key, batches) = late_dynamic_key();
    let run = |spill| {
        let out = Arc::new(SpoolBuffer::new());
        let sink = SortSink::new(Arc::clone(&schema), vec![key.clone()], Arc::clone(&out));
        execute_sort_fixture(sink, out, &batches, spill)
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>()
    };
    let expected = run(false);
    let actual = run(true);
    assert_eq!(actual.len(), 671);
    assert_eq!(actual, expected);
}

#[test]
fn external_topk_keeps_late_dynamic_numeric_rows_and_applies_offset() {
    let (schema, key, batches) = late_dynamic_key();
    let out = Arc::new(SpoolBuffer::new());
    let full = SortSink::new(Arc::clone(&schema), vec![key.clone()], Arc::clone(&out));
    let expected = execute_sort_fixture(full, out, &batches, false);
    for spill in [false, true] {
        let out = Arc::new(SpoolBuffer::new());
        let sink = TopKSink::new(
            Arc::clone(&schema),
            vec![key.clone()],
            520,
            17,
            Arc::clone(&out),
        );
        let rows = execute_sort_fixture(sink, out, &batches, spill);
        assert_eq!(rows.len(), 520);
        for (row, want) in rows.iter().zip(&expected[17..537]) {
            assert_eq!(row[0], want[0]);
        }
    }
}

#[test]
fn heterogeneous_timestamp_and_text_order_uses_sql_comparison_in_ram() {
    let (schema, mut key, batches) = late_dynamic_key();
    let VecExpr::Case {
        when_then,
        else_expr,
        ..
    } = &mut key.expr
    else {
        unreachable!();
    };
    when_then[0].1 = VecExpr::Literal(Value::Timestamp(1));
    *else_expr = Some(Box::new(VecExpr::Literal(Value::VarChar("0".into()))));

    let out = Arc::new(SpoolBuffer::new());
    let sort = SortSink::new(Arc::clone(&schema), vec![key.clone()], Arc::clone(&out));
    let expected = execute_sort_fixture(sort, out, &batches, false);
    assert_eq!(expected[0][0], Value::Int64(512));

    let out = Arc::new(SpoolBuffer::new());
    let topk = TopKSink::new(schema, vec![key], 8, 2, Arc::clone(&out));
    let actual = execute_sort_fixture(topk, out, &batches, false);
    assert_eq!(actual.len(), 8);
    for (row, want) in actual.iter().zip(&expected[2..10]) {
        assert_eq!(row[0], want[0]);
    }
}

fn late_text_sort_key() -> (SchemaRef, SortKeySpec, Vec<ExecBatch>) {
    let (schema, mut key, batches) = late_dynamic_key();
    let VecExpr::Case { else_expr, .. } = &mut key.expr else {
        unreachable!();
    };
    *else_expr = Some(Box::new(VecExpr::Literal(Value::VarChar("other".into()))));
    (schema, key, batches)
}

fn assert_incompatible_spilled_keys<S: PipelineSink>(sink: S, batches: &[ExecBatch]) {
    let cfg = sort_fixture_config(true);
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let mut local = sink.init_local(&ctx).unwrap();
    for batch in &batches[..4] {
        assert!(sink.consume(batch.clone(), &mut local, &ctx).unwrap());
    }
    assert!(stats.snapshot().bytes_spilled > 0);
    // Compare unlike families from homogeneous input batches as they meet in the merge.
    assert!(sink.consume(batches[4].clone(), &mut local, &ctx).unwrap());
    sink.combine(local, &ctx).unwrap();
    let error = sink.finalize(&ctx).unwrap_err();
    assert!(matches!(error, Error::SqlExec(msg) if msg.contains("incompatible types")));
    drop(sink);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn external_sort_rejects_incompatible_families_across_homogeneous_runs() {
    let (schema, key, batches) = late_text_sort_key();
    let out = Arc::new(SpoolBuffer::new());
    assert_incompatible_spilled_keys(SortSink::new(schema, vec![key], out), &batches);
}

#[test]
fn external_topk_validates_incompatible_families_beyond_the_limit() {
    let (schema, key, batches) = late_text_sort_key();
    let prefix = SortKeySpec {
        expr: VecExpr::Binary {
            left: Box::new(VecExpr::Column {
                index: 0,
                name: "id".into(),
                data_type: DataType::Int64,
            }),
            op: crate::sql::expr::BinaryOp::Gt,
            right: Box::new(VecExpr::Literal(Value::Int64(500))),
        },
        asc: true,
        nulls_first: false,
    };
    let out = Arc::new(SpoolBuffer::new());
    assert_incompatible_spilled_keys(
        TopKSink::new(schema, vec![prefix, key], 1, 0, out),
        &batches,
    );
}

#[test]
fn external_sort_and_topk_accept_different_families_under_distinct_prefixes() {
    let (schema, key, batches) = late_text_sort_key();
    let prefix = SortKeySpec {
        expr: VecExpr::Column {
            index: 1,
            name: "use_int".into(),
            data_type: DataType::Bool,
        },
        asc: true,
        nulls_first: false,
    };
    let order_by = vec![prefix, key];
    let run = |spill| {
        let out = Arc::new(SpoolBuffer::new());
        let sink = SortSink::new(Arc::clone(&schema), order_by.clone(), Arc::clone(&out));
        execute_sort_fixture(sink, out, &batches, spill)
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>()
    };
    let expected = run(false);
    assert_eq!(run(true), expected);
    let out = Arc::new(SpoolBuffer::new());
    let sink = TopKSink::new(schema, order_by, 80, 5, Arc::clone(&out));
    let ids = execute_sort_fixture(sink, out, &batches, true)
        .into_iter()
        .map(|row| row[0].clone())
        .collect::<Vec<_>>();
    assert_eq!(ids, expected[5..85]);
}

fn late_dynamic_window_ranks(
    partition_by: Vec<VecExpr>,
    (schema, key, batches): (SchemaRef, SortKeySpec, Vec<ExecBatch>),
) -> (Vec<Vec<Value>>, Vec<Vec<Value>>) {
    let out_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("use_int", DataType::Bool, false),
        ("int_key", DataType::Int64, false),
        ("float_key", DataType::Float64, true),
        ("pad", DataType::VarChar, false),
        ("rank", DataType::Int64, false),
        ("dense_rank", DataType::Int64, false),
    ]);
    let run = |spill| {
        let out = Arc::new(SpoolBuffer::new());
        let funcs = [WindowFuncKind::Rank, WindowFuncKind::DenseRank].map(|func| VecWindowFunc {
            func,
            args: Vec::new(),
            frame: WindowFrameSpec {
                units: WindowFrameUnits::Range,
                start: WindowFrameBoundSpec::UnboundedPreceding,
                end: WindowFrameBoundSpec::CurrentRow,
            },
            output_type: DataType::Int64,
        });
        let sink = WindowSink::new(
            Arc::clone(&schema),
            Arc::clone(&out_schema),
            partition_by.clone(),
            vec![key.clone()],
            funcs.into(),
            Arc::clone(&out),
        );
        execute_sort_fixture(sink, out, &batches, spill)
            .into_iter()
            .map(|row| vec![row[0].clone(), row[5].clone(), row[6].clone()])
            .collect()
    };
    (run(false), run(true))
}

#[test]
fn external_window_keeps_late_dynamic_numeric_rows_and_peer_ranks() {
    let (expected, actual) = late_dynamic_window_ranks(vec![], late_dynamic_key());
    assert_eq!(actual.len(), 671);
    assert_eq!(actual, expected);
}

#[test]
fn external_window_preserves_dynamic_and_losslessly_widened_partitions() {
    let partition = |first, second| VecExpr::Case {
        operand: None,
        when_then: vec![(
            VecExpr::Column {
                index: 1,
                name: "use_int".into(),
                data_type: DataType::Bool,
            },
            VecExpr::Literal(first),
        )],
        else_expr: Some(Box::new(VecExpr::Literal(second))),
    };
    let (ram, spill) = late_dynamic_window_ranks(
        vec![partition(Value::Int64(1), Value::Float64(1.0))],
        late_dynamic_key(),
    );
    assert_eq!(spill, ram);
    for id in [516, 670] {
        let row = spill.iter().find(|row| row[0] == Value::Int64(id)).unwrap();
        assert_eq!(row[1], Value::Int64(1), "partition rank for {id}");
    }

    let (unpartitioned, _) = late_dynamic_window_ranks(vec![], late_dynamic_key());
    let (ram, spill) = late_dynamic_window_ranks(
        vec![partition(Value::Int32(1), Value::Int64(1))],
        late_dynamic_key(),
    );
    assert_eq!(spill, ram);
    assert_eq!(spill, unpartitioned);
}

#[test]
fn external_window_accepts_different_order_families_in_distinct_partitions() {
    let partition = VecExpr::Column {
        index: 1,
        name: "use_int".into(),
        data_type: DataType::Bool,
    };
    let (ram, spill) = late_dynamic_window_ranks(vec![partition], late_text_sort_key());
    assert_eq!(spill.len(), 671);
    assert_eq!(spill, ram);
}

#[test]
fn numeric_sort_key_bytes_match_sql_comparison() {
    let values = [
        Value::Null,
        Value::Float32(f32::from_bits(0xff80_0001)),
        Value::Float32(f32::from_bits(0x7fc0_0001)),
        Value::Float64(f64::from_bits(0xfff0_0000_0100_0001)),
        Value::Float64(f64::from_bits(0x7ff8_0000_0100_0001)),
        Value::Float32(f32::NEG_INFINITY),
        Value::Float64(f64::INFINITY),
        Value::Float32(-0.0),
        Value::Float64(-0.0),
        Value::Float64(0.0),
        Value::Float32(0.0),
        Value::Int32(0),
        Value::Int32(-1),
        Value::Float32(0.25),
        Value::Float64(-0.25),
        Value::Int64(i64::MIN),
        Value::Int64(i64::MIN + 1),
        Value::Float64(i64::MIN as f64),
        Value::Int64(i64::MAX),
        Value::UInt64(1u64 << 63),
        Value::Float64((1u64 << 63) as f64),
        Value::Int64((1i64 << 53) + 1),
        Value::UInt64(1u64 << 53),
        Value::Float64((1u64 << 53) as f64),
        Value::Float64(((1u64 << 53) + 2) as f64),
        Value::UInt64(u64::MAX - 1),
        Value::UInt64(u64::MAX),
        Value::Float64(u64::MAX as f64),
    ];
    let cv = ColumnarValue::Dynamic(values.to_vec());
    for asc in [true, false] {
        for nulls_first in [true, false] {
            let spec = SortKeySpec {
                expr: VecExpr::Literal(Value::Null),
                asc,
                nulls_first,
            };
            let column = KeyColumn::order(&cv, &spec, SortKeyType::Numeric);
            let keys = encode_keys(&[column], None, values.len(), None).unwrap();
            for (a, va) in values.iter().enumerate() {
                for (b, vb) in values.iter().enumerate() {
                    assert_eq!(
                        keys.key_at(a).cmp(keys.key_at(b)),
                        compare_sort_values(va, vb, asc, nulls_first).unwrap(),
                        "mismatch for {va:?} and {vb:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn serial_sort_and_topk_stay_in_memory_with_many_configured_workers() {
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let rows: Vec<_> = (0..10_000).rev().map(|k| vec![Value::Int64(k)]).collect();
    let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());
    let order_by = vec![SortKeySpec {
        expr: VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        },
        asc: true,
        nulls_first: false,
    }];
    let config = ExecutionConfig {
        worker_threads: crate::exec::MAX_WORKER_THREADS,
        memory_limit_bytes: 2 * 1024 * 1024,
        ..ExecutionConfig::default()
    };
    let cancelled = AtomicBool::new(false);
    for topk in [false, true] {
        let stats = AtomicExecutionStats::default();
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let sink = if topk {
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                Arc::clone(&schema),
                order_by.clone(),
                5_000,
                10,
                Arc::clone(&output),
            ))
        } else {
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&schema),
                order_by.clone(),
                Arc::clone(&output),
            ))
        };
        let plan = Pipeline::new(
            "serial sort",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
            vec![],
            sink,
        )
        .with_serial(true);
        assert_eq!(plan.effective_workers(&ctx), 1);
        execute_pipeline(&plan, &ctx).unwrap();
        assert_eq!(stats.snapshot().spill_files_created, 0, "topk={topk}");

        let mut actual = Vec::new();
        for batch in output.batches() {
            batch.append_rows(&mut actual).unwrap();
        }
        let expected = if topk { 10..5_010 } else { 0..10_000 };
        assert_eq!(
            actual,
            expected.map(|k| vec![Value::Int64(k)]).collect::<Vec<_>>()
        );
    }
}

#[test]
fn sort_and_topk_parallel_handle_desc_nulls_first_and_total_cmp_floats() {
    let schema = arrow_schema_from_types(&[
        ("k", DataType::Float64, true),
        ("id", DataType::Int64, false),
    ]);
    let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001);
    let b1 = ExecBatch::new(
        rows_to_record_batch(
            &schema,
            &[
                vec![Value::Float64(0.0), Value::Int64(1)],
                vec![Value::Null, Value::Int64(2)],
                vec![Value::Float64(-0.0), Value::Int64(3)],
            ],
        )
        .unwrap(),
    );
    let b2 = ExecBatch::new(
        rows_to_record_batch(
            &schema,
            &[
                vec![Value::Float64(neg_nan), Value::Int64(4)],
                vec![Value::Float64(f64::NAN), Value::Int64(5)],
                vec![Value::Float64(1.0), Value::Int64(6)],
            ],
        )
        .unwrap(),
    );

    let ob = vec![SortKeySpec {
        expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "k".into(),
            data_type: DataType::Float64,
        }),
        asc: false,
        nulls_first: true,
    }];

    let cfg = ExecutionConfig {
        worker_threads: 4,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    // Full SortSink: NULLS FIRST, then DESC: NULL(2), +NaN(5), 1.0(6), +0.0(1), -0.0(3), -NaN(4)
    let sort_out = Arc::new(SpoolBuffer::new());
    let p_sort = Pipeline::new(
        "sort",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
            b1.clone(),
            b2.clone(),
        ])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(SortSink::new(
            Arc::clone(&schema),
            ob.clone(),
            Arc::clone(&sort_out),
        )),
    );
    execute_pipeline(&p_sort, &ctx).unwrap();
    let mut sorted_ids = Vec::new();
    for b in sort_out.batches() {
        let mut rows = Vec::new();
        b.append_rows(&mut rows).unwrap();
        sorted_ids.extend(rows.into_iter().map(|r| match r[1] {
            Value::Int64(v) => v,
            _ => unreachable!(),
        }));
    }
    assert_eq!(sorted_ids, vec![2, 5, 6, 1, 3, 4]);

    // TopKSink (LIMIT 3 OFFSET 1) -> [5, 6, 1]
    let topk_out = Arc::new(SpoolBuffer::new());
    let p_topk = Pipeline::new(
        "topk",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b1, b2])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(TopKSink::new(
            Arc::clone(&schema),
            ob,
            3,
            1,
            Arc::clone(&topk_out),
        )),
    );
    execute_pipeline(&p_topk, &ctx).unwrap();
    let mut topk_ids = Vec::new();
    for b in topk_out.batches() {
        let mut rows = Vec::new();
        b.append_rows(&mut rows).unwrap();
        topk_ids.extend(rows.into_iter().map(|r| match r[1] {
            Value::Int64(v) => v,
            _ => unreachable!(),
        }));
    }
    assert_eq!(topk_ids, vec![5, 6, 1]);
}

#[test]
fn topk_compacts_over_large_input_stream() {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let mut batches = Vec::new();
    for chunk in 0..20 {
        let rows: Vec<Vec<Value>> = (0..500)
            .map(|j| vec![Value::Int64(10_000 - (chunk * 500 + j))])
            .collect();
        batches.push(ExecBatch::new(
            rows_to_record_batch(&schema, &rows).unwrap(),
        ));
    }
    let ob = vec![SortKeySpec {
        expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "v".into(),
            data_type: DataType::Int64,
        }),
        asc: true,
        nulls_first: false,
    }];
    let out = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "topk_compact",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
        vec![],
        crate::exec::pipeline::BoxedSink::new(TopKSink::new(schema, ob, 5, 2, Arc::clone(&out))),
    );
    let cfg = ExecutionConfig {
        worker_threads: 4,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&p, &ctx).unwrap();

    let mut vals = Vec::new();
    for b in out.batches() {
        b.append_rows(&mut vals).unwrap();
    }
    assert_eq!(
        vals,
        vec![
            vec![Value::Int64(3)],
            vec![Value::Int64(4)],
            vec![Value::Int64(5)],
            vec![Value::Int64(6)],
            vec![Value::Int64(7)],
        ]
    );
}

#[test]
fn topk_local_allocates_heap_lazily() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let local = TopKLocal::new(ctx.reserve_memory("test"), false);
    assert_eq!(local.heap.capacity(), 0);
}

#[test]
fn try_sort_by_is_stable_and_propagates_first_error() {
    let mut items: Vec<(i32, usize)> = (0..64).map(|i| ((i % 7) as i32, i)).collect();
    try_sort_by(&mut items, |a, b| Ok(a.0.cmp(&b.0))).unwrap();
    for w in items.windows(2) {
        assert!(w[0].0 <= w[1].0);
        if w[0].0 == w[1].0 {
            assert!(w[0].1 < w[1].1, "try_sort_by must preserve equal-key order");
        }
    }

    let mut fail_items: Vec<usize> = (0..64).collect();
    let mut calls_after_err = 0usize;
    let mut errored = false;
    let err = try_sort_by(&mut fail_items, |a, b| {
        if errored {
            calls_after_err += 1;
        }
        if (a + b) % 5 == 0 {
            errored = true;
            return Err(crate::error::Error::SqlExec("incomparable".into()));
        }
        Ok(a.cmp(&b))
    })
    .unwrap_err();
    assert!(matches!(err, crate::error::Error::SqlExec(_)));
    assert_eq!(calls_after_err, 0);
}

#[test]
fn topk_cross_batch_heterogeneous_coalesce_and_case_match_sort() {
    use crate::sql::expr::{BinaryOp, ScalarFunc};

    let cfg = ExecutionConfig {
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let run_both =
        |schema: &SchemaRef, batches: Vec<ExecBatch>, ob: Vec<SortKeySpec>, limit: usize| {
            let sort_out = Arc::new(SpoolBuffer::new());
            let p_sort = Pipeline::new(
                "sort_ref",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches.clone())),
                vec![],
                crate::exec::pipeline::BoxedSink::new(SortSink::new(
                    Arc::clone(schema),
                    ob.clone(),
                    Arc::clone(&sort_out),
                )),
            );
            execute_pipeline(&p_sort, &ctx).unwrap();
            let mut sort_rows = Vec::new();
            for b in sort_out.batches() {
                b.append_rows(&mut sort_rows).unwrap();
            }
            sort_rows.truncate(limit);

            let topk_out = Arc::new(SpoolBuffer::new());
            let p_topk = Pipeline::new(
                "topk_test",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
                vec![],
                crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                    Arc::clone(schema),
                    ob,
                    limit,
                    0,
                    Arc::clone(&topk_out),
                )),
            );
            execute_pipeline(&p_topk, &ctx).unwrap();
            let mut topk_rows = Vec::new();
            for b in topk_out.batches() {
                b.append_rows(&mut topk_rows).unwrap();
            }
            (sort_rows, topk_rows)
        };

    // 1. COALESCE(int32_col, 100_i64): batch 0 is Array(Int32), batch 1 is Scalar(Int64(100)).
    let coalesce_schema =
        arrow_schema_from_types(&[("k", DataType::Int32, true), ("id", DataType::Int64, false)]);
    let cb0 = ExecBatch::new(
        rows_to_record_batch(
            &coalesce_schema,
            &[
                vec![Value::Int32(5), Value::Int64(1)],
                vec![Value::Int32(200), Value::Int64(2)],
                vec![Value::Int32(10), Value::Int64(3)],
            ],
        )
        .unwrap(),
    );
    let cb1 = ExecBatch::new(
        rows_to_record_batch(
            &coalesce_schema,
            &[
                vec![Value::Null, Value::Int64(4)],
                vec![Value::Null, Value::Int64(5)],
            ],
        )
        .unwrap(),
    );
    let coalesce_ob = vec![
        SortKeySpec {
            expr: VecExpr::ScalarFunc {
                func: ScalarFunc::Coalesce,
                args: vec![
                    VecExpr::Column {
                        index: 0,
                        name: "k".into(),
                        data_type: DataType::Int32,
                    },
                    VecExpr::Literal(Value::Int64(100)),
                ],
            },
            asc: true,
            nulls_first: false,
        },
        SortKeySpec {
            expr: VecExpr::Column {
                index: 1,
                name: "id".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        },
    ];
    let (sort_rows, topk_rows) = run_both(&coalesce_schema, vec![cb0, cb1], coalesce_ob, 2);
    assert_eq!(topk_rows, sort_rows);
    assert_eq!(
        topk_rows,
        vec![
            vec![Value::Int32(5), Value::Int64(1)],
            vec![Value::Int32(10), Value::Int64(3)],
        ]
    );

    // 2. CASE WHEN b THEN Int64(-100) ELSE UInt64(5) END across homogeneous-per-batch inputs.
    let case_schema =
        arrow_schema_from_types(&[("b", DataType::Bool, false), ("id", DataType::Int64, false)]);
    let kb0 = ExecBatch::new(
        rows_to_record_batch(
            &case_schema,
            &[
                vec![Value::Bool(true), Value::Int64(1)],
                vec![Value::Bool(true), Value::Int64(2)],
            ],
        )
        .unwrap(),
    );
    let kb1 = ExecBatch::new(
        rows_to_record_batch(
            &case_schema,
            &[
                vec![Value::Bool(false), Value::Int64(3)],
                vec![Value::Bool(false), Value::Int64(4)],
            ],
        )
        .unwrap(),
    );
    let case_ob = vec![
        SortKeySpec {
            expr: VecExpr::Case {
                operand: None,
                when_then: vec![(
                    VecExpr::Column {
                        index: 0,
                        name: "b".into(),
                        data_type: DataType::Bool,
                    },
                    VecExpr::Literal(Value::Int64(-100)),
                )],
                else_expr: Some(Box::new(VecExpr::Literal(Value::UInt64(5)))),
            },
            asc: true,
            nulls_first: false,
        },
        SortKeySpec {
            expr: VecExpr::Column {
                index: 1,
                name: "id".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        },
    ];
    let (sort_rows, topk_rows) = run_both(&case_schema, vec![kb0, kb1], case_ob, 2);
    assert_eq!(topk_rows, sort_rows);
    assert_eq!(
        topk_rows,
        vec![
            vec![Value::Bool(true), Value::Int64(1)],
            vec![Value::Bool(true), Value::Int64(2)],
        ]
    );

    // 3. All-null batch followed by concrete Int32 batch, then concrete Int64 batch.
    let staged_schema = arrow_schema_from_types(&[
        ("tag", DataType::Int32, false),
        ("v32", DataType::Int32, true),
        ("v64", DataType::Int64, true),
        ("id", DataType::Int64, false),
    ]);
    let sb0 = ExecBatch::new(
        rows_to_record_batch(
            &staged_schema,
            &[
                vec![Value::Int32(0), Value::Null, Value::Null, Value::Int64(1)],
                vec![Value::Int32(0), Value::Null, Value::Null, Value::Int64(2)],
            ],
        )
        .unwrap(),
    );
    let sb1 = ExecBatch::new(
        rows_to_record_batch(
            &staged_schema,
            &[
                vec![
                    Value::Int32(1),
                    Value::Int32(5),
                    Value::Null,
                    Value::Int64(3),
                ],
                vec![
                    Value::Int32(1),
                    Value::Int32(500),
                    Value::Null,
                    Value::Int64(4),
                ],
            ],
        )
        .unwrap(),
    );
    let sb2 = ExecBatch::new(
        rows_to_record_batch(
            &staged_schema,
            &[
                vec![
                    Value::Int32(2),
                    Value::Null,
                    Value::Int64(100),
                    Value::Int64(5),
                ],
                vec![
                    Value::Int32(2),
                    Value::Null,
                    Value::Int64(200),
                    Value::Int64(6),
                ],
            ],
        )
        .unwrap(),
    );
    let tag_col = VecExpr::Column {
        index: 0,
        name: "tag".into(),
        data_type: DataType::Int32,
    };
    let staged_expr = VecExpr::Case {
        operand: None,
        when_then: vec![
            (
                VecExpr::Binary {
                    left: Box::new(tag_col.clone()),
                    op: BinaryOp::Eq,
                    right: Box::new(VecExpr::Literal(Value::Int32(0))),
                },
                VecExpr::Literal(Value::Null),
            ),
            (
                VecExpr::Binary {
                    left: Box::new(tag_col),
                    op: BinaryOp::Eq,
                    right: Box::new(VecExpr::Literal(Value::Int32(1))),
                },
                VecExpr::Column {
                    index: 1,
                    name: "v32".into(),
                    data_type: DataType::Int32,
                },
            ),
        ],
        else_expr: Some(Box::new(VecExpr::Column {
            index: 2,
            name: "v64".into(),
            data_type: DataType::Int64,
        })),
    };
    let staged_ob = vec![
        SortKeySpec {
            expr: staged_expr,
            asc: true,
            nulls_first: false,
        },
        SortKeySpec {
            expr: VecExpr::Column {
                index: 3,
                name: "id".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        },
    ];
    let (sort_rows, topk_rows) = run_both(&staged_schema, vec![sb0, sb1, sb2], staged_ob, 2);
    assert_eq!(topk_rows, sort_rows);
    assert_eq!(topk_rows[0][3], Value::Int64(3));
    assert_eq!(topk_rows[1][3], Value::Int64(5));
}

#[test]
fn sort_and_topk_dynamic_mixed_types_return_sql_exec_error_without_panic() {
    let schema = arrow_schema_from_types(&[
        ("flag", DataType::Bool, false),
        ("n", DataType::Int64, false),
        ("s", DataType::VarChar, false),
    ]);
    let rows: Vec<Vec<Value>> = (0..64)
        .map(|i| {
            vec![
                Value::Bool(i % 2 == 0),
                Value::Int64(64 - i),
                Value::VarChar(format!("s{i:02}")),
            ]
        })
        .collect();
    let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());

    let ob = vec![SortKeySpec {
        expr: VecExpr::Case {
            operand: None,
            when_then: vec![(
                VecExpr::Column {
                    index: 0,
                    name: "flag".into(),
                    data_type: DataType::Bool,
                },
                VecExpr::Column {
                    index: 1,
                    name: "n".into(),
                    data_type: DataType::Int64,
                },
            )],
            else_expr: Some(Box::new(VecExpr::Column {
                index: 2,
                name: "s".into(),
                data_type: DataType::VarChar,
            })),
        },
        asc: true,
        nulls_first: false,
    }];

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let sort_out = Arc::new(SpoolBuffer::new());
    let p_sort = Pipeline::new(
        "sort_dyn_err",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(SortSink::new(
            Arc::clone(&schema),
            ob.clone(),
            sort_out,
        )),
    );
    let sort_err = execute_pipeline(&p_sort, &ctx).unwrap_err();
    assert!(
        matches!(sort_err, crate::error::Error::SqlExec(_)),
        "expected SqlExec error from SortSink, got {sort_err:?}"
    );

    let topk_out = Arc::new(SpoolBuffer::new());
    let p_topk = Pipeline::new(
        "topk_dyn_err",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(TopKSink::new(schema, ob, 10, 0, topk_out)),
    );
    let topk_err = execute_pipeline(&p_topk, &ctx).unwrap_err();
    assert!(
        matches!(topk_err, crate::error::Error::SqlExec(_)),
        "expected SqlExec error from TopKSink, got {topk_err:?}"
    );
}

#[cfg(target_pointer_width = "64")]
#[test]
fn sort_and_topk_reject_zero_col_batch_exceeding_u32_max_without_allocating() {
    let schema = arrow_schema_from_types(&[]);
    let huge_rows = (u32::MAX as usize) + 1;
    let huge = zero_col_record_batch(Arc::clone(&schema), huge_rows).unwrap();

    let sort_err = sort_batch_indices(&huge, &[], &[], None).unwrap_err();
    assert!(
        matches!(sort_err, Error::SqlExec(_)),
        "expected SqlExec error from sort_batch_indices, got {sort_err:?}"
    );

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let out = Arc::new(SpoolBuffer::new());
    let p_topk = Pipeline::new(
        "topk_u32_overflow",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![ExecBatch::new(
            huge,
        )])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(TopKSink::new(schema, vec![], 5, 0, out)),
    );
    let topk_err = execute_pipeline(&p_topk, &ctx).unwrap_err();
    assert!(
        matches!(topk_err, Error::SqlExec(_)),
        "expected SqlExec error from TopKSink, got {topk_err:?}"
    );
}

/// An unordered top-k replays spilled runs through `topk_run_read`, which no SQL plan
/// reaches. Refuse the read at its first, second, middle and last block, with and without
/// an OFFSET. Each run returns the same rows or a clean refusal.
#[test]
fn unordered_topk_replay_reads_are_exact_or_refused_cleanly() {
    use crate::exec::spill::memory::{record_admission_labels, refuse_nth_labelled};
    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("pad", DataType::VarChar, false),
    ]);
    let cfg = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        worker_threads: 1,
        target_batch_size: 64,
        ..ExecutionConfig::default()
    };
    for (limit, offset) in [(900, 0), (700, 150)] {
        let run = || {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let batches = (0..1_000i64)
                .collect::<Vec<_>>()
                .chunks(50)
                .map(|ids| {
                    let rows: Vec<Vec<Value>> = ids
                        .iter()
                        .map(|id| vec![Value::Int64(*id), Value::VarChar("p".repeat(400))])
                        .collect();
                    ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
                })
                .collect();
            let out = Arc::new(SpoolBuffer::new());
            let pipe = Pipeline::new(
                "unordered_topk",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
                vec![],
                crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                    Arc::clone(&schema),
                    vec![],
                    limit,
                    offset,
                    Arc::clone(&out),
                )),
            );
            let result = execute_pipeline(&pipe, &ctx).and_then(|()| {
                let source = SpoolSource::new_ordered(Arc::clone(&out));
                let mut local = source.init_local(&ctx)?;
                let mut ids = Vec::new();
                while let Some(batch) = source.next_batch(&mut local, &ctx)? {
                    let mut rows = Vec::new();
                    batch.append_rows(&mut rows)?;
                    ids.extend(rows.into_iter().map(|row| row[0].clone()));
                }
                Ok(ids)
            });
            drop((pipe, out));
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
            result
        };
        let (expected, labels) = record_admission_labels(run);
        let expected = expected.unwrap();
        assert_eq!(expected.len(), limit);
        let reads = labels.iter().filter(|&&l| l == "topk_run_read").count();
        assert!(reads > 2, "{labels:?}");
        let mut positions = vec![0, 1, reads / 2, reads - 1];
        positions.dedup();
        for nth in positions {
            let (result, fired) = refuse_nth_labelled("topk_run_read", nth, run);
            assert!(fired, "read {nth}/{reads}");
            match result {
                Ok(ids) => assert_eq!(ids, expected, "read {nth}"),
                Err(Error::MemoryLimitExceeded { .. }) => {}
                Err(error) => panic!("read {nth}: {error}"),
            }
        }
    }
}

#[test]
fn sort_and_topk_sinks_respect_cancellation() {
    use std::sync::atomic::Ordering as AtomicOrdering;

    struct CancelAfterOneOp {
        fired: AtomicBool,
    }
    impl crate::exec::pipeline::VectorizedOp for CancelAfterOneOp {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn process(
            &self,
            batch: ExecBatch,
            _local: &mut (),
            ctx: &ExecContext<'_>,
            emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
        ) -> Result<bool> {
            if !self.fired.swap(true, AtomicOrdering::Relaxed) {
                ctx.cancel();
            }
            emit(batch)
        }
    }

    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let batch = ExecBatch::new(
        rows_to_record_batch(&schema, &[vec![Value::Int64(3)], vec![Value::Int64(1)]]).unwrap(),
    );
    let ob = vec![SortKeySpec {
        expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "v".into(),
            data_type: DataType::Int64,
        }),
        asc: true,
        nulls_first: false,
    }];

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let live_flag = AtomicBool::new(false);
    let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
    let cancel_flag = AtomicBool::new(true);
    let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

    // 1. SortSink direct consume / combine / finalize + mid-run cancellation
    {
        let out = Arc::new(SpoolBuffer::new());
        let sink = SortSink::new(Arc::clone(&schema), ob.clone(), Arc::clone(&out));
        let mut local = sink.init_local(&live_ctx).unwrap();
        assert!(matches!(
            sink.consume(batch.clone(), &mut local, &cancel_ctx),
            Err(Error::Cancelled)
        ));
        sink.consume(batch.clone(), &mut local, &live_ctx).unwrap();
        assert!(matches!(
            sink.combine(local, &cancel_ctx),
            Err(Error::Cancelled)
        ));
        assert!(sink.shared.lock().unwrap().staged.is_empty());

        let mut local2 = sink.init_local(&live_ctx).unwrap();
        sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
        sink.combine(local2, &live_ctx).unwrap();
        assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
        assert!(sink.shared.lock().unwrap().staged.is_empty());
        assert!(out.batches().is_empty());

        let mid_out = Arc::new(SpoolBuffer::new());
        let mid_flag = AtomicBool::new(false);
        let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
        let p = Pipeline::new(
            "sort_mid_cancel",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                batch.clone(),
                batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                fired: AtomicBool::new(false),
            })],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&schema),
                ob.clone(),
                Arc::clone(&mid_out),
            )),
        );
        assert!(matches!(
            execute_pipeline(&p, &mid_ctx),
            Err(Error::Cancelled)
        ));
        assert!(mid_out.batches().is_empty());
    }

    // 2. TopKSink direct consume / combine / finalize + mid-run cancellation
    {
        let out = Arc::new(SpoolBuffer::new());
        let sink = TopKSink::new(Arc::clone(&schema), ob.clone(), 2, 0, Arc::clone(&out));
        let mut local = sink.init_local(&live_ctx).unwrap();
        assert!(matches!(
            sink.consume(batch.clone(), &mut local, &cancel_ctx),
            Err(Error::Cancelled)
        ));
        sink.consume(batch.clone(), &mut local, &live_ctx).unwrap();
        assert!(matches!(
            sink.combine(local, &cancel_ctx),
            Err(Error::Cancelled)
        ));
        assert!(sink.shared.lock().unwrap().staged.is_empty());

        let mut local2 = sink.init_local(&live_ctx).unwrap();
        sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
        sink.combine(local2, &live_ctx).unwrap();
        assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
        assert!(sink.shared.lock().unwrap().staged.is_empty());
        assert!(out.batches().is_empty());

        let mid_out = Arc::new(SpoolBuffer::new());
        let mid_flag = AtomicBool::new(false);
        let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
        let p = Pipeline::new(
            "topk_mid_cancel",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                batch.clone(),
                batch,
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                fired: AtomicBool::new(false),
            })],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                schema,
                ob,
                2,
                0,
                Arc::clone(&mid_out),
            )),
        );
        assert!(matches!(
            execute_pipeline(&p, &mid_ctx),
            Err(Error::Cancelled)
        ));
        assert!(mid_out.batches().is_empty());
    }
}

#[test]
fn sort_and_topk_preserve_zset_weights_lockstep_including_mixed_streams() {
    use arrow_array::Int64Array;

    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("id", DataType::Int64, false),
    ]);
    // Weighted batch with negative and multiplicity weights (unsorted keys).
    let b_weighted = ExecBatch::with_weights(
        rows_to_record_batch(
            &schema,
            &[
                vec![Value::Int64(30), Value::Int64(1)],
                vec![Value::Int64(10), Value::Int64(2)],
                vec![Value::Int64(50), Value::Int64(3)],
                vec![Value::Int64(20), Value::Int64(4)],
            ],
        )
        .unwrap(),
        Int64Array::from(vec![-3i64, 5, 2, -1]),
    )
    .unwrap();
    // Unweighted batch mixed into the same stream (must promote to +1).
    let b_unweighted = ExecBatch::new(
        rows_to_record_batch(
            &schema,
            &[
                vec![Value::Int64(40), Value::Int64(5)],
                vec![Value::Int64(15), Value::Int64(6)],
            ],
        )
        .unwrap(),
    );

    let ob = vec![SortKeySpec {
        expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        }),
        asc: true,
        nulls_first: false,
    }];

    // Expected sorted order by k ASC:
    // (10, id=2, w=5), (15, id=6, w=1), (20, id=4, w=-1),
    // (30, id=1, w=-3), (40, id=5, w=1), (50, id=3, w=2)
    let expected_full = vec![
        (10i64, 2i64, 5i64),
        (15, 6, 1),
        (20, 4, -1),
        (30, 1, -3),
        (40, 5, 1),
        (50, 3, 2),
    ];

    for workers in [1usize, 4] {
        let cfg = ExecutionConfig {
            worker_threads: workers,
            target_batch_size: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. SortSink across mixed weighted + unweighted batches
        let sort_out = Arc::new(SpoolBuffer::new());
        let p_sort = Pipeline::new(
            "sort_weighted",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                b_weighted.clone(),
                b_unweighted.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(SortSink::new(
                Arc::clone(&schema),
                ob.clone(),
                Arc::clone(&sort_out),
            )),
        );
        execute_pipeline(&p_sort, &ctx).unwrap();
        let mut got_sort = Vec::new();
        for b in sort_out.batches() {
            let ws = b.weights_slice().expect("SortSink must preserve weights");
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            assert_eq!(rows.len(), ws.len());
            for (row, &w) in rows.into_iter().zip(ws.iter()) {
                let Value::Int64(k) = row[0] else {
                    unreachable!()
                };
                let Value::Int64(id) = row[1] else {
                    unreachable!()
                };
                got_sort.push((k, id, w));
            }
        }
        assert_eq!(got_sort, expected_full);

        // 2. TopKSink (LIMIT 3 OFFSET 1) across mixed weighted + unweighted batches
        let topk_out = Arc::new(SpoolBuffer::new());
        let p_topk = Pipeline::new(
            "topk_weighted",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                b_weighted.clone(),
                b_unweighted.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                Arc::clone(&schema),
                ob.clone(),
                3,
                1,
                Arc::clone(&topk_out),
            )),
        );
        execute_pipeline(&p_topk, &ctx).unwrap();
        let mut got_topk = Vec::new();
        for b in topk_out.batches() {
            let ws = b.weights_slice().expect("TopKSink must preserve weights");
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            assert_eq!(rows.len(), ws.len());
            for (row, &w) in rows.into_iter().zip(ws.iter()) {
                let Value::Int64(k) = row[0] else {
                    unreachable!()
                };
                let Value::Int64(id) = row[1] else {
                    unreachable!()
                };
                got_topk.push((k, id, w));
            }
        }
        assert_eq!(got_topk, expected_full[1..4]);

        // 3. Single weighted batch through TopKSink (exercises batches.len() == 1 path)
        let topk_single_out = Arc::new(SpoolBuffer::new());
        let p_topk_single = Pipeline::new(
            "topk_weighted_single",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                b_weighted.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                Arc::clone(&schema),
                ob.clone(),
                2,
                1,
                Arc::clone(&topk_single_out),
            )),
        );
        execute_pipeline(&p_topk_single, &ctx).unwrap();
        let mut got_single = Vec::new();
        for b in topk_single_out.batches() {
            let ws = b.weights_slice().expect("TopKSink must preserve weights");
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            for (row, &w) in rows.into_iter().zip(ws.iter()) {
                let Value::Int64(k) = row[0] else {
                    unreachable!()
                };
                let Value::Int64(id) = row[1] else {
                    unreachable!()
                };
                got_single.push((k, id, w));
            }
        }
        assert_eq!(got_single, vec![(20, 4, -1), (30, 1, -3)]);
    }

    // 4. Unweighted inputs stay unweighted (`weights: None`, zero overhead).
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let unweighted_out = Arc::new(SpoolBuffer::new());
    let p_unw = Pipeline::new(
        "sort_unweighted",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b_unweighted])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(SortSink::new(
            Arc::clone(&schema),
            ob,
            Arc::clone(&unweighted_out),
        )),
    );
    execute_pipeline(&p_unw, &ctx).unwrap();
    for b in unweighted_out.batches() {
        assert!(b.weights.is_none());
    }
}

#[test]
fn sort_sink_evaluates_fallible_order_by_on_single_row() {
    use crate::sql::expr::BinaryOp;

    let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
    let batch = ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(0)]]).unwrap());
    let div_expr = VecExpr::from_bound(&BoundExpr::Binary {
        left: Box::new(BoundExpr::Literal(Value::Int64(1))),
        op: BinaryOp::Div,
        right: Box::new(BoundExpr::ColumnRef {
            index: 0,
            name: "x".into(),
            data_type: DataType::Int64,
        }),
    });
    let ob = vec![SortKeySpec {
        expr: div_expr,
        asc: true,
        nulls_first: false,
    }];
    let out = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "sort_single_row_fallible",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(SortSink::new(schema, ob, out)),
    );
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::SqlExec(_))));
}

#[test]
fn topk_limit_zero_with_large_offset_has_zero_heap_cap_and_emits_empty() {
    let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
    let batch = ExecBatch::new(
        rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]]).unwrap(),
    );
    let ob = vec![SortKeySpec {
        expr: VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "x".into(),
            data_type: DataType::Int64,
        }),
        asc: true,
        nulls_first: false,
    }];
    let out = Arc::new(SpoolBuffer::new());
    let sink = TopKSink::new(schema, ob, 0, 100_000, Arc::clone(&out));
    assert_eq!(sink.heap_cap, 0);

    let p = Pipeline::new(
        "topk_limit_zero",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(sink),
    );
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&p, &ctx).unwrap();
    assert!(out.batches().is_empty());
}

#[test]
fn topk_single_thread_compacts_utf8view_buffers_to_o_k_over_reverse_stream() {
    use arrow_array::builder::StringViewBuilder;
    use arrow_array::{Int64Array, StringViewArray};

    fn retained_string_view_bytes(batches: &[ExecBatch]) -> usize {
        batches
            .iter()
            .map(|b| {
                let arr = b
                    .batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                arr.data_buffers()
                    .iter()
                    .map(|buf| {
                        buf.capacity()
                            .max(buf.ptr_offset().saturating_add(buf.len()))
                    })
                    .sum::<usize>()
            })
            .sum()
    }

    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("payload", DataType::VarChar, false),
    ]);

    // 20 batches x 1,000 rows of 256-byte Utf8View strings in strictly descending key order
    // (20_000 down to 1). Every batch improves the heap and `retained_rows` crosses 4096
    // four times, deterministically invoking `TopKLocal::compact()` >= 4 times.
    let mut batches = Vec::with_capacity(20);
    for chunk in 0..20usize {
        let mut keys = Vec::with_capacity(1_000);
        let mut sv = StringViewBuilder::with_capacity(1_000);
        for j in 0..1_000usize {
            let key = (20_000 - (chunk * 1_000 + j)) as i64;
            let s = format!("row_{key:05}_{:x<246}", "");
            debug_assert_eq!(s.len(), 256);
            keys.push(key);
            sv.append_value(&s);
        }
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(keys)), Arc::new(sv.finish())],
        )
        .unwrap();
        batches.push(ExecBatch::new(rb));
    }
    let total_input_bytes = retained_string_view_bytes(&batches);
    assert!(
        total_input_bytes >= 20 * 1_000 * 256,
        "expected >= 5 MiB input Utf8View buffers, got {total_input_bytes}"
    );

    let ob = vec![SortKeySpec {
        expr: VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        },
        asc: true,
        nulls_first: false,
    }];
    let out = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "topk_compact_utf8view_f007",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
        vec![],
        crate::exec::pipeline::BoxedSink::new(TopKSink::new(
            Arc::clone(&schema),
            ob,
            5,
            0,
            Arc::clone(&out),
        )),
    );
    let cfg = ExecutionConfig {
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&p, &ctx).unwrap();

    let retained = retained_string_view_bytes(out.batches());
    assert!(
        retained <= 8 * 1024,
        "expected TopK compacted Utf8View buffers <= 8 KiB (O(k)), got {retained} bytes"
    );

    let mut rows = Vec::new();
    for b in out.batches() {
        b.append_rows(&mut rows).unwrap();
    }
    let expected: Vec<Vec<Value>> = (1..=5i64)
        .map(|k| {
            vec![
                Value::Int64(k),
                Value::VarChar(format!("row_{k:05}_{:x<246}", "")),
            ]
        })
        .collect();
    assert_eq!(rows, expected);
}

#[test]
fn sort_and_topk_multi_col_offset_past_end_chunked_and_zero_col() {
    let cfg_chunk3 = ExecutionConfig {
        worker_threads: 1,
        target_batch_size: 3,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg_chunk3, &stats, &cancelled);

    // 1. Multi-column sort `(k1 ASC NULLS FIRST, k2 DESC NULLS LAST)` with chunked output (target_batch_size = 3)
    let schema = arrow_schema_from_types(&[
        ("k1", DataType::Int64, true),
        ("k2", DataType::VarChar, true),
        ("id", DataType::Int64, false),
    ]);
    let input_rows = vec![
        vec![Value::Int64(2), Value::VarChar("a".into()), Value::Int64(1)],
        vec![Value::Null, Value::VarChar("a".into()), Value::Int64(2)],
        vec![Value::Int64(1), Value::Null, Value::Int64(3)],
        vec![Value::Int64(1), Value::VarChar("b".into()), Value::Int64(4)],
        vec![Value::Null, Value::Null, Value::Int64(5)],
        vec![Value::Int64(1), Value::VarChar("a".into()), Value::Int64(6)],
        vec![Value::Null, Value::VarChar("z".into()), Value::Int64(7)],
        vec![Value::Int64(2), Value::Null, Value::Int64(8)],
        vec![Value::Int64(2), Value::VarChar("c".into()), Value::Int64(9)],
        vec![
            Value::Int64(1),
            Value::VarChar("c".into()),
            Value::Int64(10),
        ],
    ];
    let batch = ExecBatch::new(rows_to_record_batch(&schema, &input_rows).unwrap());
    let ob = vec![
        SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "k1".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: true,
        },
        SortKeySpec {
            expr: VecExpr::Column {
                index: 1,
                name: "k2".into(),
                data_type: DataType::VarChar,
            },
            asc: false,
            nulls_first: false,
        },
    ];

    // Expected order by `(k1 ASC NULLS FIRST, k2 DESC NULLS LAST)`:
    // (NULL, "z", 7), (NULL, "a", 2), (NULL, NULL, 5),
    // (1, "c", 10), (1, "b", 4), (1, "a", 6), (1, NULL, 3),
    // (2, "c", 9), (2, "a", 1), (2, NULL, 8)
    let expected_ids = vec![7i64, 2, 5, 10, 4, 6, 3, 9, 1, 8];

    // SortSink with target_batch_size = 3 -> chunks of [3, 3, 3, 1]
    let sort_out = Arc::new(SpoolBuffer::new());
    let p_sort = Pipeline::new(
        "sort_multi_col_chunk3",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(SortSink::new(
            Arc::clone(&schema),
            ob.clone(),
            Arc::clone(&sort_out),
        )),
    );
    execute_pipeline(&p_sort, &ctx).unwrap();
    let chunk_lens: Vec<usize> = sort_out.batches().iter().map(ExecBatch::num_rows).collect();
    assert_eq!(chunk_lens, vec![3, 3, 3, 1]);
    let mut got_ids = Vec::new();
    for b in sort_out.batches() {
        let mut rows = Vec::new();
        b.append_rows(&mut rows).unwrap();
        got_ids.extend(rows.into_iter().map(|r| match r[2] {
            Value::Int64(id) => id,
            _ => unreachable!(),
        }));
    }
    assert_eq!(got_ids, expected_ids);

    // TopKSink (limit = 7, offset = 1) with target_batch_size = 3 -> chunks of [3, 3, 1]
    let topk_out = Arc::new(SpoolBuffer::new());
    let p_topk = Pipeline::new(
        "topk_multi_col_chunk3",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(TopKSink::new(
            Arc::clone(&schema),
            ob.clone(),
            7,
            1,
            Arc::clone(&topk_out),
        )),
    );
    execute_pipeline(&p_topk, &ctx).unwrap();
    let topk_lens: Vec<usize> = topk_out.batches().iter().map(ExecBatch::num_rows).collect();
    assert_eq!(topk_lens, vec![3, 3, 1]);
    let mut topk_ids = Vec::new();
    for b in topk_out.batches() {
        let mut rows = Vec::new();
        b.append_rows(&mut rows).unwrap();
        topk_ids.extend(rows.into_iter().map(|r| match r[2] {
            Value::Int64(id) => id,
            _ => unreachable!(),
        }));
    }
    assert_eq!(topk_ids, expected_ids[1..8]);

    // 2. TopKSink with offset >= N -> empty output (both offset == N and offset > N)
    for offset in [10usize, 50] {
        let empty_out = Arc::new(SpoolBuffer::new());
        let p_off = Pipeline::new(
            "topk_offset_ge_n",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(TopKSink::new(
                Arc::clone(&schema),
                ob.clone(),
                5,
                offset,
                Arc::clone(&empty_out),
            )),
        );
        execute_pipeline(&p_off, &ctx).unwrap();
        assert!(
            empty_out.batches().is_empty(),
            "expected empty output for offset={offset} >= N=10"
        );
    }

    // 3. 0-column SortSink and TopKSink (including chunking and offset >= N)
    let zero_schema = arrow_schema_from_types(&[]);
    let zb1 = ExecBatch::new(zero_col_record_batch(Arc::clone(&zero_schema), 4).unwrap());
    let zb2 = ExecBatch::new(zero_col_record_batch(Arc::clone(&zero_schema), 3).unwrap());

    let z_sort_out = Arc::new(SpoolBuffer::new());
    let p_zsort = Pipeline::new(
        "zero_col_sort",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
            zb1.clone(),
            zb2.clone(),
        ])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(SortSink::new(
            Arc::clone(&zero_schema),
            vec![],
            Arc::clone(&z_sort_out),
        )),
    );
    execute_pipeline(&p_zsort, &ctx).unwrap();
    let z_sort_lens: Vec<usize> = z_sort_out
        .batches()
        .iter()
        .map(ExecBatch::num_rows)
        .collect();
    assert_eq!(z_sort_lens, vec![3, 3, 1]);
    assert!(z_sort_out.batches().iter().all(|b| b.num_columns() == 0));

    let z_topk_out = Arc::new(SpoolBuffer::new());
    let p_ztopk = Pipeline::new(
        "zero_col_topk",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
            zb1.clone(),
            zb2.clone(),
        ])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(TopKSink::new(
            Arc::clone(&zero_schema),
            vec![],
            4,
            2,
            Arc::clone(&z_topk_out),
        )),
    );
    execute_pipeline(&p_ztopk, &ctx).unwrap();
    let z_topk_lens: Vec<usize> = z_topk_out
        .batches()
        .iter()
        .map(ExecBatch::num_rows)
        .collect();
    assert_eq!(z_topk_lens, vec![3, 1]);
    assert!(z_topk_out.batches().iter().all(|b| b.num_columns() == 0));

    let z_empty_out = Arc::new(SpoolBuffer::new());
    let p_zempty = Pipeline::new(
        "zero_col_topk_empty",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![zb1, zb2])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(TopKSink::new(
            zero_schema,
            vec![],
            4,
            7,
            Arc::clone(&z_empty_out),
        )),
    );
    execute_pipeline(&p_zempty, &ctx).unwrap();
    assert!(z_empty_out.batches().is_empty());
}

#[test]
fn cancellation_wakes_sort_admission_waiting_for_a_charged_flush() {
    use crate::exec::pipeline::pressure;

    let config = ExecutionConfig {
        memory_limit_bytes: 4096,
        worker_threads: 2,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let gate = SpillGate::default();
    let read = gate.read().unwrap();
    let pending = PendingChargedGuard::register(&gate, &ctx);
    drop(read);
    let mut charged = ctx.reserve_memory("pending_input");
    charged.try_grow(charged.available_bytes()).unwrap();
    std::thread::scope(|scope| {
        let worker = ctx.relief_registry().register(0);
        let ctx = &ctx;
        let gate = &gate;
        let request = scope.spawn(move || {
            let mut reserve = ctx.reserve_memory("sort_direct_flush");
            pressure::with_worker(Some(&worker), || {
                assert!(matches!(
                    gate.admit_direct(&mut reserve, 1, ctx),
                    Err(Error::Cancelled)
                ));
            });
        });
        ctx.relief_registry().wait_for_waiting_worker(0);
        ctx.cancel();
        request.join().unwrap();
        assert_eq!(gate.pending_charged.load(AtomicOrdering::Acquire), 1);
    });
    drop((pending, charged));
    assert_eq!(gate.pending_charged.load(AtomicOrdering::Acquire), 0);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
}

#[test]
fn refused_candidate_keys_allocate_nothing() {
    let config = ExecutionConfig {
        memory_limit_bytes: 4096,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let values = ColumnarValue::Scalar(Value::VarChar("x".repeat(128)));
    let spec = SortKeySpec {
        expr: VecExpr::Literal(Value::Null),
        asc: true,
        nulls_first: true,
    };
    let columns = [KeyColumn::plain(&values, &spec)];
    let mut budget = ctx.reserve_memory("topk_candidate_keys");
    let mut competitor = ctx.memory_manager().reserve("competitor", None);
    competitor.try_grow(competitor.available_bytes()).unwrap();

    let allocations = crate::test_alloc::AllocScope::start();
    let result = encode_keys(&columns, None, 2, Some(&mut budget));
    let metrics = allocations.snapshot();
    drop(allocations);

    assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));
    assert_eq!(metrics.alloc_count, 0, "{metrics:?}");
    drop((competitor, budget));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
}

#[test]
fn topk_spills_funded_input_once_when_candidates_or_combine_cannot_grow() {
    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("payload", DataType::VarChar, false),
    ]);
    // Each physical input owns enough payload to pay the index entries of its run
    // after the first drain. Keep the same competitor for the second funded drain.
    let payload = "overlap".repeat(256);
    let config = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        spill_trigger_ratio: 1.0,
        target_batch_size: 16,
        ..ExecutionConfig::default()
    };
    let keys = vec![SortKeySpec {
        expr: VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        },
        asc: true,
        nulls_first: false,
    }];
    let batches: Vec<_> = [[5, 1, 4, 3, 1], [6, 2, 4, 0, 3]]
        .into_iter()
        .map(|ids| {
            let rows: Vec<_> = ids
                .into_iter()
                .map(|id| vec![Value::Int64(id), Value::VarChar(payload.clone())])
                .collect();
            ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
        })
        .collect();

    for boundary in ["unfunded", "first", "later", "combine", "finalize", "ram"] {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let sink = TopKSink::new(Arc::clone(&schema), keys.clone(), 5, 2, Arc::clone(&output));
        let mut local = sink.init_local(&ctx).unwrap();
        let mut held = ctx.memory_manager().reserve("topk_competitor", None);
        if boundary == "unfunded" {
            held.try_grow(held.available_bytes()).unwrap();
            assert!(matches!(
                sink.consume(batches[0].clone(), &mut local, &ctx),
                Err(Error::MemoryLimitExceeded { .. })
            ));
            assert!(local.heap.is_empty() && local.sort.batches.is_empty());
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
            continue;
        }

        // The producer owns the batch charge before the competitor takes free memory.
        let charged = |batch: &ExecBatch| {
            let mut producer = ctx.reserve_memory("topk_producer");
            producer.try_grow(exec_batch_memory_bytes(batch)).unwrap();
            batch.clone().attach_reservation(producer)
        };
        let first = charged(&batches[0]);
        let later = charged(&batches[1]);
        assert!(
            sink.spill_gate
                .fund(&schema, &sink.keys(), &first, &ctx)
                .unwrap()
        );
        if boundary == "first" {
            held.try_grow(held.available_bytes()).unwrap();
            assert!(held.try_grow(1).is_err());
        }
        sink.consume(first, &mut local, &ctx).unwrap();
        if boundary == "later" {
            held.try_grow(held.available_bytes()).unwrap();
            assert!(held.try_grow(1).is_err());
        }
        sink.consume(later, &mut local, &ctx)
            .unwrap_or_else(|error| {
                panic!(
                    "{boundary}: {error}; {:?}",
                    ctx.memory_manager().admission_trace()
                )
            });
        if matches!(boundary, "first" | "later") {
            assert!(local.full_sort);
            held.release_all();
        }
        if boundary == "combine" {
            held.try_grow(held.available_bytes()).unwrap();
            assert!(held.try_grow(1).is_err());
        }
        sink.combine(local, &ctx).unwrap();
        held.release_all();
        if boundary == "finalize" {
            held.try_grow(held.available_bytes()).unwrap();
            assert!(held.try_grow(1).is_err());
        }
        // Finalize releases the candidate workspace on its way to sealing the lazy merge.
        sink.finalize(&ctx).unwrap();
        held.release_all();
        assert_eq!(output.is_spilled(), boundary != "ram", "{boundary}");
        let source = SpoolSource::new_ordered(output);
        let mut reader = source.init_local(&ctx).unwrap();
        let mut got = Vec::new();
        while let Some(batch) = source.next_batch(&mut reader, &ctx).unwrap() {
            batch.append_rows(&mut got).unwrap();
        }
        assert_eq!(
            got,
            [1, 2, 3, 3, 4].map(|id| vec![Value::Int64(id), Value::VarChar(payload.clone())]),
            "{boundary}"
        );
        drop((reader, source, sink));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}

#[test]
fn topk_charges_owned_long_keys_for_retained_rows() {
    let schema = arrow_schema_from_types(&[("k", DataType::VarChar, false)]);
    let rows: Vec<_> = (0..4)
        .map(|i| vec![Value::VarChar(format!("{i}{}", "x".repeat(4096)))])
        .collect();
    let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());
    let retained_bytes = exec_batch_memory_bytes(&batch);
    let config = ExecutionConfig {
        memory_limit_bytes: 512 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let sink = TopKSink::new(
        schema,
        vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::VarChar,
            },
            asc: true,
            nulls_first: false,
        }],
        2,
        0,
        Arc::new(SpoolBuffer::new()),
    );
    let mut local = sink.init_local(&ctx).unwrap();
    sink.consume(batch, &mut local, &ctx).unwrap();
    assert_eq!(local.heap.len(), 2);
    let key_bytes = local.key_bytes;
    assert!(key_bytes >= 8192);
    let actual_retained_bytes = staged_total_bytes(&local.sort.batches);
    assert!(actual_retained_bytes <= retained_bytes);
    assert!(actual_retained_bytes >= 16_384);
    assert!(ctx.memory_manager().used_bytes() >= actual_retained_bytes + key_bytes);
    drop((local, sink));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
}

#[test]
fn sort_parallel_workers_flush_large_batches_under_tight_budget() {
    let schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("pad", DataType::VarChar, false),
    ]);
    let pad = "P".repeat(3_000);
    let batch_rows = 64usize;
    let num_batches = 12usize;
    let total_rows = batch_rows * num_batches;
    let mut batches = Vec::with_capacity(num_batches);
    for b in 0..num_batches {
        let mut rows = Vec::with_capacity(batch_rows);
        for i in 0..batch_rows {
            let idx = b * batch_rows + i;
            let id = ((idx * 37) % total_rows) as i64;
            rows.push(vec![
                Value::Int64(id),
                Value::VarChar(format!("{id:04}_{pad}")),
            ]);
        }
        // Right-size the builder's over-allocated buffers so each batch's real Arrow
        // footprint matches its logical size (strict direct-flush admission charges it).
        batches.push(
            ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
                .detach_fully()
                .unwrap(),
        );
    }
    // Each batch is ~194 KiB (~76% of the 256 KiB cap), forcing concurrent worker spills.
    let one = exec_batch_memory_bytes(&batches[0]);
    assert!(one > 180 * 1024, "{one}");
    assert!(one < 200 * 1024, "{one}");

    let config = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        spill_trigger_ratio: 0.75,
        worker_threads: 4,
        target_batch_size: batch_rows,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let out = Arc::new(SpoolBuffer::new());
    let pipeline = Pipeline::new(
        "parallel_tight_sort",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
        vec![],
        crate::exec::pipeline::BoxedSink::new(SortSink::new(
            Arc::clone(&schema),
            vec![SortKeySpec {
                expr: VecExpr::Column {
                    index: 0,
                    name: "id".into(),
                    data_type: DataType::Int64,
                },
                asc: true,
                nulls_first: false,
            }],
            Arc::clone(&out),
        )),
    );
    assert!(pipeline.effective_workers(&ctx) >= 2);
    if let Err(err) = execute_pipeline(&pipeline, &ctx) {
        let trace = ctx.memory_manager().admission_trace();
        panic!("{err:?}\n{:#?}", &trace[trace.len().saturating_sub(12)..]);
    }

    let source = SpoolSource::new_ordered(Arc::clone(&out));
    let mut src_local = source.init_local(&ctx).unwrap();
    let mut ids = Vec::with_capacity(total_rows);
    while let Some(batch) = source.next_batch(&mut src_local, &ctx).unwrap() {
        let col = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        ids.extend(col.values().iter().copied());
    }
    drop(src_local);
    drop(source);
    drop(out);
    drop(pipeline);

    assert_eq!(ids, (0..total_rows as i64).collect::<Vec<_>>());
    assert!(ctx.memory_manager().peak_bytes() <= config.memory_limit_bytes);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn sort_flush_retires_split_batches_before_flushing_remainder() {
    let schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("pad", DataType::VarChar, false),
    ]);
    let pad = "Q".repeat(2_000);
    let make_batch = |base: i64, rows: usize| {
        let data: Vec<_> = (0..rows)
            .map(|i| {
                let id = base + (rows - 1 - i) as i64;
                vec![Value::Int64(id), Value::VarChar(format!("{id:04}_{pad}"))]
            })
            .collect();
        ExecBatch::new(rows_to_record_batch(&schema, &data).unwrap())
    };

    let config = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        spill_trigger_ratio: 0.75,
        worker_threads: 1,
        target_batch_size: 32,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let order_by = vec![SortKeySpec {
        expr: VecExpr::Column {
            index: 0,
            name: "id".into(),
            data_type: DataType::Int64,
        },
        asc: true,
        nulls_first: false,
    }];
    let families = Mutex::new(SpillKeyFamilies::new(1));
    let keys = SortRunKeys {
        tie_rows: false,
        partition_by: &[],
        order_by: &order_by,
        order_families: &families,
    };

    let batches: Vec<_> = (0..4).map(|i| make_batch(i * 16, 16)).collect();
    let one_batch = exec_batch_memory_bytes(&batches[0]);
    let template = ctx.reserve_memory("test_staged");
    let staged: Vec<StagedBatch> = batches
        .into_iter()
        .map(|b| StagedBatch::prepare_strict(b, &template).unwrap().0)
        .collect();
    // Leave enough room to flush a single batch, but not enough to concatenate two.
    let mut competing = ctx.reserve_memory("test_competing");
    let leave = one_batch.saturating_add(16 * 1024);
    let hold = ctx.memory_manager().available_bytes().saturating_sub(leave);
    competing.try_grow(hold).unwrap();

    let mut runs = Vec::new();
    flush_staged_runs_or_split(&schema, &keys, staged, &mut runs, &ctx).unwrap();
    assert!(runs.len() >= 2);
    let total_rows: u64 = runs.iter().map(|r| r.row_count()).sum();
    assert_eq!(total_rows, 64);

    drop(runs);
    drop(competing);
    drop(template);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

fn retained_staging_fixture(
    memory_limit_bytes: usize,
) -> (
    Vec<SortKeySpec>,
    SchemaRef,
    impl Fn(i64, usize) -> ExecBatch,
    ExecutionConfig,
) {
    let schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("pad", DataType::VarChar, false),
    ]);
    let pad = "R".repeat(2_000);
    let batch_schema = Arc::clone(&schema);
    let make_batch = move |base: i64, rows: usize| {
        let data: Vec<_> = (0..rows)
            .map(|i| {
                let id = base + (rows - 1 - i) as i64;
                vec![Value::Int64(id), Value::VarChar(format!("{id:04}_{pad}"))]
            })
            .collect();
        ExecBatch::new(rows_to_record_batch(&batch_schema, &data).unwrap())
    };
    let order_by = vec![SortKeySpec {
        expr: VecExpr::Column {
            index: 0,
            name: "id".into(),
            data_type: DataType::Int64,
        },
        asc: true,
        nulls_first: false,
    }];
    let config = ExecutionConfig {
        memory_limit_bytes,
        spill_trigger_ratio: 0.75,
        worker_threads: 1,
        target_batch_size: 64,
        ..ExecutionConfig::default()
    };
    (order_by, schema, make_batch, config)
}

#[test]
fn sort_local_staging_releases_the_producer_charge_of_retained_input() {
    let (order_by, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let families = Mutex::new(SpillKeyFamilies::new(1));
    let keys = SortRunKeys {
        tie_rows: false,
        partition_by: &[],
        order_by: &order_by,
        order_families: &families,
    };
    let spill_gate = SpillGate::default();
    let mut local = SortLocal::new(ctx.reserve_memory("test_local"));

    for i in 0..4 {
        // A spilled spool block: its buffers keep the reader's charge alive.
        let batch = make_batch(i * 16, 16);
        let mut producer = ctx.reserve_memory("test_spool_read_block");
        producer.try_grow(exec_batch_memory_bytes(&batch)).unwrap();
        let retained =
            crate::exec::spill::run_file::retain_batch_reservation(batch, producer).unwrap();
        local
            .consume(retained, &schema, &keys, &spill_gate, &ctx)
            .unwrap();
    }
    assert_eq!(
        local.batches.len(),
        4,
        "the input must be staged, not spilled"
    );
    assert!(local.spilled_runs.is_empty());
    // Staged rows are charged once, by the sink.
    assert_eq!(local.staged_bytes, staged_total_bytes(&local.batches));
    // Besides the staged rows, only the gate's protected flush workspace is charged.
    assert_eq!(
        ctx.memory_manager().used_bytes(),
        local.staged_bytes + spill_gate.protected_bytes(),
        "staged batches must not keep their producer's charge alive"
    );
    drop(local);
    spill_gate.release();
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
}

#[test]
fn sort_flush_retires_staged_originals_before_encoding_keys() {
    let (order_by, schema, make_batch, config) = retained_staging_fixture(512 * 1024);
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let families = Mutex::new(SpillKeyFamilies::new(1));
    let keys = SortRunKeys {
        tie_rows: false,
        partition_by: &[],
        order_by: &order_by,
        order_families: &families,
    };

    let template = ctx.reserve_memory("test_staged");
    let mut staged_batches = Vec::new();
    for i in 0..4 {
        let (s, _) = StagedBatch::prepare_strict(make_batch(i * 16, 16), &template).unwrap();
        staged_batches.push(s);
    }
    let staged_bytes = staged_total_bytes(&staged_batches);
    // Room for the concatenated copy plus a little slack, but not for the copy, the staged
    // originals and the encoded keys at once (the slack is what another worker's bounded
    // in-flight read would need).
    let mut competing = ctx.reserve_memory("test_competing");
    let leave = staged_bytes.saturating_add(4 * 1024);
    let hold = ctx.memory_manager().available_bytes().saturating_sub(leave);
    competing.try_grow(hold).unwrap();

    let mut runs = Vec::new();
    flush_staged_runs_or_split(&schema, &keys, staged_batches, &mut runs, &ctx).unwrap();
    assert_eq!(
        runs.len(),
        1,
        "the flush must fit in one run once the staged originals are retired"
    );
    assert_eq!(runs[0].row_count(), 64);

    drop(runs);
    drop(competing);
    drop(template);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn all_retaining_sinks_absorb_sole_owner_charged_batches_zero_copy_without_double_count() {
    use crate::exec::pipeline::agg::DistinctSink;
    use crate::exec::pipeline::join::{
        HashJoinBuildSink, HashJoinState, NestedLoopJoinBuildSink, NestedLoopJoinState,
    };
    use crate::exec::pipeline::spool::CteSpoolSink;
    use crate::exec::pipeline::window::WindowPartition;
    use arrow_array::StringViewArray;

    let payload_ptr = |batch: &ExecBatch| -> *const u8 {
        batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .data_buffers()[0]
            .as_ptr()
    };

    // 1. SortLocal: zero-copy absorption of sole-owner Charged batches AND zero-copy staging of
    //    uncharged PAX-like batches, with zero peak double-count.
    {
        let (order_by, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let families = Mutex::new(SpillKeyFamilies::new(1));
        let keys = SortRunKeys {
            tie_rows: false,
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };
        let spill_gate = SpillGate::default();
        let mut local = SortLocal::new(ctx.reserve_memory("sort_local"));
        let mut ptrs = Vec::new();
        let mut total_bytes = 0usize;
        crate::exec::batch::reset_stage_detach_count();
        for i in 0..3 {
            let raw = make_batch(i * 16, 16).compact_sparse_views().unwrap();
            let b = exec_batch_memory_bytes(&raw);
            ptrs.push(payload_ptr(&raw));
            total_bytes += b;
            let input = if i < 2 {
                let mut prod = ctx.reserve_memory("producer");
                prod.try_grow(b).unwrap();
                crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap()
            } else {
                raw
            };
            local
                .consume(input, &schema, &keys, &spill_gate, &ctx)
                .unwrap();
        }
        assert_eq!(local.batches.len(), 3);
        // Independent of pointer identity: no batch copy was recorded on this thread.
        assert_eq!(crate::exec::batch::total_batch_copy_count(), 0);
        assert_eq!(crate::exec::batch::total_batch_copied_bytes(), 0);
        for (staged, expected_ptr) in local.batches.iter().zip(ptrs) {
            assert_eq!(
                payload_ptr(staged.batch()),
                expected_ptr,
                "SortLocal must not copy sole-owner Charged or dense Uncharged batches"
            );
        }
        // The gate's flush workspace is funded once, before the first batch is retained.
        let workspace = spill_gate.protected_bytes();
        assert!(workspace > 0);
        assert_eq!(ctx.memory_manager().used_bytes(), total_bytes + workspace);
        assert_eq!(ctx.memory_manager().peak_bytes(), total_bytes + workspace);
        drop(local);
        spill_gate.release();
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    // 2. TopKSink: absorbs sole-owner Charged batch without double-counting.
    {
        let (order_by, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let raw = make_batch(0, 16).compact_sparse_views().unwrap();
        let b = exec_batch_memory_bytes(&raw);
        let ptr = payload_ptr(&raw);
        let mut prod = ctx.reserve_memory("topk_prod");
        prod.try_grow(b).unwrap();
        let charged = crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
        let sink = TopKSink::new(schema, order_by, 8, 0, Arc::new(SpoolBuffer::new()));
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(charged, &mut local, &ctx).unwrap();
        assert_eq!(payload_ptr(local.sort.batches[0].batch()), ptr);
        let workspace = sink.spill_gate.protected_bytes();
        assert!(workspace > 0);
        assert!(
            ctx.memory_manager().peak_bytes() < b + b / 2 + workspace,
            "TopK peak {} must not double-count input {b}",
            ctx.memory_manager().peak_bytes()
        );
        drop((local, sink));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    // 3. WindowPartition: absorbs sole-owner Charged batch with zero copy and zero double-count.
    {
        let (_, _, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let raw = make_batch(0, 16).compact_sparse_views().unwrap();
        let b = exec_batch_memory_bytes(&raw);
        // The partition funds its spill workspace before staging; the batch itself is
        // absorbed without a second charge.
        let workspace = crate::exec::pipeline::spool::spool_write_workspace_bytes(
            &raw,
            ctx.memory_manager().limit_bytes(),
        );
        let mut prod = ctx.reserve_memory("win_prod");
        prod.try_grow(b).unwrap();
        let charged = crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
        let mut part = WindowPartition::new(&ctx);
        part.push(charged, &ctx).unwrap();
        assert_eq!(ctx.memory_manager().used_bytes(), b + workspace);
        assert_eq!(ctx.memory_manager().peak_bytes(), b + workspace);
        drop(part);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    // 4. HashJoinBuildSink: absorbs sole-owner Charged batch without double-counting.
    {
        let (_, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let raw = make_batch(0, 16).compact_sparse_views().unwrap();
        let workspace = crate::exec::pipeline::join::grace_write_bytes(
            &raw.batch,
            1,
            crate::exec::spill::choose_partition_count(ctx.memory_manager().spill_trigger_bytes()),
        );
        let b = exec_batch_memory_bytes(&raw);
        let mut prod = ctx.reserve_memory("hj_prod");
        prod.try_grow(b).unwrap();
        let charged = crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![VecExpr::Column {
                index: 0,
                name: "id".into(),
                data_type: DataType::Int64,
            }],
            vec![false],
        ));
        let sink = HashJoinBuildSink::new(state);
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(charged, &mut local, &ctx).unwrap();
        assert_eq!(ctx.memory_manager().used_bytes(), b + workspace);
        assert_eq!(ctx.memory_manager().peak_bytes(), b + workspace);
        // Build batches are staged in the shared join state, which the sink owns.
        drop(local);
        drop(sink);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    // 5. NestedLoopJoinBuildSink: absorbs sole-owner Charged batch without double-counting.
    {
        let (_, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let raw = make_batch(0, 16).compact_sparse_views().unwrap();
        let workspace = crate::exec::pipeline::spool::spool_write_workspace_bytes(
            &raw,
            ctx.memory_manager().limit_bytes(),
        );
        let b = exec_batch_memory_bytes(&raw);
        let mut prod = ctx.reserve_memory("nlj_prod");
        prod.try_grow(b).unwrap();
        let charged = crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
        let state = Arc::new(NestedLoopJoinState::new(schema));
        let sink = NestedLoopJoinBuildSink::new(state);
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(charged, &mut local, &ctx).unwrap();
        assert_eq!(ctx.memory_manager().used_bytes(), b + workspace);
        assert_eq!(ctx.memory_manager().peak_bytes(), b + workspace);
        drop((local, sink));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    // 6. CteSpoolSink: absorbs sole-owner Charged batch through consume + combine + finalize
    //    with zero double-counting.
    {
        let (_, _, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let raw = make_batch(0, 16).compact_sparse_views().unwrap();
        let b = exec_batch_memory_bytes(&raw);
        // The spool admits its write workspace before staging and releases it at seal.
        let workspace = crate::exec::pipeline::spool::spool_write_workspace_bytes(
            &raw,
            ctx.memory_manager().limit_bytes(),
        );
        let mut prod = ctx.reserve_memory("cte_prod");
        prod.try_grow(b).unwrap();
        let charged = crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
        let buf = Arc::new(SpoolBuffer::new());
        let sink = CteSpoolSink::new(Arc::clone(&buf));
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(charged, &mut local, &ctx).unwrap();
        sink.combine(local, &ctx).unwrap();
        sink.finalize(&ctx).unwrap();
        assert_eq!(ctx.memory_manager().used_bytes(), b);
        assert_eq!(ctx.memory_manager().peak_bytes(), b + workspace);
        drop(sink);
        drop(buf);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }

    // 7. DistinctSink: absorbs sole-owner Charged batch without double-counting.
    {
        let (_, schema, make_batch, config) = retained_staging_fixture(4 * 1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let raw = make_batch(0, 16).compact_sparse_views().unwrap();
        let original = payload_ptr(&raw);
        let b = exec_batch_memory_bytes(&raw);
        let mut prod = ctx.reserve_memory("distinct_prod");
        prod.try_grow(b).unwrap();
        let charged = crate::exec::spill::run_file::retain_batch_reservation(raw, prod).unwrap();
        let sink = DistinctSink::new(schema, Arc::new(SpoolBuffer::new()));
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(charged, &mut local, &ctx).unwrap();
        // The input stays zero-copy while the separately admitted key plan is transient.
        assert!(local.retains_payload_at(original));
        drop(local);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }
}

/// A1.2.3 checkpoint: pause after the flush workspace is funded, let a competitor claim
/// every free byte, then flush the staged batches. The protected workspace carries the
/// flush through recursive splits; the same flush without it (withheld-reservation
/// negative control) fails. Output order matches a RAM sort.
#[test]
/// A1.2 §4.1 items 3 and 5: a second drain under the same competitor finds a whole
/// workspace; cancellation and an injected writer failure at the flush boundary publish no
/// run, leave no spill file, restore the workspace and clean up to zero after owners drop.
fn sort_flush_drains_twice_and_cleans_up_after_cancellation_or_writer_failure() {
    enum Case {
        SecondDrain,
        Cancelled,
        WriterFailure,
    }
    for case in [Case::SecondDrain, Case::Cancelled, Case::WriterFailure] {
        let (order_by, schema, make_batch, config) = retained_staging_fixture(1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let spill_dir = std::env::temp_dir().join(format!(
            "fdb_sort_flush_fault_{}_{}",
            std::process::id(),
            matches!(case, Case::WriterFailure) as u8
        ));
        let _ = std::fs::remove_dir_all(&spill_dir);
        std::fs::create_dir_all(&spill_dir).unwrap();
        let spill =
            Arc::new(crate::exec::spill::SpillManager::open(spill_dir.clone(), false).unwrap());
        let ctx = ExecContext::for_test_with_spill(
            &[],
            &config,
            &stats,
            &cancelled,
            Arc::new(crate::exec::spill::MemoryManager::from_config(&config)),
            Arc::clone(&spill),
        );
        let families = Mutex::new(SpillKeyFamilies::new(1));
        let keys = SortRunKeys {
            tie_rows: false,
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };
        let spill_gate = SpillGate::default();
        let mut local = SortLocal::new(ctx.reserve_memory("test_local"));
        for i in 0..4 {
            local
                .consume(make_batch(i * 16, 16), &schema, &keys, &spill_gate, &ctx)
                .unwrap();
        }
        let mem = Arc::clone(ctx.memory_manager());
        let protected = spill_gate.protected_bytes();
        assert!(protected > 0);
        let mut competing = ctx.reserve_memory("test_competing");
        competing.try_grow(mem.available_bytes()).unwrap();
        assert!(
            competing.try_grow(1).is_err(),
            "one further byte must be refused"
        );
        match case {
            Case::SecondDrain => {
                assert!(local.relieve(&schema, &keys, &spill_gate, &ctx).unwrap() > 0);
                // Under full pressure the concat is refused and the flush splits.
                let first_runs = local.spilled_runs.len();
                assert!(first_runs >= 1 && local.batches.is_empty());
                // The competitor takes the bytes the first drain released, too.
                competing.try_grow(mem.available_bytes()).unwrap();
                drop(competing);
                for i in 4..8 {
                    local
                        .consume(make_batch(i * 16, 16), &schema, &keys, &spill_gate, &ctx)
                        .unwrap();
                }
                let mut competing = ctx.reserve_memory("test_competing_again");
                competing.try_grow(mem.available_bytes()).unwrap();
                assert!(spill_gate.protected_bytes() >= protected);
                assert!(local.relieve(&schema, &keys, &spill_gate, &ctx).unwrap() > 0);
                assert!(local.spilled_runs.len() > first_runs && local.batches.is_empty());
                assert!(mem.peak_bytes() <= mem.limit_bytes());
                drop(competing);
                let mut ids = Vec::new();
                for run in &local.spilled_runs {
                    for block in 0..run.block_count() {
                        let (batch, _) = run.read_block(block).unwrap();
                        let col = batch
                            .batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<arrow_array::Int64Array>()
                            .unwrap();
                        ids.extend(col.values().iter().copied());
                    }
                }
                ids.sort_unstable();
                assert_eq!(ids, (0..128).collect::<Vec<_>>(), "no loss or duplication");
            }
            Case::Cancelled => {
                cancelled.store(true, AtomicOrdering::Release);
                let result = local.relieve(&schema, &keys, &spill_gate, &ctx);
                assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");
                assert!(local.spilled_runs.is_empty(), "no run is published");
                assert_eq!(spill_gate.protected_bytes(), protected);
                drop(competing);
            }
            Case::WriterFailure => {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&spill_dir, std::fs::Permissions::from_mode(0o500))
                    .unwrap();
                if std::fs::File::create(spill_dir.join("probe")).is_ok() {
                    // Running with privileges that bypass directory permissions.
                    std::fs::set_permissions(&spill_dir, std::fs::Permissions::from_mode(0o700))
                        .unwrap();
                    drop((local, competing));
                    continue;
                }
                let result = local.relieve(&schema, &keys, &spill_gate, &ctx);
                std::fs::set_permissions(&spill_dir, std::fs::Permissions::from_mode(0o700))
                    .unwrap();
                assert!(matches!(result, Err(Error::Io(_))), "{result:?}");
                assert!(local.spilled_runs.is_empty(), "no run is published");
                assert_eq!(spill_gate.protected_bytes(), protected);
                drop(competing);
            }
        }
        drop(local);
        spill_gate.release();
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
        let leftovers: Vec<_> = std::fs::read_dir(&spill_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name())
            .filter(|n| n.to_string_lossy().ends_with(".run"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        drop(spill);
        let _ = std::fs::remove_dir_all(&spill_dir);
    }
}

#[test]
fn tiny_sorted_runs_bound_descriptors_before_final_merge() {
    let (order_by, schema, make_batch, config) = retained_staging_fixture(1024 * 1024);
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let families = Mutex::new(SpillKeyFamilies::new(1));
    let keys = SortRunKeys {
        tie_rows: false,
        partition_by: &[],
        order_by: &order_by,
        order_families: &families,
    };
    let mut runs = Vec::new();
    for i in 0..192 {
        flush_run_or_split(&schema, &keys, &[make_batch(i, 1)], &mut runs, &ctx).unwrap();
        assert!(runs.len() < 64);
        assert!(ctx.memory_manager().used_bytes() >= runs.len() * RUN_FIXED_BYTES);
    }
    assert_eq!(runs.iter().map(|r| r.row_count()).sum::<u64>(), 192);
    drop(runs);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

/// Bounding the live runs is optional. While a competitor refuses the merge, every run
/// stays in place, and the next attempt after the release reduces them.
#[test]
fn a_refused_live_reduction_keeps_every_run_and_retries_later() {
    let (order_by, schema, make_batch, config) = retained_staging_fixture(1024 * 1024);
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let families = Mutex::new(SpillKeyFamilies::new(1));
    let keys = SortRunKeys {
        tie_rows: false,
        partition_by: &[],
        order_by: &order_by,
        order_families: &families,
    };
    let mut runs = Vec::new();
    let flush = |i: i64, runs: &mut Vec<_>| {
        flush_run_or_split(&schema, &keys, &[make_batch(i, 1)], runs, &ctx).unwrap();
    };
    while runs.len() < 63 {
        flush(runs.len() as i64, &mut runs);
    }
    let total = |runs: &[Arc<RunFileReader>]| runs.iter().map(|r| r.row_count()).sum::<u64>();
    // The 64th run is due for a merge. Take every free byte as the merge starts.
    let mem = Arc::clone(ctx.memory_manager());
    let mut last = Vec::new();
    assert!(
        flush_sorted_run(&schema, &keys, &[make_batch(63, 1)], &ctx)
            .map(|run| last.extend(run))
            .is_ok()
    );
    runs.append(&mut last);
    let mut competitor = mem.reserve("competitor", None);
    competitor.try_grow(mem.available_bytes()).unwrap();
    let files = ctx.spill_manager().active_file_count();
    reduce_live_runs(&schema, &keys, &mut runs, &ctx).unwrap();
    assert_eq!((runs.len(), total(&runs)), (64, 64));
    assert_eq!(ctx.spill_manager().active_file_count(), files);
    drop(competitor);
    for i in 64..80 {
        flush(i, &mut runs);
    }
    assert!(runs.len() <= 64, "{} runs after the release", runs.len());
    assert_eq!(total(&runs), 80);
    // Past four times the threshold the refusal surfaces, still without losing a run.
    let mut many: Vec<_> = runs.iter().cycle().take(256).cloned().collect();
    let mut competitor = mem.reserve("competitor", None);
    competitor.try_grow(mem.available_bytes()).unwrap();
    let result = reduce_live_runs(&schema, &keys, &mut many, &ctx);
    assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));
    assert_eq!(many.len(), 256);
    drop((many, competitor, runs));
    assert_eq!(mem.used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn sort_flush_completes_from_its_protected_workspace_when_memory_is_taken() {
    for protected in [true, false] {
        let (order_by, schema, make_batch, config) = retained_staging_fixture(1024 * 1024);
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let families = Mutex::new(SpillKeyFamilies::new(1));
        let keys = SortRunKeys {
            tie_rows: false,
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };
        let spill_gate = SpillGate::default();
        let mut local = SortLocal::new(ctx.reserve_memory("test_local"));
        for i in 0..4 {
            local
                .consume(make_batch(i * 16, 16), &schema, &keys, &spill_gate, &ctx)
                .unwrap();
        }
        assert_eq!(local.batches.len(), 4);
        if !protected {
            spill_gate.release();
        }
        let mem = Arc::clone(ctx.memory_manager());
        let mut competing = ctx.reserve_memory("test_competing");
        competing.try_grow(mem.available_bytes()).unwrap();
        assert_eq!(mem.available_bytes(), 0);
        let result = local.relieve(&schema, &keys, &spill_gate, &ctx);
        if !protected {
            assert!(
                matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                "the control must need fresh scratch: {result:?}"
            );
            drop((local, competing));
            assert_eq!(mem.used_bytes(), 0);
            continue;
        }
        assert!(result.unwrap() > 0);
        assert!(local.batches.is_empty() && !local.spilled_runs.is_empty());
        assert!(mem.peak_bytes() <= mem.limit_bytes());
        assert!(mem.admission_outcome_count(AdmissionOutcome::Loaned) > 0);
        // The workspace is whole again once the flush returns its loans.
        assert!(spill_gate.protected_bytes() > 0);
        drop(competing);
        let mut ids = Vec::new();
        for run in &local.spilled_runs {
            for block in 0..run.block_count() {
                let (batch, _) = run.read_block(block).unwrap();
                let col = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap();
                ids.extend(col.values().iter().copied());
            }
        }
        ids.sort_unstable();
        assert_eq!(ids, (0..64).collect::<Vec<_>>());
        drop(local);
        spill_gate.release();
        assert_eq!(mem.used_bytes(), 0);
    }
}

/// Ownership of an input batch when it reaches a sort or top-k sink.
#[derive(Clone, Copy, Debug)]
enum Ownership {
    Fresh,
    Charged,
    Shared,
    Partial,
    Pinned,
    Sparse,
    Foreign,
}

const OWNERSHIPS: [Ownership; 7] = [
    Ownership::Fresh,
    Ownership::Charged,
    Ownership::Shared,
    Ownership::Partial,
    Ownership::Pinned,
    Ownership::Sparse,
    Ownership::Foreign,
];

/// Give `rows` the requested ownership. A shared batch keeps its producer's clone in
/// `kept`; a sparse batch is a slice of a charged batch with wider rows cut off.
fn owned_sort_input(
    kind: Ownership,
    schema: &SchemaRef,
    rows: &[Vec<Value>],
    ctx: &ExecContext<'_>,
    foreign: &Arc<crate::exec::spill::MemoryManager>,
    kept: &mut Vec<ExecBatch>,
) -> ExecBatch {
    let batch = ExecBatch::new(rows_to_record_batch(schema, rows).unwrap());
    let producer = |mgr: &Arc<crate::exec::spill::MemoryManager>, batch: &ExecBatch| {
        let mut res = mgr.reserve("test_producer", None);
        res.try_grow(exec_batch_memory_bytes(batch)).unwrap();
        res
    };
    let local = ctx.memory_manager();
    match kind {
        Ownership::Fresh => batch,
        Ownership::Charged => {
            let res = producer(local, &batch);
            batch.attach_reservation(res)
        }
        Ownership::Shared => {
            let res = producer(local, &batch);
            let batch = batch.attach_reservation(res);
            kept.push(batch.clone());
            batch
        }
        Ownership::Partial => {
            let res = Arc::new(producer(local, &batch));
            batch.attach_shared_reservation(res, true)
        }
        Ownership::Pinned => {
            let res = Arc::new(producer(local, &batch));
            batch.into_pinned_external(res)
        }
        Ownership::Sparse => {
            let mut wide = rows.to_vec();
            wide.extend((0..8).map(|extra| {
                vec![
                    Value::Int64(1_000 + extra),
                    Value::VarChar("w".repeat(3_000)),
                ]
            }));
            let wide = ExecBatch::new(rows_to_record_batch(schema, &wide).unwrap());
            let res = producer(local, &wide);
            wide.attach_reservation(res).slice(0, rows.len())
        }
        Ownership::Foreign => {
            let res = producer(foreign, &batch);
            batch.attach_reservation(res)
        }
    }
}

type SortInput<'a> = Box<dyn FnOnce() -> ExecBatch + 'a>;

/// Drive `sink` through consume, combine and finalize. `inputs` lists `(worker, input)` in
/// consume order; each input closure runs just before its batch is consumed. At `boundary`
/// a competitor claims every free byte (and one more byte is refused) until the next
/// transfer: before the first batch (after funding it), before a later batch, before
/// combine or before finalize; `ram` adds no competitor.
fn drive_sort_sink<S: PipelineSink>(
    sink: &S,
    fund: &dyn Fn(&ExecBatch) -> bool,
    output: Arc<SpoolBuffer>,
    inputs: Vec<(usize, SortInput<'_>)>,
    workers: usize,
    boundary: &str,
    ctx: &ExecContext<'_>,
) -> std::result::Result<Vec<Vec<Value>>, String> {
    let refused = |step: &str, error: Error| {
        let trace = ctx.memory_manager().admission_trace();
        let terminal = trace
            .iter()
            .rev()
            .find(|event| event.outcome == AdmissionOutcome::Terminal)
            .map(|event| (event.label, event.cause));
        format!("{step}: {error}; terminal {terminal:?}")
    };
    let mut locals: Vec<_> = (0..workers)
        .map(|_| sink.init_local(ctx).unwrap())
        .collect();
    let mut held = ctx.memory_manager().reserve("test_competitor", None);
    let claim = |held: &mut MemoryReservation| {
        held.try_grow(held.available_bytes()).unwrap();
        assert!(held.try_grow(1).is_err());
    };
    for (position, (worker, input)) in inputs.into_iter().enumerate() {
        let batch = input();
        if position == 0 && boundary == "first" {
            assert!(fund(&batch));
            claim(&mut held);
        }
        if position == 1 && boundary == "later" {
            claim(&mut held);
        }
        sink.consume(batch, &mut locals[worker], ctx)
            .map_err(|error| refused(&format!("consume {position}"), error))?;
    }
    held.release_all();
    if boundary == "combine" {
        claim(&mut held);
    }
    for local in locals {
        sink.combine(local, ctx)
            .map_err(|error| refused("combine", error))?;
    }
    held.release_all();
    if boundary == "finalize" {
        claim(&mut held);
    }
    sink.finalize(ctx)
        .map_err(|error| refused("finalize", error))?;
    held.release_all();
    let source = SpoolSource::new_ordered(output);
    let mut reader = source.init_local(ctx).unwrap();
    let mut got = Vec::new();
    while let Some(batch) = source.next_batch(&mut reader, ctx).unwrap() {
        batch.append_rows(&mut got).unwrap();
    }
    Ok(got)
}

/// The SQL contract for `ORDER BY k` with `OFFSET`/`LIMIT` over tied keys: the key sequence
/// equals the reference, and the rows are input rows (payloads still paired with their key)
/// with no row repeated more often than in the input. A full sort returns every input row.
fn assert_valid_sorted_window(
    got: &[Vec<Value>],
    input: &[Vec<Value>],
    offset: usize,
    limit: Option<usize>,
    context: &str,
) {
    let key = |row: &Vec<Value>| match row[0] {
        Value::Int64(key) => key,
        _ => unreachable!(),
    };
    let mut sorted = input.to_vec();
    sorted.sort_by_key(key);
    let end = limit.map_or(sorted.len(), |limit| (offset + limit).min(sorted.len()));
    let expected: Vec<i64> = sorted[offset.min(end)..end].iter().map(key).collect();
    assert_eq!(
        got.iter().map(key).collect::<Vec<_>>(),
        expected,
        "{context}"
    );
    let mut available: Vec<String> = input.iter().map(|row| format!("{row:?}")).collect();
    for row in got {
        let row = format!("{row:?}");
        let found = available
            .iter()
            .position(|candidate| *candidate == row)
            .unwrap_or_else(|| panic!("{context}: {row} is not an unused input row"));
        available.swap_remove(found);
    }
}

/// A1.3.2 matrix: every input ownership reaches a sort and a top-k sink at every transfer,
/// with one or two workers. The kinds are fresh, sole-owner charged, shared (the producer
/// keeps a clone), partial (a derived slice of a shared charge), pinned, sparse and charged
/// to a foreign manager. A competitor claims every byte at each boundary as in
/// `topk_spills_funded_input_once_when_candidates_or_combine_cannot_grow`. Output is the
/// exact sorted window, except where the transfer must admit bytes the query cannot provide,
/// which ends in a `HardLimit` refusal. Every charge returns to zero on both managers, and
/// no file remains.
#[test]
fn sort_and_topk_accept_every_input_ownership_at_every_transfer() {
    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("payload", DataType::VarChar, false),
    ]);
    let keys = vec![SortKeySpec {
        expr: VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        },
        asc: true,
        nulls_first: false,
    }];
    let config = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        spill_trigger_ratio: 1.0,
        target_batch_size: 16,
        ..ExecutionConfig::default()
    };
    let pad = "overlap".repeat(256);
    let rows: Vec<Vec<Vec<Value>>> = [[5, 1, 4, 3, 1], [6, 2, 4, 0, 3]]
        .into_iter()
        .enumerate()
        .map(|(batch, ids)| {
            ids.into_iter()
                .enumerate()
                .map(|(row, id)| {
                    vec![
                        Value::Int64(id),
                        Value::VarChar(format!("{batch}.{row}.{pad}")),
                    ]
                })
                .collect()
        })
        .collect();
    let input: Vec<Vec<Value>> = rows.concat();
    let mut cases = 0;
    let mut failures = Vec::new();
    for topk in [false, true] {
        for kind in OWNERSHIPS {
            for boundary in ["ram", "first", "later", "combine", "finalize"] {
                for workers in [1, 2] {
                    let context = format!("topk={topk} {kind:?} {boundary} workers={workers}");
                    let stats = AtomicExecutionStats::default();
                    let cancelled = AtomicBool::new(false);
                    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
                    let foreign =
                        Arc::new(crate::exec::spill::MemoryManager::new(1024 * 1024, 0.75));
                    let output = Arc::new(SpoolBuffer::new());
                    // Producers charge their batches before any competitor arrives.
                    let mut kept = Vec::new();
                    let inputs: Vec<(usize, SortInput<'_>)> = rows
                        .iter()
                        .enumerate()
                        .map(|(index, rows)| {
                            let batch =
                                owned_sort_input(kind, &schema, rows, &ctx, &foreign, &mut kept);
                            let input: SortInput<'_> = Box::new(move || batch);
                            (index % workers, input)
                        })
                        .collect();
                    let got = if topk {
                        let sink = TopKSink::new(
                            Arc::clone(&schema),
                            keys.clone(),
                            5,
                            2,
                            Arc::clone(&output),
                        );
                        let fund = |batch: &ExecBatch| {
                            sink.spill_gate
                                .fund(&schema, &sink.keys(), batch, &ctx)
                                .unwrap()
                        };
                        drive_sort_sink(&sink, &fund, output, inputs, workers, boundary, &ctx)
                    } else {
                        let sink =
                            SortSink::new(Arc::clone(&schema), keys.clone(), Arc::clone(&output));
                        let fund = |batch: &ExecBatch| {
                            sink.spill_gate
                                .fund(&schema, &sink.keys(), batch, &ctx)
                                .unwrap()
                        };
                        drive_sort_sink(&sink, &fund, output, inputs, workers, boundary, &ctx)
                    };
                    let limit = topk.then_some(5);
                    let offset = if topk { 2 } else { 0 };
                    // A competitor (another query) that never releases makes a transfer fail
                    // only when it must admit bytes nothing of this query can provide: an
                    // uncharged input is charged in full before it is retained or flushed
                    // (`F-005`). Input whose charge belongs to someone else cannot replace what
                    // its runs keep of the workspace, but enough is left for the next run.
                    let hard_limit =
                        matches!((kind, boundary), (Ownership::Fresh, "first" | "later"));
                    match got {
                        Ok(got) if !hard_limit => {
                            assert_valid_sorted_window(&got, &input, offset, limit, &context)
                        }
                        Err(error)
                            if hard_limit
                                && error.contains("execution memory limit exceeded")
                                && error.contains("HardLimit") => {}
                        Ok(_) => failures.push(format!("{context}: expected the hard limit")),
                        Err(error) => failures.push(format!("{context}: {error}")),
                    }
                    drop(kept);
                    assert_eq!(ctx.memory_manager().used_bytes(), 0, "{context}");
                    assert_eq!(foreign.used_bytes(), 0, "{context}");
                    assert_eq!(ctx.spill_manager().active_file_count(), 0, "{context}");
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 2 * 7 * 5 * 2);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A1.3.2 ties under changed worker order. Four batches over a five-key domain give every
/// key many rows with distinct payloads. Each of the 24 batch orders is consumed by one, two
/// or four workers, in memory and spilled, by a full sort and by top-k windows whose `OFFSET`
/// and `LIMIT` cut through tie groups. Which tied rows survive may change with the order;
/// each result has the reference key sequence, and every row is an unused input row with
/// its own payload.
#[test]
fn sort_and_topk_tie_payloads_are_valid_under_every_worker_order() {
    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("payload", DataType::VarChar, false),
    ]);
    let keys = vec![SortKeySpec {
        expr: VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        },
        asc: true,
        nulls_first: false,
    }];
    let pad = "t".repeat(700);
    let batches: Vec<Vec<Vec<Value>>> = (0..4)
        .map(|batch| {
            (0..8)
                .map(|row| {
                    vec![
                        Value::Int64((batch * 3 + row * 7) % 5),
                        Value::VarChar(format!("{batch}.{row}.{pad}")),
                    ]
                })
                .collect()
        })
        .collect();
    let input: Vec<Vec<Value>> = batches.concat();
    // The check accepts a valid order and rejects a payload moved to another key or a
    // repeated row.
    let mut valid = input.clone();
    valid.sort_by_key(|row| format!("{:?}", row[0]));
    assert_valid_sorted_window(&valid, &input, 0, None, "valid");
    let mut moved = valid.clone();
    let last = moved.len() - 1;
    let payload = moved[0][1].clone();
    moved[0][1] = moved[last][1].clone();
    moved[last][1] = payload;
    let mut repeated = valid.clone();
    repeated[1] = repeated[0].clone();
    for corrupt in [moved, repeated] {
        assert!(
            std::panic::catch_unwind(|| {
                assert_valid_sorted_window(&corrupt, &input, 0, None, "corrupt")
            })
            .is_err()
        );
    }
    let mut orders = vec![vec![0usize, 1, 2, 3]];
    // Every permutation of the four batches (Heap's algorithm).
    let mut order = orders[0].clone();
    let mut counters = [0usize; 4];
    let mut i = 1;
    while i < 4 {
        if counters[i] < i {
            let swap = if i % 2 == 0 { 0 } else { counters[i] };
            order.swap(swap, i);
            orders.push(order.clone());
            counters[i] += 1;
            i = 1;
        } else {
            counters[i] = 0;
            i += 1;
        }
    }
    assert_eq!(orders.len(), 24);
    let windows: [(usize, Option<usize>); 3] = [(0, None), (3, Some(7)), (13, Some(1))];
    let mut runs = 0;
    for spill in [false, true] {
        let config = ExecutionConfig {
            memory_limit_bytes: if spill { 40 * 1024 } else { 16 * 1024 * 1024 },
            spill_trigger_ratio: 0.75,
            target_batch_size: 8,
            ..ExecutionConfig::default()
        };
        for (offset, limit) in windows {
            for workers in [1, 2, 4] {
                for order in &orders {
                    let context =
                        format!("spill={spill} window={offset}+{limit:?} {workers} {order:?}");
                    let stats = AtomicExecutionStats::default();
                    let cancelled = AtomicBool::new(false);
                    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
                    let foreign = Arc::new(crate::exec::spill::MemoryManager::new(1024, 0.75));
                    let output = Arc::new(SpoolBuffer::new());
                    let inputs: Vec<(usize, SortInput<'_>)> = order
                        .iter()
                        .enumerate()
                        .map(|(position, &batch)| {
                            let (schema, ctx, foreign) = (&schema, &ctx, &foreign);
                            let rows = &batches[batch];
                            let input: SortInput<'_> = Box::new(move || {
                                owned_sort_input(
                                    Ownership::Charged,
                                    schema,
                                    rows,
                                    ctx,
                                    foreign,
                                    &mut Vec::new(),
                                )
                            });
                            (position % workers, input)
                        })
                        .collect();
                    let got = match limit {
                        Some(limit) => {
                            let sink = TopKSink::new(
                                Arc::clone(&schema),
                                keys.clone(),
                                limit,
                                offset,
                                Arc::clone(&output),
                            );
                            drive_sort_sink(&sink, &|_| true, output, inputs, workers, "ram", &ctx)
                        }
                        None => {
                            let sink = SortSink::new(
                                Arc::clone(&schema),
                                keys.clone(),
                                Arc::clone(&output),
                            );
                            drive_sort_sink(&sink, &|_| true, output, inputs, workers, "ram", &ctx)
                        }
                    }
                    .unwrap_or_else(|error| panic!("{context}: {error}"));
                    assert_valid_sorted_window(&got, &input, offset, limit, &context);
                    // Top-k may fall back to a spilled full sort under the small limit.
                    let spilled = stats.snapshot().bytes_spilled > 0;
                    assert!(spill || !spilled, "{context}");
                    assert!(spilled || !spill || limit.is_some(), "{context}");
                    assert_eq!(ctx.memory_manager().used_bytes(), 0, "{context}");
                    assert_eq!(ctx.spill_manager().active_file_count(), 0, "{context}");
                    runs += 1;
                }
            }
        }
    }
    assert_eq!(runs, 2 * 3 * 3 * 24);
}

/// A1.3.1: the sort write gate held through long physical I/O. Worker A spills its staged
/// batches under the gate and stalls inside its first block write. Worker B, refused by a
/// competitor, posts a relief request; worker C holds staged batches, and its relief needs
/// the gate. The gate stays held for the whole stall, and B is not answered during it. Once
/// A's write completes, C flushes and releases, B is admitted, and the sort output is
/// exact. In the cancelled variant, cancellation during the stall wakes B with
/// `Cancelled` before A's write resumes, and nothing remains.
#[test]
fn sort_gate_held_through_long_physical_io_keeps_relief_and_cancellation_live() {
    use std::sync::mpsc;

    use crate::exec::pipeline::pressure::{request_relief, with_relief, with_worker};
    use crate::exec::spill::run_file::pause_run_writes;

    let schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("pad", DataType::VarChar, false),
    ]);
    let keys = vec![SortKeySpec {
        expr: VecExpr::Column {
            index: 0,
            name: "id".into(),
            data_type: DataType::Int64,
        },
        asc: true,
        nulls_first: false,
    }];
    let pad = "g".repeat(1024);
    let rows = |first: i64| -> Vec<Vec<Value>> {
        (first..first + 16)
            .map(|id| {
                vec![
                    Value::Int64((id * 37) % 64),
                    Value::VarChar(format!("{id}{pad}")),
                ]
            })
            .collect()
    };
    for cancel in [false, true] {
        let config = ExecutionConfig {
            memory_limit_bytes: 1024 * 1024,
            spill_trigger_ratio: 0.75,
            worker_threads: 3,
            target_batch_size: 16,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let manager = Arc::clone(ctx.memory_manager());
        let output = Arc::new(SpoolBuffer::new());
        let sink = SortSink::new(Arc::clone(&schema), keys.clone(), Arc::clone(&output));
        let mut input = Vec::new();
        let mut stage = |first: i64| {
            let mut local = sink.init_local(&ctx).unwrap();
            for first in [first, first + 16] {
                let rows = rows(first);
                let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());
                sink.consume(batch, &mut local, &ctx).unwrap();
                input.extend(rows);
            }
            assert!(local.spilled_runs.is_empty());
            local
        };
        let (local_a, local_c) = (stage(0), stage(32));
        let (staged_a, staged_c) = (
            sink.relievable_bytes(&local_a),
            sink.relievable_bytes(&local_c),
        );
        assert!(staged_a > 0 && staged_c > 0);
        let mut competitor = ctx.reserve_memory("test_competitor");
        competitor.try_grow(manager.available_bytes()).unwrap();
        assert!(competitor.try_grow(1).is_err());
        // B fits only after both A's and C's staged batches are on disk.
        let wanted = staged_a + staged_c / 2;

        // Every worker is registered before any request can be posted.
        let registry = ctx.relief_registry();
        let (worker_a, worker_b, worker_c) = (
            registry.register(0),
            registry.register(1),
            registry.register(2),
        );
        worker_a.publish(staged_a);
        worker_c.publish(staged_c);
        let (paused_tx, paused) = mpsc::channel::<()>();
        let (resume, resume_rx) = mpsc::channel::<()>();
        let resume_rx = Arc::new(Mutex::new(resume_rx));
        let paused_tx = Mutex::new(paused_tx);
        let entered = AtomicBool::new(false);
        let b_done = AtomicBool::new(false);
        let (local_a, local_c, admitted) = std::thread::scope(|scope| {
            let (sink, ctx, entered, b_done) = (&sink, &ctx, &entered, &b_done);
            let a = scope.spawn(move || {
                let worker = worker_a;
                let mut local = local_a;
                let stalled = Arc::new(AtomicBool::new(false));
                let pause = {
                    let paused_tx = paused_tx.lock().unwrap().clone();
                    let resume_rx = Arc::clone(&resume_rx);
                    move || {
                        if !stalled.swap(true, AtomicOrdering::AcqRel) {
                            paused_tx.send(()).unwrap();
                            resume_rx.lock().unwrap().recv().unwrap();
                        }
                    }
                };
                let released = with_worker(Some(&worker), || {
                    pause_run_writes(pause, || sink.relieve_pressure(&mut local, ctx))
                });
                worker.publish(sink.relievable_bytes(&local));
                // A answers the request after its flush, as `run_worker` does after consume.
                let nothing = || Ok(0);
                with_worker(Some(&worker), || {
                    with_relief(&nothing, || worker.acknowledge(ctx))
                })
                .unwrap_or_else(|error| assert!(cancel, "{error}"));
                (local, released)
            });
            paused.recv().unwrap();
            // A holds the gate for the whole stalled write.
            assert!(sink.spill_gate.lock.try_write().is_err());
            let c = scope.spawn(move || {
                let worker = worker_c;
                let local = std::cell::RefCell::new(local_c);
                let relief = || {
                    let mut local = local.borrow_mut();
                    let released = sink.relieve_pressure(&mut local, ctx)?;
                    worker.publish(sink.relievable_bytes(&local));
                    Ok(released)
                };
                registry.wait_for_posted_request();
                entered.store(true, AtomicOrdering::Release);
                let acknowledged = with_worker(Some(&worker), || {
                    with_relief(&relief, || worker.acknowledge(ctx))
                });
                drop(worker);
                (local.into_inner(), acknowledged)
            });
            let b_thread = scope.spawn(move || {
                let worker = worker_b;
                let mut reservation = ctx.reserve_memory("test_requester");
                let nothing = || Ok(0);
                let admitted = with_worker(Some(&worker), || {
                    with_relief(&nothing, || request_relief(&mut reservation, wanted, ctx))
                })
                .map(|()| reservation.reserved());
                b_done.store(true, AtomicOrdering::Release);
                (admitted, reservation)
            });
            registry.wait_for_posted_request();
            while !entered.load(AtomicOrdering::Acquire) {
                std::thread::yield_now();
            }
            assert!(sink.spill_gate.lock.try_write().is_err());
            assert!(!b_done.load(AtomicOrdering::Acquire));
            let b = if cancel {
                // Cancellation reaches the requester while A's write is still stalled.
                ctx.cancel();
                let b = b_thread.join().unwrap();
                assert!(sink.spill_gate.lock.try_write().is_err());
                Ok(b)
            } else {
                Err(b_thread)
            };
            resume.send(()).unwrap();
            let (local_a, released_a) = a.join().unwrap();
            let (local_c, acknowledged) = c.join().unwrap();
            if cancel {
                // The resumed flush and C's relief observe the cancellation.
                assert!(matches!(released_a, Ok(_) | Err(Error::Cancelled)));
                assert!(matches!(acknowledged, Ok(()) | Err(Error::Cancelled)));
            } else {
                assert_eq!(released_a.unwrap(), staged_a);
                acknowledged.unwrap();
            }
            let (admitted, reservation) = b.unwrap_or_else(|thread| thread.join().unwrap());
            drop(reservation);
            (local_a, local_c, admitted)
        });
        if cancel {
            assert!(matches!(admitted, Err(Error::Cancelled)), "{admitted:?}");
            drop((local_a, local_c));
        } else {
            // C released its staged batches on B's request, after A's stalled write. B
            // was admitted once that release arrived, whether or not A had answered yet.
            assert_eq!(sink.relievable_bytes(&local_c), 0);
            assert_eq!(admitted.unwrap(), wanted);
            let trace = manager.admission_trace();
            assert!(trace.iter().any(|event| event.label == "worker_relief"
                && event.requested == staged_c
                && event.outcome == AdmissionOutcome::FallbackSucceeded));
            assert!(trace.iter().any(|event| event.label == "test_requester"
                && event.outcome == AdmissionOutcome::FallbackSucceeded
                && event.relief_acknowledged >= 1));
            drop(competitor);
            sink.combine(local_a, &ctx).unwrap();
            sink.combine(local_c, &ctx).unwrap();
            sink.finalize(&ctx).unwrap();
            let source = SpoolSource::new(Arc::clone(&output));
            let mut local = source.init_local(&ctx).unwrap();
            let mut got = Vec::new();
            while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
                batch.append_rows(&mut got).unwrap();
            }
            drop(local);
            drop(source);
            assert_valid_sorted_window(&got, &input, 0, None, "gate");
            assert!(stats.snapshot().bytes_spilled > 0);
            drop(sink);
            drop(output);
            assert_eq!(manager.used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
            continue;
        }
        drop(competitor);
        drop(sink);
        drop(output);
        assert_eq!(manager.used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}

#[test]
fn keys_in_one_buffer_equal_those_of_each_row() {
    // Short and long values in turn, so that rows are encoded alone and together.
    let schema = arrow_schema_from_types(&[
        ("n", DataType::Int64, true),
        ("text", DataType::VarChar, true),
    ]);
    let rows: Vec<Vec<Value>> = (0..1000i64)
        .map(|i| {
            let text = match i % 97 {
                0 => Value::Null,
                1 => Value::VarChar("long\0".repeat(5000)),
                2 => Value::VarChar("x".repeat(9000)),
                n => Value::VarChar("s".repeat(n as usize % 20)),
            };
            let n = if i % 7 == 0 {
                Value::Null
            } else {
                Value::Int64(i % 13 - 6)
            };
            vec![n, text]
        })
        .collect();
    let batch = rows_to_record_batch(&schema, &rows).unwrap();
    let array = |i: usize| ColumnarValue::Array(Arc::clone(batch.column(i)));
    let dynamic = |i: usize| ColumnarValue::Dynamic(rows.iter().map(|r| r[i].clone()).collect());
    let scalar = Value::VarChar("scalar".into());
    let spec = |asc, nulls_first| SortKeySpec {
        expr: VecExpr::Literal(Value::Null),
        asc,
        nulls_first,
    };
    let specs = [spec(true, false), spec(false, false), spec(false, true)];
    let values = ColumnarValue::Scalar(scalar.clone());
    let expected: Vec<Vec<u8>> = rows
        .iter()
        .map(|row| {
            let mut key = Vec::new();
            for (value, spec) in [&row[0], &row[1], &scalar].into_iter().zip(&specs) {
                encode_value_ordered(value, spec.asc, spec.nulls_first, &mut key);
            }
            for value in row {
                encode_value_ordered(value, true, false, &mut key);
            }
            key
        })
        .collect();
    for columns in [[array(0), array(1)], [dynamic(0), dynamic(1)]] {
        let columns: Vec<_> = columns
            .iter()
            .chain([&values])
            .zip(&specs)
            .map(|(column, spec)| KeyColumn::plain(column, spec))
            .collect();
        let keys = encode_keys(&columns, Some(&batch), rows.len(), None).unwrap();
        keys.validate_for_rows(rows.len()).unwrap();
        for (row, expected) in expected.iter().enumerate() {
            assert_eq!(keys.key_at(row), expected, "row {row}");
        }
    }
}

/// Batches with different rows and keys: `(name, order by, batch)`.
fn flush_shapes(rows: usize) -> Vec<(&'static str, Vec<SortKeySpec>, SchemaRef, ExecBatch)> {
    let column = |index: usize, name: &str, data_type| SortKeySpec {
        expr: VecExpr::Column {
            index,
            name: name.into(),
            data_type,
        },
        asc: false,
        nulls_first: false,
    };
    let int = |i: usize| Value::Int64((i * 7919 % 10_007) as i64);
    let text = |i: usize, len: usize| Value::VarChar(format!("{:len$}", i * 7919 % 10_007));
    let mut shapes = Vec::new();
    let mut add =
        |name, types: &[(&str, DataType, bool)], by: &[usize], row: &dyn Fn(usize) -> _| {
            let schema = arrow_schema_from_types(types);
            let data: Vec<Vec<Value>> = (0..rows).map(row).collect();
            let batch = ExecBatch::new(rows_to_record_batch(&schema, &data).unwrap());
            let order_by = by
                .iter()
                .map(|&i| column(i, types[i].0, types[i].1))
                .collect();
            shapes.push((name, order_by, schema, batch));
        };
    let (n, v) = (DataType::Int64, DataType::VarChar);
    add("one number", &[("a", n, false)], &[0], &|i| vec![int(i)]);
    add(
        "as reported",
        &[("id", n, false), ("n", n, false), ("name", v, false)],
        &[2, 1],
        &|i| vec![int(i), Value::Int64(i as i64 % 7), text(i, 33)],
    );
    add(
        "long key",
        &[("a", n, false), ("t", v, false)],
        &[1],
        &|i| vec![int(i), text(i, 400)],
    );
    add(
        "long rows",
        &[("a", n, false), ("t", v, false)],
        &[0],
        &|i| vec![int(i), text(i, 900)],
    );
    // All long rows are next to each other.
    add(
        "a few long keys",
        &[("a", n, false), ("t", v, false)],
        &[1, 0],
        &|i| vec![int(i), text(i, if i % 1024 < 8 { 3_000 } else { 20 })],
    );
    let many: Vec<String> = (0..24).map(|i| format!("c{i}")).collect();
    let many: Vec<_> = many.iter().map(|c| (c.as_str(), n, false)).collect();
    add("many columns", &many, &[3, 5, 7], &|i| {
        (0..24).map(|c| int(i * 31 + c)).collect()
    });
    shapes
}

/// With its workspace, a flush writes any batch although a competitor has taken all other memory.
/// Afterwards the batch replaces what its runs keep, so the next flush finds a whole workspace,
/// again and again. The workspace for a single row was too small for that.
#[test]
fn a_flush_needs_nothing_but_its_workspace() {
    let config = ExecutionConfig {
        memory_limit_bytes: 64 << 20,
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let mut too_small = 0;
    for rows in [1, 16, 128, 1024, 4096] {
        for (name, order_by, schema, batch) in flush_shapes(rows) {
            let families = Mutex::new(SpillKeyFamilies::new(order_by.len()));
            let keys = SortRunKeys {
                tie_rows: false,
                partition_by: &[],
                order_by: &order_by,
                order_families: &families,
            };
            // Only the last flush counts, because the others leave the workspace whole.
            let flush_again_and_again = |protected: usize, flushes: usize| {
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
                let gate = SpillGate::default();
                assert!(gate.fund_bytes(protected, &ctx).unwrap());
                let mut staged: Vec<_> = (0..flushes)
                    .map(|_| {
                        let mut charge = ctx.reserve_memory("test_batch");
                        charge.try_grow(exec_batch_memory_bytes(&batch)).unwrap();
                        StagedBatch::from_parts(batch.clone(), charge)
                    })
                    .collect();
                let memory = Arc::clone(ctx.memory_manager());
                let mut competitor = ctx.reserve_memory("test_competitor");
                let mut runs = Vec::new();
                let mut result = Ok(());
                while let Some(batch) = staged.pop()
                    && result.is_ok()
                {
                    competitor.try_grow(memory.available_bytes()).unwrap();
                    result = gate.drain(|| {
                        flush_staged_runs_or_split(&schema, &keys, vec![batch], &mut runs, &ctx)?;
                        // Already now, before anybody else could take what the batch held. A few
                        // rows take less memory than a run.
                        if rows >= 128 {
                            let left = crate::exec::spill::workspace::active_loan_balance();
                            assert_eq!(left, protected, "{rows} rows, {name}");
                        }
                        Ok(())
                    });
                }
                if result.is_ok() {
                    let written: u64 = runs.iter().map(|run| run.row_count()).sum();
                    assert_eq!(written as usize, flushes * rows, "{rows} rows, {name}");
                }
                drop((runs, staged, competitor));
                gate.release();
                assert_eq!(memory.used_bytes(), 0, "{rows} rows, {name}");
                assert_eq!(ctx.spill_manager().active_file_count(), 0);
                result
            };
            let headroom = sort_flush_headroom(&schema, &keys, &batch);
            let flushes = if rows >= 128 { 4 } else { 1 };
            let result = flush_again_and_again(headroom.batch, flushes);
            assert!(result.is_ok(), "{rows} rows, {name}: {result:?}");
            if rows == 1 {
                let result = flush_again_and_again(headroom.row, 1);
                assert!(result.is_ok(), "{name}: {result:?}");
            } else {
                match flush_again_and_again(headroom.row, 1) {
                    Ok(()) => {}
                    Err(Error::MemoryLimitExceeded { .. }) => too_small += 1,
                    Err(error) => panic!("{rows} rows, {name}: {error:?}"),
                }
            }
        }
    }
    assert!(too_small > 0, "the test does not need the larger workspace");
}

/// Several staged batches become one that is larger than what the workspace is made for. What the
/// originals held is then used to write it, even if a competitor takes everything else.
#[test]
fn staged_batches_that_were_joined_are_written_without_other_memory() {
    for (name, order_by, schema, batch) in flush_shapes(1024) {
        let bytes = exec_batch_memory_bytes(&batch);
        let config = ExecutionConfig {
            memory_limit_bytes: 64 << 20,
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let families = Mutex::new(SpillKeyFamilies::new(order_by.len()));
        let keys = SortRunKeys {
            tie_rows: false,
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };
        let gate = SpillGate::default();
        assert!(gate.fund(&schema, &keys, &batch, &ctx).unwrap());
        let staged: Vec<_> = (0..8)
            .map(|_| {
                let mut charge = ctx.reserve_memory("test_batch");
                charge.try_grow(bytes).unwrap();
                StagedBatch::from_parts(batch.clone(), charge)
            })
            .collect();
        // Just enough to join them. As soon as that is used, the competitor takes all that is free,
        // again and again.
        let memory = Arc::clone(ctx.memory_manager());
        let mut competitor = ctx.reserve_memory("test_competitor");
        competitor
            .try_grow(memory.available_bytes() - 8 * bytes)
            .unwrap();
        let done = AtomicBool::new(false);
        let mut runs = Vec::new();
        let result = std::thread::scope(|scope| {
            scope.spawn(|| {
                while memory.available_bytes() == 8 * bytes && !done.load(AtomicOrdering::Acquire) {
                    std::hint::spin_loop();
                }
                while !done.load(AtomicOrdering::Acquire) {
                    let _ = competitor.try_grow(memory.available_bytes());
                }
            });
            let result =
                gate.drain(|| flush_staged_runs_or_split(&schema, &keys, staged, &mut runs, &ctx));
            done.store(true, AtomicOrdering::Release);
            result
        });
        result.unwrap_or_else(|error| panic!("{name}: {error:?}"));
        assert_eq!(runs.iter().map(|run| run.row_count()).sum::<u64>(), 8192);
        // No more than without joining them.
        assert!(runs.len() <= 8, "{name}: {} runs", runs.len());
        drop((runs, competitor));
        gate.release();
        assert_eq!(memory.used_bytes(), 0, "{name}");
    }
}

/// Runs can keep a part of the workspace that no batch replaced. A batch is still accepted if the
/// rest is enough for one row, or if there is just enough other memory for that.
#[test]
fn a_batch_is_accepted_while_a_part_of_the_workspace_is_missing() {
    let (order_by, schema, make_batch, config) = retained_staging_fixture(4 << 20);
    let batch = make_batch(0, 64);
    for enough_is_left in [true, false] {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let families = Mutex::new(SpillKeyFamilies::new(1));
        let keys = SortRunKeys {
            tie_rows: false,
            partition_by: &[],
            order_by: &order_by,
            order_families: &families,
        };
        let gate = SpillGate::default();
        assert!(gate.fund(&schema, &keys, &batch, &ctx).unwrap());
        let (whole, row) = (
            gate.protected_bytes(),
            sort_flush_headroom(&schema, &keys, &batch).row,
        );
        assert!(whole > 2 * row, "{whole} {row}");
        let left = if enough_is_left { row } else { row - 1 };
        let mut kept = ctx.reserve_memory("test_run");
        let mut competitor = ctx.reserve_memory("test_competitor");
        competitor.try_grow(competitor.available_bytes()).unwrap();
        gate.workspace
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .drain(|| kept.try_grow(whole - left).unwrap());
        let mut local = SortLocal::new(ctx.reserve_memory("test_local"));
        let mut fund = || gate.fund_or_relieve(&mut local, &schema, &keys, &batch, &ctx);
        if !enough_is_left {
            assert!(matches!(fund(), Err(Error::MemoryLimitExceeded { .. })));
            competitor.shrink(1);
        }
        fund().unwrap();
        assert_eq!(gate.protected_bytes(), row);
        drop((kept, competitor, local));
        gate.release();
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }
}
