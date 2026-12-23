use std::sync::atomic::AtomicBool;

use std::collections::HashMap;

use super::*;
use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
use crate::types::OrdValue;

/// The array kernels of a global aggregate return what the per-row loop returns, for every
/// type, validity shape, float special value and integer extreme.
#[test]
fn ungrouped_kernels_match_the_grouped_loop() {
    let n = 300usize;
    let null = |i: usize, every: usize| every != 0 && i.is_multiple_of(every);
    let mut outcomes = 0;
    for every in [0usize, 1, 3] {
        let opt = |i: usize| !null(i, every);
        let floats = [
            f64::NAN,
            -f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            0.0,
            1e308,
            -1e308,
            5e-324,
        ];
        let arrays: Vec<(DataType, ArrayRef)> = vec![
            (
                DataType::Bool,
                Arc::new(BooleanArray::from_iter(
                    (0..n).map(|i| opt(i).then_some(i % 2 == 0)),
                )),
            ),
            (
                DataType::Int32,
                Arc::new(Int32Array::from_iter(
                    (0..n).map(|i| opt(i).then_some([i32::MIN, i32::MAX, 7][i % 3])),
                )),
            ),
            (
                DataType::Int64,
                Arc::new(Int64Array::from_iter((0..n).map(|i| {
                    opt(i).then_some([i64::MAX, i64::MAX, i64::MIN, -1][i % 4])
                }))),
            ),
            (
                DataType::UInt64,
                Arc::new(UInt64Array::from_iter(
                    (0..n).map(|i| opt(i).then_some(i as u64 + 3)),
                )),
            ),
            (
                DataType::UInt64,
                Arc::new(UInt64Array::from_iter(
                    (0..n).map(|i| opt(i).then_some(u64::MAX - i as u64)),
                )),
            ),
            (
                DataType::Float32,
                Arc::new(Float32Array::from_iter(
                    (0..n).map(|i| opt(i).then_some(floats[i % floats.len()] as f32)),
                )),
            ),
            (
                DataType::Float64,
                Arc::new(Float64Array::from_iter(
                    (0..n).map(|i| opt(i).then_some(floats[i % floats.len()])),
                )),
            ),
            (
                DataType::Float64,
                Arc::new(Float64Array::from_iter(
                    (0..n).map(|i| opt(i).then_some(floats[4 + i % 5])),
                )),
            ),
            (
                DataType::Timestamp,
                Arc::new(TimestampMicrosecondArray::from_iter(
                    (0..n).map(|i| opt(i).then_some(1_000 - i as i64)),
                )),
            ),
            (
                DataType::VarChar,
                Arc::new(StringViewArray::from_iter((0..n).map(|i| {
                    opt(i).then(|| format!("{}-{}", i * 7 % 31, "é".repeat(i % 20)))
                }))),
            ),
            (
                DataType::VarBytes,
                Arc::new(BinaryViewArray::from_iter(
                    (0..n).map(|i| opt(i).then(|| vec![(i * 5 % 251) as u8; i % 20])),
                )),
            ),
        ];
        for (ty, array) in arrays {
            for kind in [
                AggKind::CountStar,
                AggKind::Count,
                AggKind::Sum,
                AggKind::Avg,
                AggKind::Min,
                AggKind::Max,
            ] {
                let numeric = !matches!(
                    ty,
                    DataType::Bool | DataType::Timestamp | DataType::VarChar | DataType::VarBytes
                );
                if matches!(kind, AggKind::Sum | AggKind::Avg) && !numeric {
                    continue;
                }
                let output_type = match kind {
                    AggKind::CountStar | AggKind::Count => DataType::Int64,
                    AggKind::Avg => DataType::Float64,
                    AggKind::Sum => match ty {
                        DataType::Int32 | DataType::Int64 => DataType::Int64,
                        DataType::UInt64 => DataType::UInt64,
                        _ => DataType::Float64,
                    },
                    _ => ty,
                };
                let spec = VecAggSpec {
                    kind,
                    args: Vec::new(),
                    filter: None,
                    distinct: false,
                    output_type,
                    key_type: None,
                    order_by: Vec::new(),
                };
                let run = |kernel: bool| -> Result<RecordBatch> {
                    let mut table = HashAggTable::new(&[], std::slice::from_ref(&spec));
                    table.ensure_ungrouped_slot();
                    for (offset, len) in [(0, 64), (64, 1), (65, 235)] {
                        let arg = vec![ColumnarValue::Array(array.slice(offset, len))];
                        let acc = &mut table.accs[0];
                        if !kernel || !acc.update_ungrouped(&arg, len)? {
                            acc.update_batch(arg, &[], &vec![0; len], len)?;
                        }
                    }
                    let schema = build_partial_agg_schema(&[], std::slice::from_ref(&spec));
                    Ok(table.into_partial_batch(&schema)?.batch)
                };
                let case = format!("{kind:?}({ty:?}) null every {every}");
                match (run(false), run(true)) {
                    (Ok(want), Ok(got)) => {
                        // Partial state holds exact sums and raw float bits.
                        for (want, got) in want.columns().iter().zip(got.columns()) {
                            assert_eq!(want.to_data(), got.to_data(), "{case}");
                        }
                        outcomes += 1;
                    }
                    (Err(want), Err(got)) => {
                        assert_eq!(want.to_string(), got.to_string(), "{case}");
                        outcomes += 1;
                    }
                    (want, got) => panic!("{case}: {want:?} vs {got:?}"),
                }
            }
        }
    }
    assert_eq!(outcomes, 3 * (11 * 4 + 7 * 2));
}

/// A1.2.4: a worker whose sibling holds every free byte before its first batch still makes
/// progress on its funded DISTINCT credit, one protected singleton at a time, and the result
/// is exact. Withholding the credit (negative control) reproduces the stress failure: a
/// single-row update refused with nothing left to drain locally.
#[test]
fn distinct_worker_progresses_on_its_credit_when_a_sibling_holds_all_memory() {
    for protected in [true, false] {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let input_schema = arrow_schema_from_types(&[
            ("g", DataType::Int64, false),
            ("v", DataType::Int64, false),
        ]);
        let column = |index: usize, name: &str| {
            VecExpr::from_bound(&BoundExpr::ColumnRef {
                index,
                name: name.into(),
                data_type: DataType::Int64,
            })
        };
        let mut sink = HashAggregateSink::new(
            vec![column(0, "g")],
            vec![DataType::Int64],
            vec![VecAggSpec {
                kind: AggKind::Count,
                args: vec![column(1, "v")],
                filter: None,
                distinct: true,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            }],
            arrow_schema_from_types(&[
                ("g", DataType::Int64, false),
                ("n", DataType::Int64, false),
            ]),
            Arc::clone(&output),
        );
        sink.hasher = PartitionHasher::from_seed(41);
        let mut local = sink.init_local(&ctx).unwrap();
        if !protected {
            local.progress = None;
        }
        let mem = Arc::clone(ctx.memory_manager());
        let mut sibling = ctx.reserve_memory("test_sibling_worker");
        sibling.try_grow(mem.available_bytes()).unwrap();
        let rows = 96i64;
        let batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![
                Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % 4))),
                Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % 24))),
            ],
        )
        .unwrap();
        let result = sink.consume(ExecBatch::new(batch), &mut local, &ctx);
        if !protected {
            assert!(
                matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                "{result:?}"
            );
            drop((local, sibling, sink, output));
            assert_eq!(mem.used_bytes(), 0);
            continue;
        }
        if let Err(err) = result {
            let trace = mem.admission_trace();
            panic!("{err:?} {:#?}", &trace[trace.len().saturating_sub(6)..]);
        }
        assert!(sink.spilled.load(AtomicOrdering::Acquire));
        assert!(mem.admission_outcome_count(AdmissionOutcome::FallbackSucceeded) > 0);
        assert!(mem.peak_bytes() <= mem.limit_bytes());
        drop(sibling);
        sink.combine(local, &ctx).unwrap();
        sink.finalize(&ctx).unwrap();
        let source = SpoolSource::new(output);
        let mut input = source.init_local(&ctx).unwrap();
        let mut out = Vec::new();
        while let Some(batch) = source.next_batch(&mut input, &ctx).unwrap() {
            batch.append_rows(&mut out).unwrap();
        }
        out.sort_by_key(|row| match row[0] {
            Value::Int64(g) => g,
            _ => unreachable!(),
        });
        // Group g holds v in {g, g + 4, ..., g + 20}: six distinct values each.
        assert_eq!(
            out,
            (0..4)
                .map(|g| vec![Value::Int64(g), Value::Int64(6)])
                .collect::<Vec<_>>()
        );
        drop((input, source, sink));
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}

#[test]
fn mixed_distinct_first_chunk_requires_the_worker_loan() {
    for with_credit in [false, true] {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let input_schema = arrow_schema_from_types(&[
            ("g", DataType::VarChar, false),
            ("v", DataType::Int64, false),
        ]);
        let column = |index: usize, name: &str, data_type| {
            VecExpr::from_bound(&BoundExpr::ColumnRef {
                index,
                name: name.into(),
                data_type,
            })
        };
        let mut sink = HashAggregateSink::new(
            vec![column(0, "g", DataType::VarChar)],
            vec![DataType::VarChar],
            vec![
                VecAggSpec {
                    kind: AggKind::Count,
                    args: vec![column(1, "v", DataType::Int64)],
                    filter: None,
                    distinct: true,
                    output_type: DataType::Int64,
                    key_type: None,
                    order_by: Vec::new(),
                },
                VecAggSpec {
                    kind: AggKind::Count,
                    args: vec![column(1, "v", DataType::Int64)],
                    filter: None,
                    distinct: false,
                    output_type: DataType::Int64,
                    key_type: None,
                    order_by: Vec::new(),
                },
            ],
            arrow_schema_from_types(&[
                ("g", DataType::VarChar, false),
                ("n", DataType::Int64, false),
                ("total", DataType::Int64, false),
            ]),
            Arc::clone(&output),
        );
        sink.hasher = PartitionHasher::from_seed(41);
        let group = |i: i64| format!("g{:02}_{}", i % 8, "k".repeat(96));
        let mut local = sink.init_local(&ctx).unwrap();
        let rows = 64i64;
        let batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![
                Arc::new(StringViewArray::from_iter_values((0..rows).map(group))),
                Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % 16))),
            ],
        )
        .unwrap();
        sink.consume(ExecBatch::new(batch), &mut local, &ctx)
            .unwrap();
        assert!(!sink.spilled.load(AtomicOrdering::Acquire));
        assert!(local.table.num_groups > 0);
        // A sibling takes every free byte. Relief must still drain this
        // worker, from its first key chunk through the radix writer setup.
        let mem = Arc::clone(ctx.memory_manager());
        // A previous writer still holds the first-key credit. Keep its charge
        // live, and withhold the worker loan in the negative control only.
        let prior = local.table.distinct.take_drain_credit();
        let withheld = if with_credit {
            None
        } else {
            local.progress.take()
        };
        let barrier = std::sync::Barrier::new(2);
        let result = std::thread::scope(|scope| {
            let competitor = scope.spawn(|| {
                let mut sibling = ctx.reserve_memory("test_sibling_worker");
                sibling.try_grow(mem.available_bytes()).unwrap();
                barrier.wait();
                barrier.wait();
                drop(sibling);
            });
            barrier.wait();
            let result = sink.relieve_pressure(&mut local, &ctx);
            barrier.wait();
            competitor.join().unwrap();
            result
        });
        drop((prior, withheld));
        assert!(
            mem.admission_trace()
                .iter()
                .any(|e| e.label == "hash_agg_distinct_drain"
                    && e.outcome
                        == if with_credit {
                            AdmissionOutcome::Loaned
                        } else {
                            AdmissionOutcome::Refused
                        })
        );
        if !with_credit {
            assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));
            drop((local, output, sink));
            assert_eq!(mem.used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
            continue;
        }
        result.unwrap();
        assert!(mem.peak_bytes() <= mem.limit_bytes());
        sink.combine(local, &ctx).unwrap();
        sink.finalize(&ctx).unwrap();
        let source = SpoolSource::new(output);
        let mut input = source.init_local(&ctx).unwrap();
        let mut out = Vec::new();
        while let Some(batch) = source.next_batch(&mut input, &ctx).unwrap() {
            batch.append_rows(&mut out).unwrap();
        }
        out.sort_by(|a, b| format!("{:?}", a[0]).cmp(&format!("{:?}", b[0])));
        // Group i % 8 sees v in {i % 16}: two distinct values each.
        let expected: Vec<_> = (0..8)
            .map(|g| vec![Value::VarChar(group(g)), Value::Int64(2), Value::Int64(8)])
            .collect();
        assert_eq!(out, expected);
        drop((input, source, sink));
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}

#[test]
fn distinct_aggregate_relief_at_the_hard_limit_drains_on_the_worker_credit() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let output = Arc::new(SpoolBuffer::new());
    let input_schema = arrow_schema_from_types(&[
        ("g", DataType::VarChar, false),
        ("v", DataType::Int64, false),
    ]);
    let column = |index: usize, name: &str, data_type| {
        VecExpr::from_bound(&BoundExpr::ColumnRef {
            index,
            name: name.into(),
            data_type,
        })
    };
    let mut sink = HashAggregateSink::new(
        vec![column(0, "g", DataType::VarChar)],
        vec![DataType::VarChar],
        vec![VecAggSpec {
            kind: AggKind::Count,
            args: vec![column(1, "v", DataType::Int64)],
            filter: None,
            distinct: true,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        }],
        arrow_schema_from_types(&[
            ("g", DataType::VarChar, false),
            ("n", DataType::Int64, false),
        ]),
        Arc::clone(&output),
    );
    sink.hasher = PartitionHasher::from_seed(41);
    let group = |i: i64| format!("g{:02}_{}", i % 8, "k".repeat(96));
    let mut local = sink.init_local(&ctx).unwrap();
    let rows = 64i64;
    let batch = RecordBatch::try_new(
        Arc::clone(&input_schema),
        vec![
            Arc::new(StringViewArray::from_iter_values((0..rows).map(group))),
            Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i % 16))),
        ],
    )
    .unwrap();
    sink.consume(ExecBatch::new(batch), &mut local, &ctx)
        .unwrap();
    assert!(!sink.spilled.load(AtomicOrdering::Acquire));
    assert!(local.table.num_groups > 0);
    // A sibling takes every free byte. Relief must still drain this
    // worker, from its first key chunk through the radix writer setup.
    let mem = Arc::clone(ctx.memory_manager());
    let mut sibling = ctx.reserve_memory("test_sibling_worker");
    sibling.try_grow(mem.available_bytes()).unwrap();
    if let Err(err) = sink.relieve_pressure(&mut local, &ctx) {
        let trace = mem.admission_trace();
        panic!("{err:?} {:#?}", &trace[trace.len().saturating_sub(6)..]);
    }
    assert!(sink.spilled.load(AtomicOrdering::Acquire));
    assert!(mem.admission_trace().iter().any(|e| {
        e.label == "hash_agg_distinct_progress" && e.outcome == AdmissionOutcome::FallbackSucceeded
    }));
    assert!(mem.peak_bytes() <= mem.limit_bytes());
    drop(sibling);
    sink.combine(local, &ctx).unwrap();
    sink.finalize(&ctx).unwrap();
    let source = SpoolSource::new(output);
    let mut input = source.init_local(&ctx).unwrap();
    let mut out = Vec::new();
    while let Some(batch) = source.next_batch(&mut input, &ctx).unwrap() {
        batch.append_rows(&mut out).unwrap();
    }
    out.sort_by(|a, b| format!("{:?}", a[0]).cmp(&format!("{:?}", b[0])));
    // Group i % 8 sees v in {i % 16}: two distinct values each.
    let expected: Vec<_> = (0..8)
        .map(|g| vec![Value::VarChar(group(g)), Value::Int64(2)])
        .collect();
    assert_eq!(out, expected);
    drop((input, source, sink));
    assert_eq!(mem.used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn distinct_aggregates_spill_when_worker_merge_cannot_admit_growth() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        spill_trigger_ratio: 1.0,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let output = Arc::new(SpoolBuffer::new());
    let input_schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let arg = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "v".into(),
        data_type: DataType::Int64,
    });
    let mut sink = HashAggregateSink::new(
        vec![],
        vec![],
        vec![
            VecAggSpec {
                kind: AggKind::Count,
                args: vec![arg],
                filter: None,
                distinct: true,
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
        arrow_schema_from_types(&[
            ("n", DataType::Int64, false),
            ("total", DataType::Int64, false),
        ]),
        Arc::clone(&output),
    );
    sink.hasher = PartitionHasher::from_seed(23);
    let worker = |start: i64| {
        let mut local = sink.init_local(&ctx).unwrap();
        let batch = RecordBatch::try_new(
            Arc::clone(&input_schema),
            vec![Arc::new(Int64Array::from_iter_values(start..start + 850))],
        )
        .unwrap();
        sink.consume(ExecBatch::new(batch), &mut local, &ctx)
            .unwrap();
        assert_eq!(local.table.distinct.len(), 850);
        assert!(!sink.spilled.load(AtomicOrdering::Acquire));
        local
    };
    sink.combine(worker(0), &ctx).unwrap();
    let local = worker(425);
    let mut pressure = ctx.reserve_memory("test_distinct_combine_pressure");
    pressure.try_grow(32 * 1024).unwrap();
    assert!(!ctx.memory_manager().should_spill());
    sink.combine(local, &ctx).unwrap();
    assert!(sink.spilled.load(AtomicOrdering::Acquire));
    drop(pressure);
    sink.finalize(&ctx).unwrap();
    assert!(stats.snapshot().bytes_spilled > 0);
    assert!(stats.snapshot().peak_memory_bytes <= cfg.memory_limit_bytes as u64);
    let source = SpoolSource::new(output);
    let mut input = source.init_local(&ctx).unwrap();
    let batch = source.next_batch(&mut input, &ctx).unwrap().unwrap();
    let mut rows = Vec::new();
    batch.append_rows(&mut rows).unwrap();
    assert_eq!(rows, vec![vec![Value::Int64(1275), Value::Int64(1700)]]);
    assert!(source.next_batch(&mut input, &ctx).unwrap().is_none());
    // Spool reads keep each batch's owner (F-012): the result stays charged until dropped.
    assert!(batch.is_charged_or_pinned());
    drop(batch);
    drop(input);
    drop(source);
    drop(sink);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}
use crate::exec::pipeline::spool::{NegateOp, SpoolSource};
use crate::exec::pipeline::{Pipeline, PipelineSource, execute_pipeline};
use crate::exec::{AtomicExecutionStats, ExecutionConfig};
use crate::sql::expr::BoundExpr;

#[test]
fn distinct_aggregates_spill_hot_groups_and_mixed_ungrouped_specs() {
    let input_schema =
        arrow_schema_from_types(&[("g", DataType::Int64, true), ("v", DataType::Int64, true)]);
    let group = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "g".into(),
        data_type: DataType::Int64,
    });
    let arg = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 1,
        name: "v".into(),
        data_type: DataType::Int64,
    });
    for grouped in [false, true] {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let mut fields = Vec::new();
        if grouped {
            fields.push(("g", DataType::Int64, true));
        }
        fields.extend([
            ("n", DataType::Int64, false),
            ("s", DataType::Int64, true),
            ("a", DataType::Float64, true),
            ("total", DataType::Int64, false),
            ("ordinary_sum", DataType::Int64, true),
        ]);
        let mut sink = HashAggregateSink::new(
            if grouped { vec![group.clone()] } else { vec![] },
            if grouped {
                vec![DataType::Int64]
            } else {
                vec![]
            },
            [
                (AggKind::Count, DataType::Int64, true),
                (AggKind::Sum, DataType::Int64, true),
                (AggKind::Avg, DataType::Float64, true),
                (AggKind::CountStar, DataType::Int64, false),
                (AggKind::Sum, DataType::Int64, false),
            ]
            .into_iter()
            .map(|(kind, output_type, distinct)| VecAggSpec {
                kind,
                args: (kind != AggKind::CountStar)
                    .then(|| arg.clone())
                    .into_iter()
                    .collect(),
                filter: None,
                distinct,
                output_type,
                key_type: None,
                order_by: Vec::new(),
            })
            .collect(),
            arrow_schema_from_types(&fields),
            Arc::clone(&output),
        );
        sink.hasher = PartitionHasher::from_seed(23);
        if !grouped {
            let empty_output = Arc::new(SpoolBuffer::new());
            let empty_sink = HashAggregateSink::new(
                vec![],
                vec![],
                sink.aggs.clone(),
                Arc::clone(&sink.output_schema),
                Arc::clone(&empty_output),
            );
            empty_sink.finalize(&ctx).unwrap();
            let source = SpoolSource::new(empty_output);
            let mut input = source.init_local(&ctx).unwrap();
            let mut rows = Vec::new();
            source
                .next_batch(&mut input, &ctx)
                .unwrap()
                .unwrap()
                .append_rows(&mut rows)
                .unwrap();
            assert_eq!(
                rows,
                vec![vec![
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                    Value::Int64(0),
                    Value::Null
                ]],
            );
            assert!(source.next_batch(&mut input, &ctx).unwrap().is_none());
        }
        const N: i64 = 6_000;
        let null_row = ExecBatch::new(
            rows_to_record_batch(&input_schema, &[vec![Value::Null, Value::Null]]).unwrap(),
        );
        for worker in 0..2 {
            let mut local = sink.init_local(&ctx).unwrap();
            if worker == 0 {
                sink.consume(null_row.clone(), &mut local, &ctx).unwrap();
            }
            for start in (0..N).step_by(128) {
                let rows = (start..(start + 128).min(N))
                    .map(|v| vec![Value::Int64(7), Value::Int64(v)])
                    .collect::<Vec<_>>();
                let batch = ExecBatch::new(rows_to_record_batch(&input_schema, &rows).unwrap());
                sink.consume(batch, &mut local, &ctx).unwrap();
            }
            sink.combine(local, &ctx).unwrap();
        }
        sink.finalize(&ctx).unwrap();
        assert!(stats.snapshot().bytes_spilled > 0);
        assert!(stats.snapshot().peak_memory_bytes <= cfg.memory_limit_bytes as u64);
        let source = SpoolSource::new(output);
        let mut input = source.init_local(&ctx).unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = source.next_batch(&mut input, &ctx).unwrap() {
            batch.append_rows(&mut actual).unwrap();
        }
        let mut hot = vec![
            Value::Int64(N),
            Value::Int64(N * (N - 1) / 2),
            Value::Float64((N - 1) as f64 / 2.0),
            Value::Int64(2 * N + i64::from(!grouped)),
            Value::Int64(N * (N - 1)),
        ];
        let expected = if grouped {
            hot.insert(0, Value::Int64(7));
            actual.sort_by_key(|row| row[0].as_ord());
            vec![
                vec![
                    Value::Null,
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                    Value::Int64(1),
                    Value::Null,
                ],
                hot,
            ]
        } else {
            vec![hot]
        };
        assert_eq!(actual, expected);
        drop(input);
        drop(source);
        drop(sink);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}

/// `F-009`: when the whole group table cannot be converted to partials at once, the spill
/// converts admitted group ranges instead and the final result is unchanged.
#[test]
fn grouped_spill_converts_group_ranges_when_whole_table_is_refused() {
    let schema =
        arrow_schema_from_types(&[("g", DataType::Int64, false), ("v", DataType::Int64, false)]);
    let groups = 2048i64;
    let input = ExecBatch::new(
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..groups)),
                Arc::new(Int64Array::from_iter_values((0..groups).map(|g| g * 3))),
            ],
        )
        .unwrap(),
    );
    let col = |index: usize, name: &str| {
        VecExpr::from_bound(&BoundExpr::ColumnRef {
            index,
            name: name.into(),
            data_type: DataType::Int64,
        })
    };
    let output_schema =
        arrow_schema_from_types(&[("g", DataType::Int64, false), ("s", DataType::Int64, true)]);
    let cfg = ExecutionConfig {
        memory_limit_bytes: 4 * 1024 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let output = Arc::new(SpoolBuffer::new());
    let sink = HashAggregateSink::new(
        vec![col(0, "g")],
        vec![DataType::Int64],
        vec![VecAggSpec {
            kind: AggKind::Sum,
            args: vec![col(1, "v")],
            filter: None,
            distinct: false,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        }],
        Arc::clone(&output_schema),
        Arc::clone(&output),
    );
    let mut local = sink.init_local(&ctx).unwrap();
    sink.consume(input, &mut local, &ctx).unwrap();
    let HashAggLocal {
        mut table,
        mut reservation,
        ..
    } = local;
    assert_eq!(table.num_groups, groups as usize);
    // Start from the state the spill converts: no key map, exact live charge.
    table.index.release_slots();
    reservation.resize(table.estimated_memory_bytes()).unwrap();
    let n = table.num_groups;
    let whole = partial_materialization_bytes(
        sink.partial_schema.fields().len(),
        n,
        table.partial_payload_bytes_range(0, n),
        true,
    );
    let mut held = ctx.reserve_memory("competing");
    let manager = ctx.memory_manager();
    held.try_grow(manager.limit_bytes() - manager.used_bytes() - whole * 3 / 4)
        .unwrap();
    assert!(reservation.available_bytes() < whole);

    // Probe 2(d)(iii): paused before conversion, the table is still charged, so a competing
    // reservation can take at most what is left beside it.
    let table_charge = reservation.reserved();
    let charged_floor = held.reserved() + table_charge;
    assert!(table_charge > 0);
    let paused = Arc::new(AtomicBool::new(false));
    let (hook_mgr, hook_paused) = (Arc::clone(ctx.memory_manager()), Arc::clone(&paused));
    set_test_before_agg_spill_convert_hook(Some(Box::new(move || {
        assert!(hook_mgr.used_bytes() >= charged_floor);
        let mut competing = hook_mgr.reserve("paused_competitor", None);
        assert!(
            competing
                .try_grow(hook_mgr.limit_bytes() - charged_floor + 1)
                .is_err()
        );
        hook_paused.store(true, AtomicOrdering::Release);
    })));
    let written = sink.write_ordinary_partials(table, reservation, &ctx);
    set_test_before_agg_spill_convert_hook(None);
    written.unwrap();
    assert!(paused.load(AtomicOrdering::Acquire));
    assert!(sink.spilled.load(AtomicOrdering::Acquire));
    drop(held);
    sink.finalize(&ctx).unwrap();

    let source = SpoolSource::new(output);
    let mut local = source.init_local(&ctx).unwrap();
    let mut actual = Vec::new();
    while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
        let g = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let s = batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        actual.extend((0..batch.num_rows()).map(|row| (g.value(row), s.value(row))));
    }
    actual.sort_unstable();
    let expected: Vec<_> = (0..groups).map(|g| (g, g * 3)).collect();
    assert_eq!(actual, expected);
}

/// The exact sums of a new group are far larger than its row. A worker still spills soon after
/// the trigger, so a sibling with a table of its own leaves it the room to do so.
#[test]
fn groups_with_exact_sums_do_not_outgrow_the_memory_within_one_batch() {
    const GROUPS: i64 = 64;
    let col = |index: usize, name: &str, data_type: DataType| {
        VecExpr::from_bound(&BoundExpr::ColumnRef {
            index,
            name: name.into(),
            data_type,
        })
    };
    let cfg = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        spill_trigger_ratio: 0.1,
        ..ExecutionConfig::default()
    };
    let double = DataType::Float64;
    for kind in [
        AggKind::Variance {
            sample: true,
            sqrt: false,
        },
        AggKind::Avg,
        AggKind::Sum,
    ] {
        let schema = arrow_schema_from_types(&[("g", DataType::Int64, false), ("f", double, true)]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(0..GROUPS)),
            Arc::new(Float64Array::from_iter_values(
                (0..GROUPS).map(|g| g as f64 * 0.1),
            )),
        ];
        let input = ExecBatch::new(RecordBatch::try_new(schema, columns).unwrap());
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let aggs: Vec<_> = (0..10)
            .map(|_| VecAggSpec {
                kind,
                args: vec![col(1, "f", double)],
                filter: None,
                distinct: false,
                output_type: double,
                key_type: None,
                order_by: Vec::new(),
            })
            .collect();
        let mut fields = vec![("g", DataType::Int64, false)];
        fields.extend(aggs.iter().map(|_| ("a", double, true)));
        let sink = HashAggregateSink::new(
            vec![col(0, "g", DataType::Int64)],
            vec![DataType::Int64],
            aggs,
            arrow_schema_from_types(&fields),
            Arc::new(SpoolBuffer::new()),
        );
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(input, &mut local, &ctx).unwrap();
        let manager = ctx.memory_manager();
        assert!(sink.spilled.load(AtomicOrdering::Acquire), "{kind:?}");
        assert!(
            manager.peak_bytes() < manager.limit_bytes() / 2,
            "{kind:?}: {} of {}",
            manager.peak_bytes(),
            manager.limit_bytes()
        );
    }
}

/// A1.3.1: a worker's grouped table answers another worker's relief request. Without a
/// relief hook the aggregate published no estimate and was acknowledged with zero, so a
/// refused projection upstream of `GROUP BY` failed with `NoRelief` while the sibling's
/// table held the memory.
#[test]
fn grouped_table_relieves_a_sibling_workers_refused_admission() {
    use crate::exec::pipeline::pressure::{request_relief, with_relief, with_worker};

    let schema =
        arrow_schema_from_types(&[("g", DataType::Int64, false), ("v", DataType::Int64, false)]);
    let groups = 2048i64;
    let input = ExecBatch::new(
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..groups)),
                Arc::new(Int64Array::from_iter_values((0..groups).map(|g| g * 3))),
            ],
        )
        .unwrap(),
    );
    let col = |index: usize, name: &str| {
        VecExpr::from_bound(&BoundExpr::ColumnRef {
            index,
            name: name.into(),
            data_type: DataType::Int64,
        })
    };
    let output_schema =
        arrow_schema_from_types(&[("g", DataType::Int64, false), ("s", DataType::Int64, true)]);
    let cfg = ExecutionConfig {
        memory_limit_bytes: 4 * 1024 * 1024,
        worker_threads: 2,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let output = Arc::new(SpoolBuffer::new());
    let sink = HashAggregateSink::new(
        vec![col(0, "g")],
        vec![DataType::Int64],
        vec![VecAggSpec {
            kind: AggKind::Sum,
            args: vec![col(1, "v")],
            filter: None,
            distinct: false,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        }],
        Arc::clone(&output_schema),
        Arc::clone(&output),
    );
    let mut holder = sink.init_local(&ctx).unwrap();
    sink.consume(input, &mut holder, &ctx).unwrap();
    let table_charge = sink.relievable_bytes(&holder);
    assert!(table_charge > 0);
    assert_eq!(table_charge, holder.reservation.reserved());

    // Everything else is taken, so the requester's batch fits only once the table spills.
    let manager = ctx.memory_manager();
    let mut competing = ctx.reserve_memory("competing");
    competing
        .try_grow(manager.limit_bytes() - manager.used_bytes())
        .unwrap();
    let wanted = table_charge / 2;
    let registry = ctx.relief_registry();
    let requester = registry.register(0);
    let responder = registry.register(1);
    responder.publish(sink.relievable_bytes(&holder));
    let done = AtomicBool::new(false);
    let (admitted, holder) = std::thread::scope(|scope| {
        let (sink, ctx, done) = (&sink, &ctx, &done);
        // The sibling acknowledges between batches, as `run_worker` does after `consume`.
        let sibling = scope.spawn(move || {
            let holder = std::cell::RefCell::new(holder);
            let relief = || {
                let mut local = holder.borrow_mut();
                let released = sink.relieve_pressure(&mut local, ctx)?;
                responder.publish(sink.relievable_bytes(&local));
                Ok(released)
            };
            with_worker(Some(&responder), || {
                with_relief(&relief, || {
                    while !done.load(AtomicOrdering::Acquire) {
                        responder.acknowledge(ctx).unwrap();
                        std::thread::yield_now();
                    }
                })
            });
            drop(responder);
            holder.into_inner()
        });
        let mut batch = ctx.reserve_memory("project_output");
        let admitted = with_worker(Some(&requester), || request_relief(&mut batch, wanted, ctx))
            .map(|()| batch.reserved());
        done.store(true, AtomicOrdering::Release);
        (admitted, sibling.join().unwrap())
    });
    drop(requester);
    assert_eq!(admitted.unwrap(), wanted);
    assert!(sink.spilled.load(AtomicOrdering::Acquire));
    assert_eq!(holder.table.num_groups, 0);
    assert_eq!(sink.relievable_bytes(&holder), 0);
    let trace = manager.admission_trace();
    assert!(trace.iter().any(|event| {
        event.label == "worker_relief"
            && event.requested == table_charge
            && event.outcome == AdmissionOutcome::FallbackSucceeded
    }));
    assert!(trace.iter().any(|event| {
        event.label == "project_output"
            && event.outcome == AdmissionOutcome::FallbackSucceeded
            && event.relief_acknowledged == 1
    }));

    drop(competing);
    sink.combine(holder, &ctx).unwrap();
    sink.finalize(&ctx).unwrap();
    let source = SpoolSource::new(output);
    let mut local = source.init_local(&ctx).unwrap();
    let mut actual = Vec::new();
    while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
        let g = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let s = batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        actual.extend((0..batch.num_rows()).map(|row| (g.value(row), s.value(row))));
    }
    actual.sort_unstable();
    let expected: Vec<_> = (0..groups).map(|g| (g, g * 3)).collect();
    assert_eq!(actual, expected);
    drop((local, source, sink));
    assert_eq!(manager.used_bytes(), 0);
}

#[test]
fn grouped_float_aggregates_match_across_spill_partials() {
    let schema = arrow_schema_from_types(&[
        ("g", DataType::Int64, false),
        ("v", DataType::Float64, true),
    ]);
    let batch = |values: &[(i64, Option<f64>)]| {
        ExecBatch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(values.iter().map(|(g, _)| *g))),
                    Arc::new(Float64Array::from_iter(values.iter().map(|(_, v)| *v))),
                ],
            )
            .unwrap(),
        )
    };
    let tiny = f64::from_bits(1);
    let canonical_nan = f64::from_bits(0x7ff8_0000_0000_0000);
    let batches = [
        batch(&[
            (0, Some(1e20)),
            (1, Some(-1e20)),
            (2, Some(-0.0)),
            (3, Some(f64::INFINITY)),
            (4, Some(f64::from_bits(0xfff8_0000_0000_0001))),
            (5, None),
            (6, Some(f64::INFINITY)),
            (7, Some(f64::NEG_INFINITY)),
            (8, Some(-tiny)),
            (9, Some(f64::MAX)),
        ]),
        batch(&[
            (0, Some(-1e20)),
            (0, Some(1.0)),
            (1, Some(1e20)),
            (1, Some(tiny)),
            (2, Some(0.0)),
            (3, Some(f64::NEG_INFINITY)),
            (4, Some(2.0)),
            (5, None),
            (6, Some(-4.0)),
            (7, Some(4.0)),
            (8, Some(0.0)),
            (8, Some(0.0)),
            (9, Some(f64::MAX)),
        ]),
        batch(&[(0, Some(1.0))]),
    ];
    let group = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "g".into(),
        data_type: DataType::Int64,
    });
    let arg = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 1,
        name: "v".into(),
        data_type: DataType::Float64,
    });
    let output_schema = arrow_schema_from_types(&[
        ("g", DataType::Int64, false),
        ("s", DataType::Float64, true),
        ("a", DataType::Float64, true),
    ]);

    for distinct in [false, true] {
        for spill in [true, false] {
            let cfg = ExecutionConfig {
                memory_limit_bytes: 256 * 1024,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let mut sink = HashAggregateSink::new(
                vec![group.clone()],
                vec![DataType::Int64],
                [AggKind::Sum, AggKind::Avg]
                    .into_iter()
                    .map(|kind| VecAggSpec {
                        kind,
                        args: vec![arg.clone()],
                        filter: None,
                        distinct,
                        output_type: DataType::Float64,
                        key_type: None,
                        order_by: Vec::new(),
                    })
                    .collect(),
                Arc::clone(&output_schema),
                Arc::clone(&output),
            );
            sink.hasher = PartitionHasher::from_seed(23);
            let mut held = ctx.reserve_memory("test_grouped_float_spill_pressure");
            if spill {
                held.try_grow(ctx.memory_manager().spill_trigger_bytes())
                    .unwrap();
            }
            let mut local = sink.init_local(&ctx).unwrap();
            for input in &batches {
                sink.consume(input.clone(), &mut local, &ctx).unwrap();
            }
            drop(held);
            sink.combine(local, &ctx).unwrap();
            assert_eq!(sink.spilled.load(AtomicOrdering::Acquire), spill);
            sink.finalize(&ctx).unwrap();
            assert_eq!(stats.snapshot().bytes_spilled > 0, spill);

            let source = SpoolSource::new(output);
            let mut local = source.init_local(&ctx).unwrap();
            let mut actual = Vec::new();
            while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
                let g = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let s = batch
                    .batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let a = batch
                    .batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    let bits =
                        |col: &Float64Array| col.is_valid(row).then(|| col.value(row).to_bits());
                    actual.push((g.value(row), bits(s), bits(a)));
                }
            }
            actual.sort_unstable_by_key(|row| row.0);
            let (sum, avg) = if distinct {
                (1.0, 1.0 / 3.0)
            } else {
                (2.0, 0.5)
            };
            let max_terms = if distinct { f64::MAX } else { f64::INFINITY };
            let expected = [
                (0, Some(sum), Some(avg)),
                (1, Some(tiny), Some(0.0)),
                (2, Some(0.0), Some(0.0)),
                (3, Some(canonical_nan), Some(canonical_nan)),
                (4, Some(canonical_nan), Some(canonical_nan)),
                (5, None, None),
                (6, Some(f64::INFINITY), Some(f64::INFINITY)),
                (7, Some(f64::NEG_INFINITY), Some(f64::NEG_INFINITY)),
                (8, Some(-tiny), Some(-0.0)),
                (9, Some(max_terms), Some(max_terms)),
            ]
            .map(|(g, s, a)| (g, s.map(f64::to_bits), a.map(f64::to_bits)));
            assert_eq!(actual, expected, "distinct={distinct}, spill={spill}");
        }
    }
}

#[test]
fn ungrouped_float_aggregates_match_across_local_and_distinct_spill_routes() {
    for data_type in [DataType::Float32, DataType::Float64] {
        let schema = arrow_schema_from_types(&[("v", data_type, true)]);
        let batch = |values: Vec<Option<f64>>| {
            let array: ArrayRef = match data_type {
                DataType::Float32 => Arc::new(Float32Array::from_iter(
                    values.into_iter().map(|v| v.map(|v| v as f32)),
                )),
                _ => Arc::new(Float64Array::from(values)),
            };
            ExecBatch::new(RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap())
        };
        let batches = [
            batch(vec![Some(1e20)]),
            batch(vec![Some(-1e20), Some(1.0), Some(1.0), None]),
            batch(vec![Some(-0.0), Some(0.0)]),
        ];
        let arg = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "v".into(),
            data_type,
        });
        let output_schema = arrow_schema_from_types(&[("out", DataType::Float64, true)]);

        for (distinct, split, seed) in [
            (false, false, None),
            (false, true, None),
            (true, false, None),
            (true, true, Some(23)),
            (true, true, Some(113)),
        ] {
            let spill = seed.is_some();
            for kind in [AggKind::Sum, AggKind::Avg] {
                let cfg = ExecutionConfig {
                    memory_limit_bytes: 256 * 1024,
                    ..ExecutionConfig::default()
                };
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                let output = Arc::new(SpoolBuffer::new());
                let mut sink = HashAggregateSink::new(
                    vec![],
                    vec![],
                    vec![VecAggSpec {
                        kind,
                        args: vec![arg.clone()],
                        filter: None,
                        distinct,
                        output_type: DataType::Float64,
                        key_type: None,
                        order_by: Vec::new(),
                    }],
                    Arc::clone(&output_schema),
                    Arc::clone(&output),
                );
                let mut held = ctx.reserve_memory("test_ungrouped_float_spill_pressure");
                if let Some(seed) = seed {
                    sink.hasher = PartitionHasher::from_seed(seed);
                    held.try_grow(ctx.memory_manager().spill_trigger_bytes())
                        .unwrap();
                }
                let mut local = sink.init_local(&ctx).unwrap();
                for input in &batches {
                    sink.consume(input.clone(), &mut local, &ctx).unwrap();
                    if split {
                        sink.combine(local, &ctx).unwrap();
                        local = sink.init_local(&ctx).unwrap();
                    }
                }
                drop(held);
                sink.combine(local, &ctx).unwrap();
                assert_eq!(sink.spilled.load(AtomicOrdering::Acquire), spill);
                sink.finalize(&ctx).unwrap();
                assert_eq!(stats.snapshot().bytes_spilled > 0, spill);

                let source = SpoolSource::new(output);
                let mut local = source.init_local(&ctx).unwrap();
                let batch = source.next_batch(&mut local, &ctx).unwrap().unwrap();
                let out = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let (sum, count) = if distinct { (1.0_f64, 5.0) } else { (2.0, 6.0) };
                let expected = if kind == AggKind::Sum {
                    sum
                } else {
                    sum / count
                };
                assert_eq!(out.len(), 1);
                assert!(out.is_valid(0));
                assert_eq!(
                    out.value(0).to_bits(),
                    expected.to_bits(),
                    "{data_type:?} {kind:?}, distinct={distinct}, split={split}, seed={seed:?}",
                );
            }
        }
    }
}

#[test]
fn avg_keeps_integer_only_groups_compact_and_rounds_mixed_subtotals_separately() {
    let spec = VecAggSpec {
        kind: AggKind::Avg,
        args: Vec::new(),
        filter: None,
        distinct: false,
        output_type: DataType::Float64,
        key_type: None,
        order_by: Vec::new(),
    };
    let mut acc = ColAggAcc::new(&spec);
    acc.push_empty_group();
    acc.push_empty_group();
    let integers = ColumnarValue::Dynamic(vec![
        Value::Int64(i64::MAX),
        Value::Int64(1 - i64::MAX),
        Value::Null,
        Value::UInt64((1 << 53) + 1),
    ]);
    acc.update_batch(vec![integers], &[], &[0, 0, 0, 1], 4)
        .unwrap();
    assert_eq!(acc.replay_payload_bytes(), 0);
    acc.update_batch(
        vec![ColumnarValue::Scalar(Value::Float64(
            -((1_u64 << 53) as f64),
        ))],
        &[],
        &[1],
        1,
    )
    .unwrap();
    assert_eq!(acc.replay_payload_bytes(), size_of::<ExactFloatSum>());
    let mut partials = Vec::new();
    acc.append_partial_arrays(&mut partials);
    let schema = build_partial_agg_schema(&[], std::slice::from_ref(&spec));
    let batch = RecordBatch::try_new(schema, partials).unwrap();
    let mut merged = ColAggAcc::new(&spec);
    merged.push_empty_group();
    merged.push_empty_group();
    let mut col = 0;
    merged
        .merge_partial_columns(&batch, &mut col, &[0, 1])
        .unwrap();
    assert_eq!(col, batch.num_columns());
    let output = merged.into_arrow_array().unwrap();
    let values = output.as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(values.values().as_ref(), &[0.5, 0.0]);
    assert_eq!(values.value(1).to_bits(), 0.0_f64.to_bits());
}

fn test_aggregate_spill_writer(
    schema: &SchemaRef,
    weighted: bool,
    ctx: &ExecContext<'_>,
) -> RadixPartitionWriter {
    RadixPartitionWriter::new(
        Arc::clone(schema),
        weighted,
        2,
        ctx.query_id(),
        Arc::clone(ctx.spill_manager()),
        ctx.reserve_memory("test_aggregate_spill"),
        1,
    )
}

#[test]
fn grouped_replay_repartitions_the_rejected_final_block_once() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 27 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let types = [DataType::VarChar];
    let aggs = [VecAggSpec {
        kind: AggKind::CountStar,
        args: Vec::new(),
        filter: None,
        distinct: false,
        output_type: DataType::Int64,
        key_type: None,
        order_by: Vec::new(),
    }];
    let schema = build_partial_agg_schema(&types, &aggs);
    let hasher = PartitionHasher::from_seed(23);
    let child_hasher = hasher.next_depth(1);
    let partitions = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());
    let child_partition = |key: &str| {
        let mut encoded = Vec::new();
        encode_value_ordered(&Value::VarChar(key.into()), true, false, &mut encoded);
        child_hasher.partition_of(&encoded, partitions)
    };
    let suffix = "x".repeat(4_500);
    let first = format!("first-{suffix}");
    let second = (0..64)
        .map(|n| format!("{n}-{suffix}"))
        .find(|key| child_partition(key) != child_partition(&first))
        .unwrap();
    let partial = |keys: &[&str], counts: Vec<i64>| {
        ExecBatch::new(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringViewArray::from_iter_values(keys.iter().copied())),
                    Arc::new(Int64Array::from(counts)),
                ],
            )
            .unwrap(),
        )
    };
    let mut writer = test_aggregate_spill_writer(&schema, false, &ctx);
    writer
        .push_partition_batch(0, partial(&[&first], vec![3]), &stats)
        .unwrap();
    writer
        .push_partition_batch(0, partial(&[&first, &second], vec![5, 7]), &stats)
        .unwrap();
    let reader = writer
        .finish(&stats)
        .unwrap()
        .into_iter()
        .flatten()
        .next()
        .unwrap();
    let _ = &reader;
    assert_eq!(reader.block_count(), 3);

    let depth = AggregateSpillDepth::Radix(0);
    let mut partial_table = HashAggTable::new(&types, &aggs);
    let mut res = ctx.reserve_memory("test_partial_groups");
    let replay = replay_aggregate_partition(&reader, depth, &ctx, |batch| {
        aggregate_replay_chunks(batch, &ctx, |chunk| {
            partial_table.merge_partial_batch(&chunk.batch, &mut res, &ctx)
        })?;
        Ok((partial_table.num_groups, res.reserved()))
    })
    .unwrap();
    let AggregateReplay::Split(Some(error @ Error::MemoryLimitExceeded { .. })) = replay else {
        panic!("the final block must require hard-cap repartitioning");
    };
    assert_eq!(partial_table.num_groups, 1);
    assert!(matches!(&partial_table.accs[0], ColAggAcc::CountStar(counts) if counts == &[8]));
    assert!(res.reserved() >= 2 * first.len());
    drop(partial_table);

    let children = aggregate_spill_children(
        &reader,
        &schema,
        AggregateSpillKey::Columns(1),
        hasher,
        depth,
        Some(error),
        res,
        &ctx,
    )
    .unwrap();
    drop(reader);
    assert_eq!(children.len(), 2);
    let mut results = HashMap::new();
    for (depth, reader) in children {
        let mut table = HashAggTable::new(&types, &aggs);
        let mut res = ctx.reserve_memory("test_repartition_groups");
        let replay = replay_aggregate_partition(&reader, depth, &ctx, |batch| {
            aggregate_replay_chunks(batch, &ctx, |chunk| {
                table.merge_partial_batch(&chunk.batch, &mut res, &ctx)
            })?;
            Ok((table.num_groups, res.reserved()))
        })
        .unwrap();
        assert!(matches!(replay, AggregateReplay::Complete));
        let GroupKeyCol::VarChar(keys) = table.group_cols.pop().unwrap() else {
            unreachable!()
        };
        let ColAggAcc::CountStar(counts) = table.accs.pop().unwrap() else {
            unreachable!()
        };
        for (key, count) in keys.into_iter().zip(counts) {
            assert!(results.insert(key.unwrap(), count).is_none());
        }
    }
    assert_eq!(results, HashMap::from([(first, 8), (second, 7)]));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
/// The replay split is funded by the replay table it replaces: its charge moves into the
/// split's workspace before the table drops, topped up with free memory. A competitor then
/// claims every byte left, and
/// a further one-byte admission is refused. The split still reads, routes and writes every
/// contribution exactly once. The negative control releases the table's charge instead, and
/// the split's first read is refused as before, leaving no memory or file behind.
fn replay_split_is_funded_by_the_dropped_table_under_a_competitor() {
    for withhold in [false, true] {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 27 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let types = [DataType::VarChar];
        let aggs = [VecAggSpec {
            kind: AggKind::CountStar,
            args: Vec::new(),
            filter: None,
            distinct: false,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        }];
        let schema = build_partial_agg_schema(&types, &aggs);
        let hasher = PartitionHasher::from_seed(23);
        let child_hasher = hasher.next_depth(1);
        let partitions = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());
        let child_partition = |key: &str| {
            let mut encoded = Vec::new();
            encode_value_ordered(&Value::VarChar(key.into()), true, false, &mut encoded);
            child_hasher.partition_of(&encoded, partitions)
        };
        let suffix = "x".repeat(4_500);
        let first = format!("first-{suffix}");
        let second = (0..64)
            .map(|n| format!("{n}-{suffix}"))
            .find(|key| child_partition(key) != child_partition(&first))
            .unwrap();
        let partial = |keys: &[&str], counts: Vec<i64>| {
            ExecBatch::new(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(StringViewArray::from_iter_values(keys.iter().copied())),
                        Arc::new(Int64Array::from(counts)),
                    ],
                )
                .unwrap(),
            )
        };
        let mut writer = test_aggregate_spill_writer(&schema, false, &ctx);
        writer
            .push_partition_batch(0, partial(&[&first], vec![3]), &stats)
            .unwrap();
        writer
            .push_partition_batch(0, partial(&[&first, &second], vec![5, 7]), &stats)
            .unwrap();
        let reader = writer
            .finish(&stats)
            .unwrap()
            .into_iter()
            .flatten()
            .next()
            .unwrap();
        let _ = &reader;
        assert_eq!(reader.block_count(), 3);

        let depth = AggregateSpillDepth::Radix(0);
        let mut partial_table = HashAggTable::new(&types, &aggs);
        let mut res = ctx.reserve_memory("test_partial_groups");
        let replay = replay_aggregate_partition(&reader, depth, &ctx, |batch| {
            aggregate_replay_chunks(batch, &ctx, |chunk| {
                partial_table.merge_partial_batch(&chunk.batch, &mut res, &ctx)
            })?;
            Ok((partial_table.num_groups, res.reserved()))
        })
        .unwrap();
        let AggregateReplay::Split(Some(error @ Error::MemoryLimitExceeded { .. })) = replay else {
            panic!("the final block must require hard-cap repartitioning");
        };
        assert_eq!(partial_table.num_groups, 1);
        assert!(matches!(&partial_table.accs[0], ColAggAcc::CountStar(counts) if counts == &[8]));
        assert!(res.reserved() >= 2 * first.len());
        drop(partial_table);

        let competitor = std::rc::Rc::new(std::cell::RefCell::new(None));
        let (hook_mgr, hook_competitor) = (
            Arc::clone(ctx.memory_manager()),
            std::rc::Rc::clone(&competitor),
        );
        SPLIT_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move |point| {
                assert_eq!(point, SplitPoint::Funded);
                let mut held = hook_mgr.reserve("split_competitor", None);
                held.try_grow(hook_mgr.limit_bytes() - hook_mgr.used_bytes())
                    .unwrap();
                assert!(hook_mgr.reserve("one_more_byte", None).try_grow(1).is_err());
                *hook_competitor.borrow_mut() = Some(held);
            }));
        });
        WITHHOLD_SPLIT_FUNDING.with(|flag| flag.set(withhold));
        let split = aggregate_spill_children(
            &reader,
            &schema,
            AggregateSpillKey::Columns(1),
            hasher,
            depth,
            Some(error),
            res,
            &ctx,
        );
        WITHHOLD_SPLIT_FUNDING.with(|flag| flag.set(false));
        SPLIT_HOOK.with(|slot| slot.borrow_mut().take());
        let held = competitor
            .borrow_mut()
            .take()
            .expect("the split reached its funded point");
        drop(held);
        if withhold {
            assert!(matches!(split, Err(Error::MemoryLimitExceeded { .. })));
            drop(reader);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
            continue;
        }
        let children = split.unwrap();
        drop(reader);
        assert_eq!(children.len(), 2);
        let mut results = HashMap::new();
        for (depth, reader) in children {
            let mut table = HashAggTable::new(&types, &aggs);
            let mut res = ctx.reserve_memory("test_repartition_groups");
            let replay = replay_aggregate_partition(&reader, depth, &ctx, |batch| {
                aggregate_replay_chunks(batch, &ctx, |chunk| {
                    table.merge_partial_batch(&chunk.batch, &mut res, &ctx)
                })?;
                Ok((table.num_groups, res.reserved()))
            })
            .unwrap();
            assert!(matches!(replay, AggregateReplay::Complete));
            let GroupKeyCol::VarChar(keys) = table.group_cols.pop().unwrap() else {
                unreachable!()
            };
            let ColAggAcc::CountStar(counts) = table.accs.pop().unwrap() else {
                unreachable!()
            };
            for (key, count) in keys.into_iter().zip(counts) {
                assert!(results.insert(key.unwrap(), count).is_none());
            }
        }
        assert_eq!(results, HashMap::from([(first, 8), (second, 7)]));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}

#[test]
fn distinct_replay_rejects_wide_keys_before_changing_existing_weights() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 16 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[("key", DataType::VarChar, false)]);
    let old = "a".repeat(2_000);
    let new = "b".repeat(2_000);
    let batch = |keys: &[&str], weights| {
        ExecBatch::with_weights(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringViewArray::from_iter_values(
                    keys.iter().copied(),
                ))],
            )
            .unwrap(),
            Int64Array::from(weights),
        )
        .unwrap()
    };
    let mut table = DistinctLocal::new(
        KeyKind::Bytes,
        Some(ctx.reserve_memory("test_distinct_replay")),
    );
    table
        .replay_batch(&batch(&[&old], vec![1_i64]), &ctx)
        .unwrap();
    assert!(table.reservation.as_ref().unwrap().reserved() >= 2 * old.len());
    let mut held = ctx.reserve_memory("test_replay_budget");
    held.try_grow(3_000).unwrap();
    assert!(matches!(
        table.replay_batch(&batch(&[&old, &new], vec![-1, 1]), &ctx),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    assert_eq!(table.index.len(), 1);
    assert_eq!(table.weights, [1]);
    drop(table);
    drop(held);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
}

#[test]
fn aggregate_depth_cap_isolates_a_key_and_stops_on_an_indivisible_partition() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = aggregate_distinct_schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(BinaryViewArray::from_iter_values([
            b"a", b"b", b"a",
        ]))],
    )
    .unwrap();
    let mut writer = test_aggregate_spill_writer(&schema, false, &ctx);
    writer
        .push_partition_batch(0, ExecBatch::new(batch), &stats)
        .unwrap();
    let reader = writer
        .finish(&stats)
        .unwrap()
        .into_iter()
        .flatten()
        .next()
        .unwrap();
    let _ = &reader;
    let cap = AggregateSpillDepth::Radix(MAX_AGG_SPILL_DEPTH);
    let error = || {
        Some(Error::MemoryLimitExceeded {
            requested: 2,
            limit: 1,
        })
    };
    let hasher = PartitionHasher::from_seed(23);
    let children = aggregate_spill_children(
        &reader,
        &schema,
        AggregateSpillKey::EncodedValue,
        hasher,
        cap,
        error(),
        ctx.reserve_memory("test_replay_table"),
        &ctx,
    )
    .unwrap();
    drop(reader);
    assert_eq!(children.len(), 2);
    assert!(matches!(children[1].0, AggregateSpillDepth::SingleKey));
    assert_eq!(children[1].1.row_count(), 2);
    assert!(matches!(
        children[0].0,
        AggregateSpillDepth::Radix(MAX_AGG_SPILL_DEPTH)
    ));
    assert_eq!(children[0].1.row_count(), 1);
    for (depth, child) in children {
        assert!(matches!(
            aggregate_spill_children(
                &child,
                &schema,
                AggregateSpillKey::EncodedValue,
                hasher,
                depth,
                error(),
                ctx.reserve_memory("test_replay_table"),
                &ctx
            ),
            Err(Error::MemoryLimitExceeded {
                requested: 2,
                limit: 1
            })
        ));
    }
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn set_worker_funds_byte_view_rows_before_the_first_pull_and_reuses_the_credit() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        spill_trigger_ratio: 1.0,
        worker_threads: 2,
        ..Default::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[
        ("grp", DataType::VarChar, true),
        ("tag", DataType::Int32, true),
    ]);
    let rb = rows_to_record_batch(
        &schema,
        &[vec![Value::VarChar("a".repeat(168)), Value::Int32(1)]],
    )
    .unwrap();
    let sink = DistinctSink::new(schema, Arc::new(SpoolBuffer::new()));
    let mut local = sink.init_local(&ctx).unwrap();
    let mut competitor = ctx.reserve_memory("competing_worker");
    competitor.try_grow(competitor.available_bytes()).unwrap();
    for sign in [1, -1] {
        let input = ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![sign])).unwrap();
        sink.consume(input, &mut local, &ctx).unwrap_or_else(|e| {
            panic!(
                "sign {sign}: {e}; {:?}",
                ctx.memory_manager().admission_trace()
            )
        });
    }
    drop((competitor, local, sink));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn spilled_set_finalize_emits_each_partition_on_a_retained_worker_credit() {
    use crate::exec::pipeline::PipelineSource;
    use crate::exec::pipeline::spool::SpoolSource;
    use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};

    let cfg = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        worker_threads: 2,
        ..ExecutionConfig::default()
    };
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let batch = |keys: std::ops::Range<i64>, weight: i64| {
        let n = keys.end - keys.start;
        ExecBatch::with_weights(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from_iter_values(keys))],
            )
            .unwrap(),
            Int64Array::from(vec![weight; n as usize]),
        )
        .unwrap()
    };
    // Both workers spill before combine. Finalize then replays partitions
    // and emits each through a fresh row-gather reservation.
    let consumed = |ctx: &ExecContext<'_>, sink: &DistinctSink| {
        let mut locals = [sink.init_local(ctx).unwrap(), sink.init_local(ctx).unwrap()];
        sink.consume(batch(0..40, 1), &mut locals[0], ctx).unwrap();
        sink.consume(batch(20..60, -1), &mut locals[1], ctx)
            .unwrap();
        for local in &mut locals {
            sink.drain_local(local, ctx).unwrap();
        }
        assert!(sink.spilled.load(AtomicOrdering::Acquire));
        for local in locals {
            sink.combine(local, ctx).unwrap();
        }
        assert!(sink.global.lock().unwrap().progress.is_some());
    };
    let fresh = |ctx: &ExecContext<'_>| {
        let output = Arc::new(SpoolBuffer::new());
        let mut sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
        sink.hasher = PartitionHasher::from_seed(0x5e7);
        consumed(ctx, &sink);
        (sink, output)
    };
    let first_gather = {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let (sink, _output) = fresh(&ctx);
        let (result, labels) = record_admission_labels(|| sink.finalize(&ctx));
        result.unwrap();
        labels
            .iter()
            .position(|label| *label == "distinct_gather")
            .expect("partition emit gathers rows")
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let (sink, output) = fresh(&ctx);
    let (result, fired) = refuse_nth_admission(first_gather, || sink.finalize(&ctx));
    assert_eq!(fired, Some("distinct_gather"));
    result.unwrap_or_else(|e| panic!("{e}; {:?}", ctx.memory_manager().admission_trace()));
    assert!(
        ctx.memory_manager()
            .admission_trace()
            .iter()
            .any(|e| { e.label == "distinct_gather" && e.outcome == AdmissionOutcome::Loaned })
    );
    let source = SpoolSource::new_ordered(Arc::clone(&output));
    let mut reader = source.init_local(&ctx).unwrap();
    let mut got = Vec::new();
    while let Some(batch) = source.next_batch(&mut reader, &ctx).unwrap() {
        batch.append_rows(&mut got).unwrap();
    }
    got.sort_by_key(|row| match row[0] {
        Value::Int64(key) => key,
        _ => unreachable!(),
    });
    let expected: Vec<_> = (0..20).map(|key| vec![Value::Int64(key)]).collect();
    assert_eq!(got, expected);
    drop((reader, source, sink, output));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn set_worker_uses_funded_progress_for_a_single_row_after_refusal() {
    use crate::exec::pipeline::PipelineSource;
    use crate::exec::pipeline::spool::SpoolSource;

    let cfg = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        spill_trigger_ratio: 1.0,
        worker_threads: 2,
        ..ExecutionConfig::default()
    };
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();
    for funded in [true, false] {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let output = Arc::new(SpoolBuffer::new());
        let sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
        let mut local = sink.init_local(&ctx).unwrap();
        // A zero-weight row funds the same payload width without adding any set state.
        let zero = ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![0])).unwrap();
        sink.consume(zero, &mut local, &ctx).unwrap();
        assert!(local.index.is_empty());
        if !funded {
            local.progress = Some(SpillWorkspace::new(
                local.reservation.as_ref().unwrap(),
                "withheld_set_credit",
            ));
        }
        let mut competitor = ctx.memory_manager().reserve("competitor", None);
        competitor.try_grow(competitor.available_bytes()).unwrap();
        assert!(competitor.try_grow(1).is_err());
        let signed = ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![-3])).unwrap();
        let result = sink.consume(signed, &mut local, &ctx);
        drop(competitor);
        if funded {
            result.unwrap_or_else(|error| {
                panic!("{error}; {:?}", ctx.memory_manager().admission_trace())
            });
            assert!(ctx.memory_manager().admission_trace().iter().any(|e| {
                e.label == "set_distinct_progress"
                    && e.outcome == AdmissionOutcome::FallbackSucceeded
            }));
            // A duplicate retry would make the final net weight negative.
            let signed = ExecBatch::with_weights(rb.clone(), Int64Array::from(vec![4])).unwrap();
            sink.consume(signed, &mut local, &ctx).unwrap();
            sink.combine(local, &ctx).unwrap();
            sink.finalize(&ctx).unwrap();
            let source = SpoolSource::new_ordered(output);
            let mut reader = source.init_local(&ctx).unwrap();
            let mut got = Vec::new();
            while let Some(batch) = source.next_batch(&mut reader, &ctx).unwrap() {
                batch.append_rows(&mut got).unwrap();
            }
            assert_eq!(got, [vec![Value::Int64(1)]]);
        } else {
            assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));
            assert!(local.index.is_empty());
            drop((local, output));
        }
        drop(sink);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}

/// Each contribution is applied exactly once when any single admission of a two-worker
/// set operation is refused, in memory and with spilled partitions. A refusal that ends
/// the query leaves the output unpublished.
#[test]
fn set_operator_refusal_at_each_admission_applies_every_contribution_once() {
    use std::collections::BTreeMap;

    use crate::exec::pipeline::PipelineSource;
    use crate::exec::pipeline::spool::SpoolSource;
    use crate::exec::spill::memory::{
        act_at_nth_admission, record_admission_labels, refuse_nth_admission,
    };

    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("v", DataType::VarChar, false),
    ]);
    let payload = |key: i64, width: usize| format!("{key:06}{}", "p".repeat(width));
    // Per key, the two workers' signed contributions. A lost or duplicated contribution
    // from either worker changes the sign of some key's net weight.
    let contributions = |key: i64| -> ([i64; 2], [i64; 1]) {
        match key % 5 {
            0 => ([1, 0], [-1]),
            1 => ([-1, 0], [1]),
            2 => ([1, 0], [1]),
            3 => ([2, 0], [-1]),
            _ => ([1, -1], [1]),
        }
    };
    for (limit, keys, width) in [(1024 * 1024, 120, 24), (128 * 1024, 700, 192)] {
        let batch = |keys: &[i64], weights: &[i64]| {
            let rows: Vec<_> = keys
                .iter()
                .map(|&key| vec![Value::Int64(key), Value::VarChar(payload(key, width))])
                .collect();
            ExecBatch::with_weights(
                rows_to_record_batch(&schema, &rows).unwrap(),
                Int64Array::from(weights.to_vec()),
            )
            .unwrap()
        };
        let all: Vec<i64> = (0..keys).collect();
        let worker_batches = |worker: usize| -> Vec<ExecBatch> {
            let mut batches = Vec::new();
            for (round, chunk) in all.chunks(50).enumerate() {
                for pass in 0..2 {
                    let weights: Vec<i64> = chunk
                        .iter()
                        .map(|&key| {
                            let (a, b) = contributions(key);
                            if worker == 0 {
                                a[pass]
                            } else if pass == 0 {
                                b[0]
                            } else {
                                0
                            }
                        })
                        .collect();
                    // Alternate key order between rounds to vary first-seen positions.
                    let mut ordered: Vec<_> = chunk.iter().copied().zip(weights).collect();
                    if (round + worker) % 2 == 1 {
                        ordered.reverse();
                    }
                    let (k, w): (Vec<_>, Vec<_>) = ordered.into_iter().unzip();
                    batches.push(batch(&k, &w));
                }
            }
            batches
        };
        let expected: Vec<Vec<Value>> = all
            .iter()
            .filter(|&&key| {
                let (a, b) = contributions(key);
                a.iter().chain(&b).sum::<i64>() > 0
            })
            .map(|&key| vec![Value::Int64(key), Value::VarChar(payload(key, width))])
            .collect();
        let cfg = ExecutionConfig {
            memory_limit_bytes: limit,
            worker_threads: 2,
            ..ExecutionConfig::default()
        };
        let run = |ctx: &ExecContext<'_>, sink: &DistinctSink| -> Result<()> {
            let mut locals = [sink.init_local(ctx)?, sink.init_local(ctx)?];
            let [a, b] = [worker_batches(0), worker_batches(1)];
            for (left, right) in a.into_iter().zip(b) {
                sink.consume(left, &mut locals[0], ctx)?;
                sink.consume(right, &mut locals[1], ctx)?;
            }
            let [first, second] = locals;
            sink.combine(first, ctx)?;
            sink.combine(second, ctx)?;
            sink.finalize(ctx)
        };
        let read = |ctx: &ExecContext<'_>, output: &Arc<SpoolBuffer>| {
            let source = SpoolSource::new_ordered(Arc::clone(output));
            let mut reader = source.init_local(ctx).unwrap();
            let mut got = Vec::new();
            while let Some(batch) = source.next_batch(&mut reader, ctx).unwrap() {
                batch.append_rows(&mut got).unwrap();
            }
            got.sort_by_key(|row| match row[0] {
                Value::Int64(key) => key,
                _ => unreachable!(),
            });
            got
        };

        // Record the admission sequence of an unrefused run.
        let labels = {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let mut sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
            // A fixed partition hash repeats the same admission sequence in every run.
            sink.hasher = PartitionHasher::from_seed(0x5e7);
            let (result, labels) = record_admission_labels(|| run(&ctx, &sink));
            result.unwrap();
            assert_eq!(
                sink.spilled.load(AtomicOrdering::Acquire),
                limit < 1024 * 1024
            );
            assert_eq!(read(&ctx, &output), expected);
            labels
        };
        // Refuse the first, last and up to six evenly spaced occurrences of every label.
        let mut occurrences: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (nth, label) in labels.iter().enumerate() {
            occurrences.entry(label).or_default().push(nth);
        }
        // In memory, the second worker combines into the global table. Once spilled,
        // combine drains each worker into partitions and finalize replays them.
        let required: &[&str] = if limit < 1024 * 1024 {
            &[
                "distinct_local",
                "set_distinct_progress",
                "distinct_part_merge",
            ]
        } else {
            &[
                "distinct_local",
                "set_distinct_progress",
                "distinct_combine_concat",
            ]
        };
        for label in required {
            assert!(
                occurrences.contains_key(label),
                "{label} not in {:?}",
                occurrences.keys().collect::<Vec<_>>()
            );
        }
        let mut selected: Vec<usize> = occurrences
            .values()
            .flat_map(|positions| {
                let last = positions.len() - 1;
                (0..8).map(move |step| positions[step * last / 7])
            })
            .collect();
        selected.sort_unstable();
        selected.dedup();

        let mut outcomes: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
        for &nth in &selected {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let mut sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
            // A fixed partition hash repeats the same admission sequence in every run.
            sink.hasher = PartitionHasher::from_seed(0x5e7);
            let (result, fired) = refuse_nth_admission(nth, || run(&ctx, &sink));
            // The same input and configuration repeat the recorded sequence up to the
            // refusal.
            assert_eq!(fired, Some(labels[nth]), "admission {nth}");
            let label = labels[nth];
            let entry = outcomes.entry(label).or_default();
            match result {
                Ok(()) => {
                    entry.0 += 1;
                    assert!(
                        read(&ctx, &output) == expected,
                        "refusing admission {nth} ({label}) changed the result"
                    );
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    entry.1 += 1;
                    assert!(!output.is_sealed(), "admission {nth} ({label})");
                }
                Err(error) => panic!("admission {nth} ({label}): {error}"),
            }
            drop((sink, output));
            assert_eq!(ctx.memory_manager().used_bytes(), 0, "admission {nth}");
            assert_eq!(
                ctx.spill_manager().active_file_count(),
                0,
                "admission {nth}"
            );
        }
        // Only these admissions may end the query: the credit itself at `init_local` and
        // the output spool. Every refusal at consume, combine, the partition drain,
        // replay and the replay split (funded by the table it replaces) recovers.
        const TERMINAL: &[&str] = &[
            "set_distinct_progress",
            "sequential_spill_workspace",
            "spool_block_lookup",
        ];
        for (label, (_, terminal)) in &outcomes {
            assert!(
                *terminal == 0 || TERMINAL.contains(label),
                "refusing {label} ended the query: {outcomes:?}"
            );
        }
        for label in required.iter().filter(|label| !TERMINAL.contains(label)) {
            assert!(outcomes[label].0 > 0, "{label}: {outcomes:?}");
        }
        // Cancellation before each sampled admission leaves the output unpublished and
        // releases everything, unless it arrives after the last check.
        let mut cancelled_runs = 0;
        for &nth in &selected {
            let stats = AtomicExecutionStats::default();
            let cancelled = Arc::new(AtomicBool::new(false));
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let output = Arc::new(SpoolBuffer::new());
            let mut sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
            sink.hasher = PartitionHasher::from_seed(0x5e7);
            let flag = Arc::clone(&cancelled);
            let (result, fired) = act_at_nth_admission(
                nth,
                move || flag.store(true, AtomicOrdering::Release),
                || run(&ctx, &sink),
            );
            assert_eq!(fired, Some(labels[nth]), "admission {nth}");
            match result {
                Ok(()) => {
                    // The producer finished before it observed the flag. Read what it
                    // published with the query live again.
                    cancelled.store(false, AtomicOrdering::Release);
                    assert!(read(&ctx, &output) == expected, "cancel at {nth}");
                }
                Err(Error::Cancelled) => {
                    cancelled_runs += 1;
                    assert!(!output.is_sealed(), "cancel at {nth}");
                }
                Err(error) => panic!("cancel at {nth} ({}): {error}", labels[nth]),
            }
            drop((sink, output));
            assert_eq!(ctx.memory_manager().used_bytes(), 0, "cancel at {nth}");
            assert_eq!(
                ctx.spill_manager().active_file_count(),
                0,
                "cancel at {nth}"
            );
        }
        assert!(cancelled_runs * 2 > selected.len(), "{cancelled_runs}");
        eprintln!(
            "limit={limit} admissions={} outcomes={outcomes:?} cancelled={cancelled_runs}/{}",
            labels.len(),
            selected.len()
        );
    }
}

#[test]
fn distinct_spill_streams_exact_signed_weight_pieces() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        target_batch_size: 16,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[("key", DataType::Int64, false)]);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let mut table = DistinctLocal::new(
        KeyKind::Fixed,
        Some(ctx.reserve_memory("test_distinct_spill_table")),
    );
    table.replay_batch(&ExecBatch::new(batch), &ctx).unwrap();
    let positive = i128::from(i64::MAX) * 70 + 11;
    let negative = i128::from(i64::MIN) * 72 - 13;
    table.weights = vec![positive, negative, 0];

    let mut writer = test_aggregate_spill_writer(&schema, true, &ctx);
    assert!(
        table
            .spill_weights(
                &mut writer,
                Some(DataType::Int64),
                PartitionHasher::from_seed(23),
                &ctx,
            )
            .unwrap()
    );
    let mut pieces: HashMap<i64, Vec<i64>> = HashMap::new();
    for reader in writer.finish(&stats).unwrap().into_iter().flatten() {
        let _ = &reader;
        assert!(reader.block_count() > 1);
        for decoded in aggregate_spill_blocks(&reader, 0, &ctx) {
            let decoded = decoded.unwrap();
            let batch = &decoded.batch;
            assert!(batch.num_rows() <= cfg.target_batch_size);
            let keys = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for (&key, &weight) in keys.values().iter().zip(batch.weights_slice().unwrap()) {
                pieces.entry(key).or_default().push(weight);
            }
        }
    }
    let mut expected_positive = vec![i64::MAX; 70];
    expected_positive.push(11);
    let mut expected_negative = vec![i64::MIN; 72];
    expected_negative.push(-13);
    assert_eq!(
        pieces,
        HashMap::from([(1, expected_positive), (2, expected_negative)])
    );
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn distinct_spill_reuses_gather_workspace_at_the_memory_limit() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 16 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[("key", DataType::VarChar, false)]);
    let key = "x".repeat(128);
    let source = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringViewArray::from_iter_values([key.as_str()]))],
    )
    .unwrap();
    let mut chunk = DistinctWeightChunk::new(&ctx);
    chunk
        .rows
        .reserve(&source, distinct_row_workspace(&source, 0))
        .unwrap();
    chunk.rows.push(0).unwrap();
    chunk.weights.push(-5);
    chunk.partitions.push(0);
    let mut held = ctx.reserve_memory("test_distinct_spill_competing_reservation");
    held.try_grow(held.available_bytes() - 64).unwrap();
    let mut writer = test_aggregate_spill_writer(&schema, true, &ctx);

    chunk.write(&source, &mut writer, &ctx).unwrap();
    drop(held);
    let reader = writer
        .finish(&stats)
        .unwrap()
        .into_iter()
        .flatten()
        .next()
        .unwrap();
    let _ = &reader;
    let decoded = aggregate_spill_blocks(&reader, 0, &ctx)
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(decoded.batch.weights_slice(), Some(&[-5][..]));
    let keys = decoded
        .batch
        .batch
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(keys.value(0), key);
    drop((decoded, reader));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn distinct_spill_flushes_staged_rows_to_admit_the_next_gather() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 32 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[("key", DataType::VarChar, false)]);
    let rows = |key: &str, count: usize| {
        let mut keys = StringViewBuilder::with_capacity(count).with_fixed_block_size(2048);
        for _ in 0..count {
            keys.append_value(key);
        }
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(keys.finish())]).unwrap()
    };
    let mut writer = RadixPartitionWriter::new(
        Arc::clone(&schema),
        true,
        2,
        ctx.query_id(),
        Arc::clone(ctx.spill_manager()),
        ctx.reserve_memory("test_distinct_staged_rows"),
        8 * 1024,
    );
    let staged =
        ExecBatch::with_weights(rows(&"a".repeat(128), 16), Int64Array::from(vec![3; 16])).unwrap();
    writer.push_partition_batch(0, staged, &stats).unwrap();
    assert_eq!(ctx.spill_manager().active_file_count(), 0);

    let mut table = DistinctLocal::new(
        KeyKind::Bytes,
        Some(ctx.reserve_memory("test_distinct_spill_table")),
    );
    let next =
        ExecBatch::with_weights(rows(&"b".repeat(128), 1), Int64Array::from(vec![-5])).unwrap();
    table.replay_batch(&next, &ctx).unwrap();
    let size = table.estimated_memory_bytes();
    table.reservation.as_mut().unwrap().resize(size).unwrap();
    let next = &table.kept_batches[0];
    let gather = distinct_row_workspace(next, 0) + (next.num_columns() + 1) * 384;
    // The old batch may need several physical blocks and their index entries.
    // Leave that room while keeping the next gather above capacity.
    let available = 640;
    let retired_index = table.index.memory_bytes();
    assert!(available + retired_index < gather);
    let mut held = ctx.reserve_memory("test_distinct_spill_competing_reservation");
    held.try_grow(held.available_bytes() - available).unwrap();

    assert!(
        table
            .spill_weights(
                &mut writer,
                Some(DataType::VarChar),
                PartitionHasher::from_seed(23),
                &ctx,
            )
            .unwrap()
    );
    drop(held);
    let mut weights = Vec::new();
    for reader in writer.finish(&stats).unwrap().into_iter().flatten() {
        let _ = &reader;
        for decoded in aggregate_spill_blocks(&reader, 0, &ctx) {
            weights.extend_from_slice(decoded.unwrap().batch.weights_slice().unwrap());
        }
    }
    weights.sort_unstable();
    let mut expected = vec![3; 17];
    expected[0] = -5;
    assert_eq!(weights, expected);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

/// A drain under memory held by other workers still writes whole partitions. Spill blocks of
/// a few rows cost a file open, two writes and a close each.
#[test]
fn spill_drains_write_large_blocks_while_competitors_hold_memory() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 8 * 1024 * 1024,
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let output =
        arrow_schema_from_types(&[("k", DataType::Int64, false), ("n", DataType::Int64, false)]);
    let keys = |from: i64, rows: i64| {
        let keys = Int64Array::from_iter_values(from..from + rows);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(keys)]);
        ExecBatch::new(batch.unwrap())
    };
    // Rows and blocks of every partition.
    let written = |writer: Option<RadixPartitionWriter>| {
        let readers = writer.expect("the drain spilled").finish(&stats).unwrap();
        readers
            .iter()
            .flatten()
            .fold((0, 0), |(rows, blocks), run| {
                let of_run: usize = aggregate_spill_blocks(run, 0, &ctx)
                    .map(|block| block.unwrap().batch.num_rows())
                    .sum();
                (rows + of_run, blocks + run.block_count())
            })
    };
    let partitions = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());

    // 40,000 groups need more to convert than their dropped index frees.
    for free in [0, 64 * 1024, 512 * 1024] {
        let sink = HashAggregateSink::new(
            vec![VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            }],
            vec![DataType::Int64],
            vec![VecAggSpec {
                kind: AggKind::CountStar,
                args: Vec::new(),
                filter: None,
                distinct: false,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            }],
            Arc::clone(&output),
            Arc::new(SpoolBuffer::new()),
        );
        let mut local = sink.init_local(&ctx).unwrap();
        for from in (0..40_000).step_by(4_000) {
            sink.consume(keys(from, 4_000), &mut local, &ctx).unwrap();
        }
        assert!(sink.partitioner.lock().unwrap().is_none());
        let mut held = ctx.reserve_memory("test_competitor");
        held.try_grow(held.available_bytes() - free).unwrap();
        let table = std::mem::replace(
            &mut local.table,
            HashAggTable::new(&sink.group_types, &sink.aggs),
        );
        let memory = std::mem::replace(&mut local.reservation, ctx.reserve_memory("empty"));
        // Another worker takes whatever the drain gives back.
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(AtomicOrdering::Acquire) {
                    let returned = held.available_bytes().saturating_sub(free);
                    let _ = held.try_grow(returned);
                    std::thread::yield_now();
                }
            });
            let spilled = sink.spill_table_to_partitioner(table, memory, &ctx);
            done.store(true, AtomicOrdering::Release);
            spilled.unwrap();
        });
        drop(held);
        let writer = sink.partitioner.lock().unwrap().take();
        let (rows, blocks) = written(writer);
        assert_eq!(rows, 40_000);
        assert!(
            blocks <= partitions * 8,
            "{blocks} blocks with {free} bytes free"
        );
    }

    let sink = DistinctSink::new(Arc::clone(&schema), Arc::new(SpoolBuffer::new()));
    let mut local = sink.init_local(&ctx).unwrap();
    for from in (0..20_000).step_by(4_000) {
        sink.consume(keys(from, 4_000), &mut local, &ctx).unwrap();
    }
    assert!(sink.partitioner.lock().unwrap().is_none());
    let mut held = ctx.reserve_memory("test_competitor");
    held.try_grow(held.available_bytes() - 1024 * 1024).unwrap();
    assert!(ctx.memory_manager().should_spill());
    sink.drain_local(&mut local, &ctx).unwrap();
    drop((held, local));
    let writer = sink.partitioner.lock().unwrap().take();
    let (rows, blocks) = written(writer);
    assert_eq!(rows, 20_000);
    assert!(blocks <= partitions * 4, "{blocks} DISTINCT blocks");
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
}

#[test]
fn distinct_spill_keeps_replayed_output_on_disk() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[("key", DataType::Int64, false)]);
    for (weight, expected) in [(2_i64, vec![vec![Value::Int64(8)]]), (0, vec![])] {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![7, 7, 8]))],
        )
        .unwrap();
        let batch = ExecBatch::with_weights(batch, Int64Array::from(vec![1, -1, weight])).unwrap();
        let mut writer = test_aggregate_spill_writer(&schema, true, &ctx);
        writer.push_partition_batch(0, batch, &stats).unwrap();
        let output = Arc::new(SpoolBuffer::new());
        let sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&output));
        *sink.partitioner.lock().unwrap() = Some(writer);
        sink.spilled.store(true, AtomicOrdering::Release);

        sink.finalize(&ctx).unwrap();
        assert_eq!(output.is_spilled(), !expected.is_empty());
        let source = SpoolSource::new(output);
        let mut local = source.init_local(&ctx).unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
            assert!(batch.weights.is_none());
            batch.append_rows(&mut rows).unwrap();
        }
        assert_eq!(rows, expected);
    }
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

fn assert_aggregate_spill_copy_cancels(cancel_before_read: bool) {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let spill = ctx.spill_manager();
    let mut blocks_read = 0;
    let mut bytes_after_first_copy = 0;
    let copy = || -> Result<()> {
        // A one-byte staging cap flushes each batch before the write returns.
        let mut source = RadixPartitionWriter::new(
            Arc::clone(&schema),
            false,
            2,
            ctx.query_id(),
            Arc::clone(spill),
            ctx.reserve_memory("test_aggregate_spill_source"),
            1,
        );
        for value in 0i64..3 {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![value]))],
            )?;
            source.push_partition_batch(0, ExecBatch::new(batch), &stats)?;
        }
        let reader = source.finish(&stats)?.into_iter().flatten().next().unwrap();
        let _ = &reader;
        assert_eq!(reader.block_count(), 3);
        assert_eq!(spill.active_file_count(), 1);

        let mut dest = RadixPartitionWriter::new(
            schema,
            false,
            2,
            ctx.query_id(),
            Arc::clone(spill),
            ctx.reserve_memory("test_aggregate_spill_destination"),
            1,
        );
        for block in aggregate_spill_blocks(&reader, 1, &ctx) {
            let batch = block?;
            blocks_read += 1;
            if blocks_read == 2 && !cancel_before_read {
                ctx.cancel();
            }
            write_aggregate_spill_batch(&mut dest, &batch.batch, &[0], &ctx)?;
            if blocks_read == 1 {
                bytes_after_first_copy = spill.total_bytes_spilled();
                assert_eq!(spill.active_file_count(), 2);
                assert!(ctx.memory_manager().used_bytes() > 0);
                if cancel_before_read {
                    ctx.cancel();
                }
            }
        }
        Ok(())
    };
    assert!(matches!(copy(), Err(Error::Cancelled)));
    assert_eq!(blocks_read, if cancel_before_read { 1 } else { 2 });
    assert_eq!(spill.total_bytes_spilled(), bytes_after_first_copy);
    assert_eq!(spill.active_file_count(), 0);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
}

#[test]
fn aggregate_spill_copy_checks_cancellation_before_next_read() {
    assert_aggregate_spill_copy_cancels(true);
}

#[test]
fn aggregate_spill_copy_checks_cancellation_before_next_write() {
    assert_aggregate_spill_copy_cancels(false);
}

#[test]
fn aggregate_spill_partition_ids_match_canonical_keys_across_row_chunks() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[
        ("group", DataType::VarBytes, true),
        ("value", DataType::Int64, false),
    ]);
    let rows = AGG_SPILL_CANCEL_ROWS + 3;
    let mut bytes = BinaryViewBuilder::with_capacity(rows + 1);
    for i in 0..=rows {
        if i % 3 == 0 {
            bytes.append_null();
        } else {
            bytes.append_value(i.to_le_bytes());
        }
    }
    let values = Int64Array::from_iter_values(0..=rows as i64);
    let batch = RecordBatch::try_new(schema, vec![Arc::new(bytes.finish()), Arc::new(values)])
        .unwrap()
        .slice(1, rows);
    let hasher = PartitionHasher::from_seed(23);
    let num_partitions = 16;
    for columns in [&[0][..], &[0, 1][..]] {
        let keys = encode_row_key_columns(&batch.project(columns).unwrap()).unwrap();
        let expected: Vec<u16> = keys
            .iter()
            .map(|key| hasher.partition_of(key, num_partitions) as u16)
            .collect();
        let mut actual = Vec::new();
        aggregate_replay_chunks(&ExecBatch::new(batch.clone()), &ctx, |chunk| {
            let (keys, _workspace) =
                replay_row_keys(&chunk.batch, columns.len(), KeyKind::Bytes, &ctx)?;
            actual.extend((0..keys.len()).map(|row| {
                let KeyRef::Bytes(key) = keys.key(row) else {
                    panic!("generic keys are encoded")
                };
                hasher.partition_of(key, num_partitions) as u16
            }));
            Ok(())
        })
        .unwrap();
        assert_eq!(actual, expected);
    }
}

#[test]
fn hash_aggregate_parallel_groups_and_empty_ungrouped_and_overflow() {
    let in_schema = arrow_schema_from_types(&[
        ("g", DataType::VarChar, true),
        ("v", DataType::Int64, true),
        ("f", DataType::Float64, true),
    ]);
    let b1 = ExecBatch::new(
        rows_to_record_batch(
            &in_schema,
            &[
                vec![
                    Value::VarChar("a".into()),
                    Value::Int64(10),
                    Value::Float64(-0.0),
                ],
                vec![
                    Value::VarChar("a".into()),
                    Value::Int64(20),
                    Value::Float64(0.0),
                ],
                vec![Value::Null, Value::Int64(5), Value::Null],
            ],
        )
        .unwrap(),
    );
    let b2 = ExecBatch::new(
        rows_to_record_batch(
            &in_schema,
            &[
                vec![
                    Value::VarChar("a".into()),
                    Value::Int64(10),
                    Value::Float64(1.5),
                ],
                vec![Value::Null, Value::Null, Value::Float64(2.5)],
            ],
        )
        .unwrap(),
    );

    let out_schema = arrow_schema_from_types(&[
        ("g", DataType::VarChar, true),
        ("cnt_star", DataType::Int64, false),
        ("cnt_v", DataType::Int64, false),
        ("cnt_dist_v", DataType::Int64, false),
        ("sum_v", DataType::Int64, true),
        ("avg_v", DataType::Float64, true),
        ("min_f", DataType::Float64, true),
        ("max_f", DataType::Float64, true),
    ]);
    let col_g = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "g".into(),
        data_type: DataType::VarChar,
    });
    let col_v = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 1,
        name: "v".into(),
        data_type: DataType::Int64,
    });
    let col_f = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 2,
        name: "f".into(),
        data_type: DataType::Float64,
    });
    let specs = vec![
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
            kind: AggKind::Count,
            args: vec![col_v.clone()],
            filter: None,
            distinct: false,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Count,
            args: vec![col_v.clone()],
            filter: None,
            distinct: true,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Sum,
            args: vec![col_v.clone()],
            filter: None,
            distinct: false,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Avg,
            args: vec![col_v],
            filter: None,
            distinct: false,
            output_type: DataType::Float64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Min,
            args: vec![col_f.clone()],
            filter: None,
            distinct: false,
            output_type: DataType::Float64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Max,
            args: vec![col_f],
            filter: None,
            distinct: false,
            output_type: DataType::Float64,
            key_type: None,
            order_by: Vec::new(),
        },
    ];

    let out_spool = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "agg",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b1, b2])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
            vec![col_g],
            vec![DataType::VarChar],
            specs,
            out_schema,
            Arc::clone(&out_spool),
        )),
    );
    let cfg = ExecutionConfig {
        worker_threads: 4,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&p, &ctx).unwrap();

    let mut rows = Vec::new();
    for b in out_spool.batches() {
        b.append_rows(&mut rows).unwrap();
    }
    rows.sort_by_key(|r| OrdValue(r[0].clone()));
    assert_eq!(rows.len(), 2);
    // OrdValue orders Value::Null before Value::VarChar("a")
    // Group NULL: cnt*=2, cnt_v=1, cnt_dist=1, sum=5, avg=5.0, min_f=2.5, max_f=2.5
    assert_eq!(rows[0][0], Value::Null);
    assert_eq!(rows[0][1], Value::Int64(2));
    assert_eq!(rows[0][2], Value::Int64(1));
    assert_eq!(rows[0][3], Value::Int64(1));
    assert_eq!(rows[0][4], Value::Int64(5));
    assert_eq!(rows[0][5], Value::Float64(5.0));
    assert_eq!(rows[0][6], Value::Float64(2.5));
    assert_eq!(rows[0][7], Value::Float64(2.5));
    // Group "a": cnt*=3, cnt_v=3, cnt_dist=2, sum=40, avg=40/3, min_f=-0.0, max_f=1.5
    assert_eq!(rows[1][0], Value::VarChar("a".into()));
    assert_eq!(rows[1][1], Value::Int64(3));
    assert_eq!(rows[1][2], Value::Int64(3));
    assert_eq!(rows[1][3], Value::Int64(2));
    assert_eq!(rows[1][4], Value::Int64(40));
    assert_eq!(rows[1][5], Value::Float64(40.0 / 3.0));
    assert!(matches!(rows[1][6], Value::Float64(f) if f.to_bits() == (-0.0f64).to_bits()));
    assert_eq!(rows[1][7], Value::Float64(1.5));

    // Checked SUM(INT64) overflow during combine across parallel workers
    let ovf_schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let ovf_b1 =
        ExecBatch::new(rows_to_record_batch(&ovf_schema, &[vec![Value::Int64(i64::MAX)]]).unwrap());
    let ovf_b2 =
        ExecBatch::new(rows_to_record_batch(&ovf_schema, &[vec![Value::Int64(1)]]).unwrap());
    let ovf_out = Arc::new(SpoolBuffer::new());
    let p_ovf = Pipeline::new(
        "ovf_agg",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![ovf_b1, ovf_b2])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
            vec![],
            vec![],
            vec![VecAggSpec {
                kind: AggKind::Sum,
                args: vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
                    index: 0,
                    name: "v".into(),
                    data_type: DataType::Int64,
                })],
                filter: None,
                distinct: false,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            }],
            ovf_schema,
            ovf_out,
        )),
    );
    assert!(matches!(
        execute_pipeline(&p_ovf, &ctx),
        Err(Error::SqlExec(_))
    ));

    // Empty ungrouped aggregate emits 1 row: COUNT(*)=0, SUM=NULL
    let empty_out_schema = arrow_schema_from_types(&[
        ("cnt", DataType::Int64, false),
        ("s", DataType::Int64, true),
    ]);
    let empty_spool = Arc::new(SpoolBuffer::new());
    let p_empty = Pipeline::new(
        "empty_agg",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
            vec![],
            vec![],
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
                    args: vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
                        index: 1,
                        name: "v".into(),
                        data_type: DataType::Int64,
                    })],
                    filter: None,
                    distinct: false,
                    output_type: DataType::Int64,
                    key_type: None,
                    order_by: Vec::new(),
                },
            ],
            empty_out_schema,
            Arc::clone(&empty_spool),
        )),
    );
    execute_pipeline(&p_empty, &ctx).unwrap();
    let mut empty_rows = Vec::new();
    for b in empty_spool.batches() {
        b.append_rows(&mut empty_rows).unwrap();
    }
    assert_eq!(empty_rows, vec![vec![Value::Int64(0), Value::Null]]);
}

#[test]
fn unified_zset_distinct_handles_select_distinct_and_except() {
    let schema = arrow_schema_from_types(&[("x", DataType::Int64, true)]);
    let a = ExecBatch::new(
        rows_to_record_batch(
            &schema,
            &[
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)],
                vec![Value::Null],
            ],
        )
        .unwrap(),
    );
    let b_neg = ExecBatch::new(
        rows_to_record_batch(
            &schema,
            &[
                vec![Value::Int64(2)],
                vec![Value::Int64(99)],
                vec![Value::Null],
            ],
        )
        .unwrap(),
    );

    let cfg = ExecutionConfig {
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    // Negate B via NegateOp, then combine A (+1) and -B (-1) into DistinctSink!
    let neg_spool = Arc::new(SpoolBuffer::new());
    let p_neg = Pipeline::new(
        "neg",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b_neg])),
        vec![crate::exec::pipeline::BoxedOp::new(NegateOp)],
        crate::exec::pipeline::BoxedSink::new(crate::exec::pipeline::spool::CteSpoolSink::new(
            Arc::clone(&neg_spool),
        )),
    );
    execute_pipeline(&p_neg, &ctx).unwrap();
    let mut combined_inputs = vec![a];
    combined_inputs.extend_from_slice(neg_spool.batches());

    let out_spool = Arc::new(SpoolBuffer::new());
    let p_dist = Pipeline::new(
        "except_distinct",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(combined_inputs)),
        vec![],
        crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
            Arc::clone(&schema),
            Arc::clone(&out_spool),
        )),
    );
    execute_pipeline(&p_dist, &ctx).unwrap();

    let mut rows = Vec::new();
    for b in out_spool.batches() {
        assert!(b.weights.is_none());
        b.append_rows(&mut rows).unwrap();
    }
    assert_eq!(rows, vec![vec![Value::Int64(1)], vec![Value::Int64(3)]]);
}

#[test]
fn encode_columnar_sort_key_rejects_dynamic_values() {
    let dyn_cv = ColumnarValue::Dynamic(vec![Value::Int64(-100), Value::UInt64(5)]);
    let mut row_keys = vec![Vec::new(); 2];
    assert!(matches!(
        encode_columnar_sort_key(&dyn_cv, true, false, &mut row_keys),
        Err(Error::Unsupported(_))
    ));
}

#[test]
fn sum_i64_is_order_independent_across_parallel_morsels_and_detects_true_overflow() {
    let in_schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let out_schema = arrow_schema_from_types(&[("s", DataType::Int64, true)]);
    let col_v = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "v".into(),
        data_type: DataType::Int64,
    });

    let cases: [([i64; 3], i64); 2] = [
        ([i64::MAX, 1, -10], i64::MAX - 9),
        ([i64::MIN + 5, -10, 30], i64::MIN + 25),
    ];
    let perms = [
        [0usize, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];

    for (vals, expected) in cases {
        for perm in perms {
            let batches: Vec<ExecBatch> = perm
                .iter()
                .map(|&idx| {
                    ExecBatch::new(
                        rows_to_record_batch(&in_schema, &[vec![Value::Int64(vals[idx])]]).unwrap(),
                    )
                })
                .collect();
            for workers in [1usize, 4] {
                let out_spool = Arc::new(SpoolBuffer::new());
                let p = Pipeline::new(
                    "sum_i64_det",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                        batches.clone(),
                    )),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                        vec![],
                        vec![],
                        vec![VecAggSpec {
                            kind: AggKind::Sum,
                            args: vec![col_v.clone()],
                            filter: None,
                            distinct: false,
                            output_type: DataType::Int64,
                            key_type: None,
                            order_by: Vec::new(),
                        }],
                        Arc::clone(&out_schema),
                        Arc::clone(&out_spool),
                    )),
                );
                let cfg = ExecutionConfig {
                    worker_threads: workers,
                    ..ExecutionConfig::default()
                };
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                execute_pipeline(&p, &ctx).unwrap();
                let mut rows = Vec::new();
                for b in out_spool.batches() {
                    b.append_rows(&mut rows).unwrap();
                }
                assert_eq!(rows, vec![vec![Value::Int64(expected)]]);
            }
        }
    }

    // True overflows must still fail cleanly with SqlExec regardless of worker count.
    for ovf_vals in [[i64::MAX, i64::MAX, -1], [i64::MIN, i64::MIN, 1]] {
        let batches: Vec<ExecBatch> = ovf_vals
            .iter()
            .map(|&v| {
                ExecBatch::new(rows_to_record_batch(&in_schema, &[vec![Value::Int64(v)]]).unwrap())
            })
            .collect();
        for workers in [1usize, 4] {
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "sum_i64_true_ovf",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches.clone())),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![],
                    vec![],
                    vec![VecAggSpec {
                        kind: AggKind::Sum,
                        args: vec![col_v.clone()],
                        filter: None,
                        distinct: false,
                        output_type: DataType::Int64,
                        key_type: None,
                        order_by: Vec::new(),
                    }],
                    Arc::clone(&out_schema),
                    out_spool,
                )),
            );
            let cfg = ExecutionConfig {
                worker_threads: workers,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::SqlExec(_))));
        }
    }
}

#[test]
fn hash_aggregate_and_distinct_sinks_respect_cancellation() {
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

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let live_flag = AtomicBool::new(false);
    let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
    let cancel_flag = AtomicBool::new(true);
    let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

    let in_schema =
        arrow_schema_from_types(&[("g", DataType::Int64, false), ("v", DataType::Int64, false)]);
    let batch = ExecBatch::new(
        rows_to_record_batch(
            &in_schema,
            &[
                vec![Value::Int64(1), Value::Int64(10)],
                vec![Value::Int64(2), Value::Int64(20)],
            ],
        )
        .unwrap(),
    );
    let col_g = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "g".into(),
        data_type: DataType::Int64,
    });
    let col_v = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 1,
        name: "v".into(),
        data_type: DataType::Int64,
    });

    // 1. Ungrouped HashAggregateSink: cancelled combine/finalize must NOT emit synthetic [0, NULL]
    {
        let out_schema = arrow_schema_from_types(&[
            ("cnt", DataType::Int64, false),
            ("s", DataType::Int64, true),
        ]);
        let specs = vec![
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
                args: vec![col_v.clone()],
                filter: None,
                distinct: false,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            },
        ];
        let out_spool = Arc::new(SpoolBuffer::new());
        let sink = HashAggregateSink::new(
            vec![],
            vec![],
            specs.clone(),
            Arc::clone(&out_schema),
            Arc::clone(&out_spool),
        );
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
        assert_eq!(sink.global.lock().unwrap().0.num_groups, 0);
        // Finalizing on empty global with cancelled=true must NOT fabricate [0, NULL].
        assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
        assert!(out_spool.batches().is_empty());

        // Mid-run cancellation through execute_pipeline on ungrouped aggregate
        let mid_spool = Arc::new(SpoolBuffer::new());
        let mid_flag = AtomicBool::new(false);
        let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
        let p = Pipeline::new(
            "ungrouped_mid_cancel",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                batch.clone(),
                batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                fired: AtomicBool::new(false),
            })],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![],
                vec![],
                specs,
                out_schema,
                Arc::clone(&mid_spool),
            )),
        );
        assert!(matches!(
            execute_pipeline(&p, &mid_ctx),
            Err(Error::Cancelled)
        ));
        assert!(mid_spool.batches().is_empty());
    }

    // 2. Grouped HashAggregateSink direct combine/finalize + mid-run cancellation
    {
        let out_schema = arrow_schema_from_types(&[
            ("g", DataType::Int64, false),
            ("cnt", DataType::Int64, false),
        ]);
        let specs = vec![VecAggSpec {
            kind: AggKind::CountStar,
            args: Vec::new(),
            filter: None,
            distinct: false,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        }];
        let out_spool = Arc::new(SpoolBuffer::new());
        let sink = HashAggregateSink::new(
            vec![col_g.clone()],
            vec![DataType::Int64],
            specs.clone(),
            Arc::clone(&out_schema),
            Arc::clone(&out_spool),
        );
        let mut local = sink.init_local(&live_ctx).unwrap();
        sink.consume(batch.clone(), &mut local, &live_ctx).unwrap();
        sink.combine(local, &live_ctx).unwrap();
        assert_eq!(sink.global.lock().unwrap().0.num_groups, 2);

        let mut local2 = sink.init_local(&live_ctx).unwrap();
        sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
        assert!(matches!(
            sink.combine(local2, &cancel_ctx),
            Err(Error::Cancelled)
        ));
        assert_eq!(sink.global.lock().unwrap().0.num_groups, 0);

        let mut local3 = sink.init_local(&live_ctx).unwrap();
        sink.consume(batch.clone(), &mut local3, &live_ctx).unwrap();
        sink.combine(local3, &live_ctx).unwrap();
        assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
        assert_eq!(sink.global.lock().unwrap().0.num_groups, 0);
        assert!(out_spool.batches().is_empty());

        let mid_spool = Arc::new(SpoolBuffer::new());
        let mid_flag = AtomicBool::new(false);
        let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
        let p = Pipeline::new(
            "grouped_mid_cancel",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                batch.clone(),
                batch,
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                fired: AtomicBool::new(false),
            })],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![col_g],
                vec![DataType::Int64],
                specs,
                out_schema,
                Arc::clone(&mid_spool),
            )),
        );
        assert!(matches!(
            execute_pipeline(&p, &mid_ctx),
            Err(Error::Cancelled)
        ));
        assert!(mid_spool.batches().is_empty());
    }

    // 3. DistinctSink with EXCEPT positive/negative batches: cancelled combine/finalize/mid-run
    //    must NOT emit uncancelled positive rows.
    {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let pos = ExecBatch::new(
            rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]]).unwrap(),
        );
        let neg = ExecBatch::with_weights(
            rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]]).unwrap(),
            Int64Array::from(vec![-1i64, -1]),
        )
        .unwrap();

        let out_spool = Arc::new(SpoolBuffer::new());
        let sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&out_spool));

        let mut local = sink.init_local(&live_ctx).unwrap();
        assert!(matches!(
            sink.consume(pos.clone(), &mut local, &cancel_ctx),
            Err(Error::Cancelled)
        ));
        sink.consume(pos.clone(), &mut local, &live_ctx).unwrap();
        sink.combine(local, &live_ctx).unwrap();

        // Negative batch arrives while cancelled: combine must clear global and error.
        let mut local_neg = sink.init_local(&live_ctx).unwrap();
        sink.consume(neg.clone(), &mut local_neg, &live_ctx)
            .unwrap();
        assert!(matches!(
            sink.combine(local_neg, &cancel_ctx),
            Err(Error::Cancelled)
        ));
        assert!(sink.global.lock().unwrap().index.is_empty());

        // Positive batch combined, then cancelled before finalize: must NOT emit partial rows.
        let mut local_pos = sink.init_local(&live_ctx).unwrap();
        sink.consume(pos.clone(), &mut local_pos, &live_ctx)
            .unwrap();
        sink.combine(local_pos, &live_ctx).unwrap();
        assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
        assert!(sink.global.lock().unwrap().index.is_empty());
        assert!(out_spool.batches().is_empty());

        // Mid-run cancellation via execute_pipeline between positive and negative EXCEPT batches
        let mid_spool = Arc::new(SpoolBuffer::new());
        let mid_flag = AtomicBool::new(false);
        let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
        let p = Pipeline::new(
            "distinct_except_mid_cancel",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![pos, neg])),
            vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                fired: AtomicBool::new(false),
            })],
            crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                schema,
                Arc::clone(&mid_spool),
            )),
        );
        assert!(matches!(
            execute_pipeline(&p, &mid_ctx),
            Err(Error::Cancelled)
        ));
        assert!(mid_spool.batches().is_empty());
    }
}

#[test]
fn hash_aggregate_rejects_weighted_zset_batches() {
    let in_schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let out_schema = arrow_schema_from_types(&[("cnt", DataType::Int64, false)]);
    let specs = vec![VecAggSpec {
        kind: AggKind::CountStar,
        args: Vec::new(),
        filter: None,
        distinct: false,
        output_type: DataType::Int64,
        key_type: None,
        order_by: Vec::new(),
    }];
    let weighted = ExecBatch::with_weights(
        rows_to_record_batch(&in_schema, &[vec![Value::Int64(1)]]).unwrap(),
        Int64Array::from(vec![-1i64]),
    )
    .unwrap();
    let empty_weighted = ExecBatch::with_weights(
        RecordBatch::new_empty(Arc::clone(&in_schema)),
        Int64Array::from(Vec::<i64>::new()),
    )
    .unwrap();

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    for batch in [weighted, empty_weighted] {
        let out_spool = Arc::new(SpoolBuffer::new());
        let sink = HashAggregateSink::new(
            vec![],
            vec![],
            specs.clone(),
            Arc::clone(&out_schema),
            Arc::clone(&out_spool),
        );
        let mut local = sink.init_local(&ctx).unwrap();
        assert!(matches!(
            sink.consume(batch, &mut local, &ctx),
            Err(Error::Unsupported(_))
        ));
    }
}

#[test]
fn distinct_sink_i128_weights_avoid_spurious_intermediate_overflow() {
    let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
    let perms3 = [
        [0usize, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];

    // Case 1: [i64::MAX, 1, -1] => net weight i64::MAX > 0 (survives regardless of ordering/workers)
    // Case 2: [i64::MIN, -1, 1] => net weight i64::MIN < 0 (eliminated regardless of ordering/workers)
    for (weights, expected_survives) in [([i64::MAX, 1, -1], true), ([i64::MIN, -1, 1], false)] {
        for perm in perms3 {
            let ordered: Vec<i64> = perm.iter().map(|&i| weights[i]).collect();
            let multi_batches: Vec<ExecBatch> = ordered
                .iter()
                .map(|&w| {
                    ExecBatch::with_weights(
                        rows_to_record_batch(&schema, &[vec![Value::Int64(42)]]).unwrap(),
                        Int64Array::from(vec![w]),
                    )
                    .unwrap()
                })
                .collect();
            let single_batch = ExecBatch::with_weights(
                rows_to_record_batch(
                    &schema,
                    &[
                        vec![Value::Int64(42)],
                        vec![Value::Int64(42)],
                        vec![Value::Int64(42)],
                    ],
                )
                .unwrap(),
                Int64Array::from(ordered),
            )
            .unwrap();

            for batches in [multi_batches, vec![single_batch]] {
                for workers in [1usize, 4] {
                    let out_spool = Arc::new(SpoolBuffer::new());
                    let p = Pipeline::new(
                        "distinct_i128",
                        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                            batches.clone(),
                        )),
                        vec![],
                        crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                            Arc::clone(&schema),
                            Arc::clone(&out_spool),
                        )),
                    );
                    let cfg = ExecutionConfig {
                        worker_threads: workers,
                        ..ExecutionConfig::default()
                    };
                    let stats = AtomicExecutionStats::default();
                    let cancelled = AtomicBool::new(false);
                    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                    execute_pipeline(&p, &ctx).unwrap();

                    let mut rows = Vec::new();
                    for b in out_spool.batches() {
                        assert!(b.weights.is_none());
                        b.append_rows(&mut rows).unwrap();
                    }
                    if expected_survives {
                        assert_eq!(rows, vec![vec![Value::Int64(42)]]);
                    } else {
                        assert!(rows.is_empty());
                    }
                }
            }
        }
    }

    // Case 3: [i64::MAX, 1, -i64::MAX, -1] => net weight 0 (eliminated without overflow)
    for ordered in [
        vec![i64::MAX, 1, -i64::MAX, -1],
        vec![1, i64::MAX, -1, -i64::MAX],
        vec![-1, -i64::MAX, i64::MAX, 1],
    ] {
        let batches: Vec<ExecBatch> = ordered
            .iter()
            .map(|&w| {
                ExecBatch::with_weights(
                    rows_to_record_batch(&schema, &[vec![Value::Int64(7)]]).unwrap(),
                    Int64Array::from(vec![w]),
                )
                .unwrap()
            })
            .collect();
        for workers in [1usize, 4] {
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "distinct_i128_zero",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches.clone())),
                vec![],
                crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                    Arc::clone(&schema),
                    Arc::clone(&out_spool),
                )),
            );
            let cfg = ExecutionConfig {
                worker_threads: workers,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipeline(&p, &ctx).unwrap();
            assert!(out_spool.batches().is_empty());
        }
    }
}

#[test]
fn distinct_sink_compacts_sparse_byte_view_buffers_for_distinct_and_except() {
    fn retained_string_view_bytes(batches: &[ExecBatch]) -> usize {
        batches
            .iter()
            .map(|b| {
                let arr = b
                    .batch
                    .column(0)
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

    let schema = arrow_schema_from_types(&[("s", DataType::VarChar, false)]);

    // 1. SELECT DISTINCT: 100 batches x 512 rows of 256-byte Utf8View strings,
    //    only 2 distinct keys (~13 MiB input payload -> <= 8 KiB retained).
    let key0 = format!("key0_{:a<251}", "");
    let key1 = format!("key1_{:b<251}", "");
    assert_eq!(key0.len(), 256);
    assert_eq!(key1.len(), 256);

    let mut distinct_batches = Vec::with_capacity(100);
    for _ in 0..100 {
        let mut builder = StringViewBuilder::with_capacity(512);
        for r in 0..512 {
            builder.append_value(if r % 2 == 0 { &key0 } else { &key1 });
        }
        let rb =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(builder.finish())]).unwrap();
        distinct_batches.push(ExecBatch::new(rb));
    }
    assert!(retained_string_view_bytes(&distinct_batches[..1]) >= 512 * 256);

    for workers in [1usize, 4] {
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "distinct_compact_utf8view",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                distinct_batches.clone(),
            )),
            vec![],
            crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                Arc::clone(&schema),
                Arc::clone(&out_spool),
            )),
        );
        let cfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let retained = retained_string_view_bytes(out_spool.batches());
        assert!(
            retained <= 8 * 1024,
            "expected compacted Utf8View buffers <= 8 KiB, got {retained} bytes (workers={workers})"
        );

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows.sort_by_key(|r| OrdValue(r[0].clone()));
        assert_eq!(
            rows,
            vec![
                vec![Value::VarChar(key0.clone())],
                vec![Value::VarChar(key1.clone())],
            ]
        );
    }

    // 2. EXCEPT: 512 distinct 256-byte rows reduced to 2 surviving rows via negative batches.
    let all_strings: Vec<String> = (0..512)
        .map(|i| format!("row_{i:04}_{:x<247}", ""))
        .collect();
    assert!(all_strings.iter().all(|s| s.len() == 256));

    let mut pos_builder = StringViewBuilder::with_capacity(512);
    for s in &all_strings {
        pos_builder.append_value(s);
    }
    let pos_batch = ExecBatch::new(
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(pos_builder.finish())]).unwrap(),
    );
    assert!(retained_string_view_bytes(std::slice::from_ref(&pos_batch)) >= 512 * 256);

    let mut neg_builder = StringViewBuilder::with_capacity(510);
    for s in &all_strings[2..] {
        neg_builder.append_value(s);
    }
    let neg_batch = ExecBatch::with_weights(
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(neg_builder.finish())]).unwrap(),
        Int64Array::from(vec![-1i64; 510]),
    )
    .unwrap();

    for workers in [1usize, 4] {
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "except_compact_utf8view",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                pos_batch.clone(),
                neg_batch.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                Arc::clone(&schema),
                Arc::clone(&out_spool),
            )),
        );
        let cfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let retained = retained_string_view_bytes(out_spool.batches());
        assert!(
            retained <= 8 * 1024,
            "expected EXCEPT compacted Utf8View buffers <= 8 KiB, got {retained} bytes (workers={workers})"
        );

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows.sort_by_key(|r| OrdValue(r[0].clone()));
        assert_eq!(
            rows,
            vec![
                vec![Value::VarChar(all_strings[0].clone())],
                vec![Value::VarChar(all_strings[1].clone())],
            ]
        );
    }
}

#[test]
fn finalize_releases_global_state_for_hash_aggregate_and_distinct_sinks() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    // 1. HashAggregateSink: multi-local combine (exercising DISTINCT key merge,
    //    ExtremeCol VarChar move, GroupKeyCol VarChar move) + finalize empties global.
    {
        let in_schema = arrow_schema_from_types(&[
            ("g", DataType::VarChar, false),
            ("s", DataType::VarChar, true),
            ("v", DataType::Int64, true),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("g", DataType::VarChar, false),
            ("cnt_dist", DataType::Int64, false),
            ("sum_v", DataType::Int64, true),
            ("avg_v", DataType::Float64, true),
            ("min_s", DataType::VarChar, true),
            ("max_s", DataType::VarChar, true),
        ]);
        let b1 = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::VarChar("g1".into()),
                        Value::VarChar("mid".into()),
                        Value::Int64(10),
                    ],
                    vec![
                        Value::VarChar("g1".into()),
                        Value::VarChar("top".into()),
                        Value::Int64(20),
                    ],
                ],
            )
            .unwrap(),
        );
        let b2 = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::VarChar("g1".into()),
                        Value::VarChar("aaa".into()),
                        Value::Int64(30),
                    ],
                    vec![
                        Value::VarChar("g2".into()),
                        Value::VarChar("zzz".into()),
                        Value::Int64(40),
                    ],
                ],
            )
            .unwrap(),
        );
        let col_g = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "g".into(),
            data_type: DataType::VarChar,
        });
        let col_s = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 1,
            name: "s".into(),
            data_type: DataType::VarChar,
        });
        let col_v = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 2,
            name: "v".into(),
            data_type: DataType::Int64,
        });
        let specs = vec![
            VecAggSpec {
                kind: AggKind::Count,
                args: vec![col_s.clone()],
                filter: None,
                distinct: true,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            },
            VecAggSpec {
                kind: AggKind::Sum,
                args: vec![col_v.clone()],
                filter: None,
                distinct: false,
                output_type: DataType::Int64,
                key_type: None,
                order_by: Vec::new(),
            },
            VecAggSpec {
                kind: AggKind::Avg,
                args: vec![col_v],
                filter: None,
                distinct: false,
                output_type: DataType::Float64,
                key_type: None,
                order_by: Vec::new(),
            },
            VecAggSpec {
                kind: AggKind::Min,
                args: vec![col_s.clone()],
                filter: None,
                distinct: false,
                output_type: DataType::VarChar,
                key_type: None,
                order_by: Vec::new(),
            },
            VecAggSpec {
                kind: AggKind::Max,
                args: vec![col_s],
                filter: None,
                distinct: false,
                output_type: DataType::VarChar,
                key_type: None,
                order_by: Vec::new(),
            },
        ];

        let out_spool = Arc::new(SpoolBuffer::new());
        let sink = HashAggregateSink::new(
            vec![col_g],
            vec![DataType::VarChar],
            specs,
            out_schema,
            Arc::clone(&out_spool),
        );
        let mut local1 = sink.init_local(&ctx).unwrap();
        sink.consume(b1, &mut local1, &ctx).unwrap();
        sink.combine(local1, &ctx).unwrap();

        let mut local2 = sink.init_local(&ctx).unwrap();
        sink.consume(b2, &mut local2, &ctx).unwrap();
        sink.combine(local2, &ctx).unwrap();

        assert_eq!(sink.global.lock().unwrap().0.num_groups, 2);

        sink.finalize(&ctx).unwrap();

        let global = sink.global.lock().unwrap();
        assert_eq!(global.0.num_groups, 0);
        assert!(global.0.index.is_empty());
        drop(global);

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows.sort_by_key(|r| OrdValue(r[0].clone()));
        assert_eq!(
            rows,
            vec![
                vec![
                    Value::VarChar("g1".into()),
                    Value::Int64(3),
                    Value::Int64(60),
                    Value::Float64(20.0),
                    Value::VarChar("aaa".into()),
                    Value::VarChar("top".into()),
                ],
                vec![
                    Value::VarChar("g2".into()),
                    Value::Int64(1),
                    Value::Int64(40),
                    Value::Float64(40.0),
                    Value::VarChar("zzz".into()),
                    Value::VarChar("zzz".into()),
                ],
            ]
        );
    }

    // 2. DistinctSink: combine + finalize empties map, order, kept_batches, stored_rows.
    {
        let schema = arrow_schema_from_types(&[("x", DataType::VarChar, false)]);
        let b1 = ExecBatch::new(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::VarChar("alpha".into())],
                    vec![Value::VarChar("beta".into())],
                ],
            )
            .unwrap(),
        );
        let b2 = ExecBatch::new(
            rows_to_record_batch(
                &schema,
                &[
                    vec![Value::VarChar("beta".into())],
                    vec![Value::VarChar("gamma".into())],
                ],
            )
            .unwrap(),
        );

        let out_spool = Arc::new(SpoolBuffer::new());
        let sink = DistinctSink::new(Arc::clone(&schema), Arc::clone(&out_spool));

        let mut local1 = sink.init_local(&ctx).unwrap();
        sink.consume(b1, &mut local1, &ctx).unwrap();
        sink.combine(local1, &ctx).unwrap();

        let mut local2 = sink.init_local(&ctx).unwrap();
        sink.consume(b2, &mut local2, &ctx).unwrap();
        sink.combine(local2, &ctx).unwrap();

        {
            let global = sink.global.lock().unwrap();
            assert_eq!(global.index.len(), 3);
            assert!(!global.kept_batches.is_empty());
        }

        sink.finalize(&ctx).unwrap();

        let global = sink.global.lock().unwrap();
        assert!(global.index.is_empty());
        assert!(global.weights.is_empty());
        assert!(global.kept_batches.is_empty());
        drop(global);

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(
            rows,
            vec![
                vec![Value::VarChar("alpha".into())],
                vec![Value::VarChar("beta".into())],
                vec![Value::VarChar("gamma".into())],
            ]
        );
    }
}

#[test]
fn sum_distinct_and_avg_distinct_single_and_parallel() {
    let in_schema = arrow_schema_from_types(&[
        ("g", DataType::VarChar, false),
        ("i", DataType::Int64, true),
        ("u", DataType::UInt64, true),
        ("f", DataType::Float64, true),
    ]);
    // Split duplicates across multiple morsels so parallel workers must deduplicate
    // both locally and across combine().
    let morsels = vec![
        ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::VarChar("a".into()),
                        Value::Int64(10),
                        Value::UInt64(5),
                        Value::Float64(1.5),
                    ],
                    vec![
                        Value::VarChar("b".into()),
                        Value::Null,
                        Value::Null,
                        Value::Null,
                    ],
                    vec![
                        Value::VarChar("c".into()),
                        Value::Int64(i64::MAX),
                        Value::UInt64(u64::MAX),
                        Value::Float64(1e16),
                    ],
                ],
            )
            .unwrap(),
        ),
        ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::VarChar("a".into()),
                        Value::Int64(10),
                        Value::UInt64(5),
                        Value::Float64(1.5),
                    ],
                    vec![
                        Value::VarChar("c".into()),
                        Value::Int64(i64::MAX),
                        Value::UInt64(u64::MAX),
                        Value::Float64(1.0),
                    ],
                ],
            )
            .unwrap(),
        ),
        ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::VarChar("a".into()),
                        Value::Int64(20),
                        Value::UInt64(15),
                        Value::Float64(2.5),
                    ],
                    vec![
                        Value::VarChar("b".into()),
                        Value::Null,
                        Value::Null,
                        Value::Null,
                    ],
                    vec![
                        Value::VarChar("c".into()),
                        Value::Int64(1),
                        Value::Null,
                        Value::Float64(1.0),
                    ],
                ],
            )
            .unwrap(),
        ),
        ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::VarChar("a".into()),
                        Value::Null,
                        Value::Null,
                        Value::Null,
                    ],
                    vec![
                        Value::VarChar("c".into()),
                        Value::Int64(-10),
                        Value::Null,
                        Value::Float64(-1e16),
                    ],
                ],
            )
            .unwrap(),
        ),
    ];

    let col_g = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "g".into(),
        data_type: DataType::VarChar,
    });
    let col_i = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 1,
        name: "i".into(),
        data_type: DataType::Int64,
    });
    let col_u = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 2,
        name: "u".into(),
        data_type: DataType::UInt64,
    });
    let col_f = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 3,
        name: "f".into(),
        data_type: DataType::Float64,
    });

    let grouped_out_schema = arrow_schema_from_types(&[
        ("g", DataType::VarChar, false),
        ("sum_i", DataType::Int64, true),
        ("sum_u", DataType::UInt64, true),
        ("sum_f", DataType::Float64, true),
        ("avg_i", DataType::Float64, true),
        ("avg_u", DataType::Float64, true),
        ("avg_f", DataType::Float64, true),
    ]);
    let distinct_specs = vec![
        VecAggSpec {
            kind: AggKind::Sum,
            args: vec![col_i.clone()],
            filter: None,
            distinct: true,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Sum,
            args: vec![col_u.clone()],
            filter: None,
            distinct: true,
            output_type: DataType::UInt64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Sum,
            args: vec![col_f.clone()],
            filter: None,
            distinct: true,
            output_type: DataType::Float64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Avg,
            args: vec![col_i.clone()],
            filter: None,
            distinct: true,
            output_type: DataType::Float64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Avg,
            args: vec![col_u.clone()],
            filter: None,
            distinct: true,
            output_type: DataType::Float64,
            key_type: None,
            order_by: Vec::new(),
        },
        VecAggSpec {
            kind: AggKind::Avg,
            args: vec![col_f.clone()],
            filter: None,
            distinct: true,
            output_type: DataType::Float64,
            key_type: None,
            order_by: Vec::new(),
        },
    ];

    let expected_c_sum_f = 1.0;
    let expected_c_avg_i = (i128::from(i64::MAX) - 9) as f64 / 3.0;
    let expected_c_avg_f = expected_c_sum_f / 3.0;

    for workers in [1usize, 4] {
        let cfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. Grouped SUM(DISTINCT) and AVG(DISTINCT)
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "grouped_sum_avg_distinct",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(morsels.clone())),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![col_g.clone()],
                vec![DataType::VarChar],
                distinct_specs.clone(),
                Arc::clone(&grouped_out_schema),
                Arc::clone(&out_spool),
            )),
        );
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows.sort_by_key(|r| OrdValue(r[0].clone()));
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0],
            vec![
                Value::VarChar("a".into()),
                Value::Int64(30),
                Value::UInt64(20),
                Value::Float64(4.0),
                Value::Float64(15.0),
                Value::Float64(10.0),
                Value::Float64(2.0),
            ]
        );
        assert_eq!(
            rows[1],
            vec![
                Value::VarChar("b".into()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ]
        );
        assert_eq!(
            rows[2],
            vec![
                Value::VarChar("c".into()),
                Value::Int64(i64::MAX - 9),
                Value::UInt64(u64::MAX),
                Value::Float64(expected_c_sum_f),
                Value::Float64(expected_c_avg_i),
                Value::Float64(u64::MAX as f64),
                Value::Float64(expected_c_avg_f),
            ]
        );

        // 2. Ungrouped SUM(DISTINCT) and AVG(DISTINCT) across multiple morsels
        let ungrouped_schema = arrow_schema_from_types(&[("v", DataType::Int64, true)]);
        let ungrouped_out_schema = arrow_schema_from_types(&[
            ("sum_v", DataType::Int64, true),
            ("avg_v", DataType::Float64, true),
        ]);
        let uv = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "v".into(),
            data_type: DataType::Int64,
        });
        let ungrouped_batches = vec![
            ExecBatch::new(
                rows_to_record_batch(&ungrouped_schema, &[vec![Value::Int64(10)]]).unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(
                    &ungrouped_schema,
                    &[vec![Value::Int64(10)], vec![Value::Null]],
                )
                .unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(&ungrouped_schema, &[vec![Value::Int64(20)]]).unwrap(),
            ),
        ];
        let ungrouped_spool = Arc::new(SpoolBuffer::new());
        let p_ungrouped = Pipeline::new(
            "ungrouped_sum_avg_distinct",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(ungrouped_batches)),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![],
                vec![],
                vec![
                    VecAggSpec {
                        kind: AggKind::Sum,
                        args: vec![uv.clone()],
                        filter: None,
                        distinct: true,
                        output_type: DataType::Int64,
                        key_type: None,
                        order_by: Vec::new(),
                    },
                    VecAggSpec {
                        kind: AggKind::Avg,
                        args: vec![uv.clone()],
                        filter: None,
                        distinct: true,
                        output_type: DataType::Float64,
                        key_type: None,
                        order_by: Vec::new(),
                    },
                ],
                Arc::clone(&ungrouped_out_schema),
                Arc::clone(&ungrouped_spool),
            )),
        );
        execute_pipeline(&p_ungrouped, &ctx).unwrap();
        let mut urows = Vec::new();
        for b in ungrouped_spool.batches() {
            b.append_rows(&mut urows).unwrap();
        }
        assert_eq!(urows, vec![vec![Value::Int64(30), Value::Float64(15.0)]]);

        // 3. Ungrouped empty input -> 1 row of NULLs
        let empty_spool = Arc::new(SpoolBuffer::new());
        let p_empty = Pipeline::new(
            "empty_sum_avg_distinct",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![],
                vec![],
                vec![
                    VecAggSpec {
                        kind: AggKind::Sum,
                        args: vec![uv.clone()],
                        filter: None,
                        distinct: true,
                        output_type: DataType::Int64,
                        key_type: None,
                        order_by: Vec::new(),
                    },
                    VecAggSpec {
                        kind: AggKind::Avg,
                        args: vec![uv.clone()],
                        filter: None,
                        distinct: true,
                        output_type: DataType::Float64,
                        key_type: None,
                        order_by: Vec::new(),
                    },
                ],
                Arc::clone(&ungrouped_out_schema),
                Arc::clone(&empty_spool),
            )),
        );
        execute_pipeline(&p_empty, &ctx).unwrap();
        let mut erows = Vec::new();
        for b in empty_spool.batches() {
            b.append_rows(&mut erows).unwrap();
        }
        assert_eq!(erows, vec![vec![Value::Null, Value::Null]]);

        // 4. True overflow on SUM(DISTINCT INT64) and SUM(DISTINCT UINT64)
        let ovf_i_batches = vec![
            ExecBatch::new(
                rows_to_record_batch(&ungrouped_schema, &[vec![Value::Int64(i64::MAX)]]).unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(
                    &ungrouped_schema,
                    &[vec![Value::Int64(i64::MAX)], vec![Value::Int64(1)]],
                )
                .unwrap(),
            ),
        ];
        let ovf_i_out = arrow_schema_from_types(&[("s", DataType::Int64, true)]);
        let p_ovf_i = Pipeline::new(
            "sum_distinct_i64_ovf",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(ovf_i_batches)),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![],
                vec![],
                vec![VecAggSpec {
                    kind: AggKind::Sum,
                    args: vec![uv.clone()],
                    filter: None,
                    distinct: true,
                    output_type: DataType::Int64,
                    key_type: None,
                    order_by: Vec::new(),
                }],
                ovf_i_out,
                Arc::new(SpoolBuffer::new()),
            )),
        );
        assert!(matches!(
            execute_pipeline(&p_ovf_i, &ctx),
            Err(Error::SqlExec(_))
        ));

        let ovf_u_schema = arrow_schema_from_types(&[("u", DataType::UInt64, true)]);
        let uu = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "u".into(),
            data_type: DataType::UInt64,
        });
        let ovf_u_batches = vec![
            ExecBatch::new(
                rows_to_record_batch(&ovf_u_schema, &[vec![Value::UInt64(u64::MAX)]]).unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(
                    &ovf_u_schema,
                    &[vec![Value::UInt64(u64::MAX)], vec![Value::UInt64(1)]],
                )
                .unwrap(),
            ),
        ];
        let p_ovf_u = Pipeline::new(
            "sum_distinct_u64_ovf",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(ovf_u_batches)),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![],
                vec![],
                vec![VecAggSpec {
                    kind: AggKind::Sum,
                    args: vec![uu],
                    filter: None,
                    distinct: true,
                    output_type: DataType::UInt64,
                    key_type: None,
                    order_by: Vec::new(),
                }],
                ovf_u_schema,
                Arc::new(SpoolBuffer::new()),
            )),
        );
        assert!(matches!(
            execute_pipeline(&p_ovf_u, &ctx),
            Err(Error::SqlExec(_))
        ));
    }
}

#[test]
fn hash_aggregate_sink_validates_config_invariants() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let in_schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
    let col_x = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "x".into(),
        data_type: DataType::Int64,
    });
    let batch = ExecBatch::new(rows_to_record_batch(&in_schema, &[vec![Value::Int64(1)]]).unwrap());

    let assert_invalid = |sink: HashAggregateSink| {
        assert!(matches!(
            sink.init_local(&ctx),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(sink.finalize(&ctx), Err(Error::InvalidSchema(_))));
        let empty_local = HashAggLocal {
            table: HashAggTable::new(&[], &[]),
            reservation: ctx.reserve_memory("test"),
            progress: None,
        };
        assert!(matches!(
            sink.combine(empty_local, &ctx),
            Err(Error::InvalidSchema(_))
        ));
        let p = Pipeline::new(
            "invalid_agg",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(sink),
        );
        assert!(matches!(
            execute_pipeline(&p, &ctx),
            Err(Error::InvalidSchema(_))
        ));
    };

    // 1. group_by.len() != group_types.len()
    assert_invalid(HashAggregateSink::new(
        vec![col_x.clone()],
        vec![],
        vec![],
        arrow_schema_from_types(&[("x", DataType::Int64, false)]),
        Arc::new(SpoolBuffer::new()),
    ));
    assert_invalid(HashAggregateSink::new(
        vec![],
        vec![DataType::Int64],
        vec![],
        arrow_schema_from_types(&[]),
        Arc::new(SpoolBuffer::new()),
    ));

    // 2. output_schema.fields().len() != group_by.len() + aggs.len()
    assert_invalid(HashAggregateSink::new(
        vec![col_x.clone()],
        vec![DataType::Int64],
        vec![VecAggSpec {
            kind: AggKind::CountStar,
            args: Vec::new(),
            filter: None,
            distinct: false,
            output_type: DataType::Int64,
            key_type: None,
            order_by: Vec::new(),
        }],
        arrow_schema_from_types(&[("x", DataType::Int64, false)]),
        Arc::new(SpoolBuffer::new()),
    ));

    // 3. Non-CountStar aggregate with arg: None
    for (kind, distinct, out_ty) in [
        (AggKind::Count, false, DataType::Int64),
        (AggKind::Count, true, DataType::Int64),
        (AggKind::Sum, false, DataType::Int64),
        (AggKind::Sum, true, DataType::Int64),
        (AggKind::Avg, false, DataType::Float64),
        (AggKind::Avg, true, DataType::Float64),
        (AggKind::Min, false, DataType::Int64),
        (AggKind::Max, false, DataType::Int64),
    ] {
        let spec = VecAggSpec {
            kind,
            args: Vec::new(),
            filter: None,
            distinct,
            output_type: out_ty,
            key_type: None,
            order_by: Vec::new(),
        };
        // Direct update_batch must also return Err(InvalidSchema), never panic.
        let mut acc = ColAggAcc::new(&spec);
        acc.push_empty_group();
        assert!(matches!(
            acc.update_batch(Vec::new(), &[], &[0], 1),
            Err(Error::InvalidSchema(_))
        ));
        assert_invalid(HashAggregateSink::new(
            vec![],
            vec![],
            vec![spec],
            arrow_schema_from_types(&[("a", out_ty, true)]),
            Arc::new(SpoolBuffer::new()),
        ));
    }

    // 4. Unsupported output_type for Sum, Avg, Count, CountStar
    for (kind, arg, bad_ty) in [
        (AggKind::Sum, Some(col_x.clone()), DataType::Int32),
        (AggKind::Sum, Some(col_x.clone()), DataType::Float32),
        (AggKind::Sum, Some(col_x.clone()), DataType::VarChar),
        (AggKind::Avg, Some(col_x.clone()), DataType::Int64),
        (AggKind::Avg, Some(col_x.clone()), DataType::Float32),
        (AggKind::Count, Some(col_x.clone()), DataType::Int32),
        (AggKind::CountStar, None, DataType::UInt64),
    ] {
        assert_invalid(HashAggregateSink::new(
            vec![],
            vec![],
            vec![VecAggSpec {
                kind,
                args: arg.into_iter().collect(),
                filter: None,
                distinct: false,
                output_type: bad_ty,
                key_type: None,
                order_by: Vec::new(),
            }],
            arrow_schema_from_types(&[("a", bad_ty, true)]),
            Arc::new(SpoolBuffer::new()),
        ));
    }
}

#[test]
fn min_max_all_9_data_types_with_total_cmp_floats_single_and_parallel() {
    let neg_nan_f32 = f32::from_bits(0xFFC0_0001);
    let neg_nan_f64 = f64::from_bits(0xFFF8_0000_0000_0001);

    let in_schema = arrow_schema_from_types(&[
        ("g", DataType::VarChar, false),
        ("c_bool", DataType::Bool, true),
        ("c_i32", DataType::Int32, true),
        ("c_i64", DataType::Int64, true),
        ("c_u64", DataType::UInt64, true),
        ("c_f32", DataType::Float32, true),
        ("c_f64", DataType::Float64, true),
        ("c_ts", DataType::Timestamp, true),
        ("c_vc", DataType::VarChar, true),
        ("c_vb", DataType::VarBytes, true),
    ]);

    // Spread rows across 4 morsels so parallel workers execute both local updates and merge_slot.
    let morsel_rows: Vec<Vec<Vec<Value>>> = vec![
        vec![
            vec![
                Value::VarChar("mix".into()),
                Value::Bool(true),
                Value::Int32(0),
                Value::Int64(0),
                Value::UInt64(42),
                Value::Float32(0.0),
                Value::Float64(0.0),
                Value::Timestamp(0),
                Value::VarChar("mid".into()),
                Value::VarBytes(b"m".to_vec()),
            ],
            vec![
                Value::VarChar("zeros".into()),
                Value::Bool(true),
                Value::Int32(1),
                Value::Int64(1),
                Value::UInt64(1),
                Value::Float32(0.0),
                Value::Float64(0.0),
                Value::Timestamp(1),
                Value::VarChar("a\0".into()),
                Value::VarBytes(b"\x00\xff".to_vec()),
            ],
        ],
        vec![
            vec![
                Value::VarChar("mix".into()),
                Value::Bool(false),
                Value::Int32(i32::MAX),
                Value::Int64(i64::MIN),
                Value::UInt64(u64::MAX),
                Value::Float32(f32::NAN),
                Value::Float64(neg_nan_f64),
                Value::Timestamp(i64::MAX),
                Value::VarChar("".into()),
                Value::VarBytes(b"\xff".to_vec()),
            ],
            vec![
                Value::VarChar("all_null".into()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ],
        vec![
            vec![
                Value::VarChar("mix".into()),
                Value::Null,
                Value::Int32(i32::MIN),
                Value::Int64(i64::MAX),
                Value::UInt64(0),
                Value::Float32(neg_nan_f32),
                Value::Float64(f64::NAN),
                Value::Timestamp(i64::MIN),
                Value::VarChar("zzz".into()),
                Value::VarBytes(b"".to_vec()),
            ],
            vec![
                Value::VarChar("zeros".into()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Float32(-0.0),
                Value::Float64(-0.0),
                Value::Null,
                Value::VarChar("a".into()),
                Value::VarBytes(b"\x00".to_vec()),
            ],
        ],
        vec![
            vec![
                Value::VarChar("mix".into()),
                Value::Bool(true),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Float32(-0.0),
                Value::Float64(-0.0),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
            vec![
                Value::VarChar("all_null".into()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ],
    ];
    let batches: Vec<ExecBatch> = morsel_rows
        .iter()
        .map(|rows| ExecBatch::new(rows_to_record_batch(&in_schema, rows).unwrap()))
        .collect();

    let all_types = [
        ("bool", DataType::Bool),
        ("i32", DataType::Int32),
        ("i64", DataType::Int64),
        ("u64", DataType::UInt64),
        ("f32", DataType::Float32),
        ("f64", DataType::Float64),
        ("ts", DataType::Timestamp),
        ("vc", DataType::VarChar),
        ("vb", DataType::VarBytes),
    ];

    let mut out_fields = vec![("g", DataType::VarChar, false)];
    let mut specs = Vec::with_capacity(all_types.len() * 2);
    for (i, &(label, dt)) in all_types.iter().enumerate() {
        let col_expr = VecExpr::Column {
            index: i + 1,
            name: format!("c_{label}"),
            data_type: dt,
        };
        out_fields.push((label, dt, true));
        out_fields.push((label, dt, true));
        specs.push(VecAggSpec {
            kind: AggKind::Min,
            args: vec![col_expr.clone()],
            filter: None,
            distinct: false,
            output_type: dt,
            key_type: None,
            order_by: Vec::new(),
        });
        specs.push(VecAggSpec {
            kind: AggKind::Max,
            args: vec![col_expr],
            filter: None,
            distinct: false,
            output_type: dt,
            key_type: None,
            order_by: Vec::new(),
        });
    }
    let out_schema = arrow_schema_from_types(&out_fields);
    let col_g = VecExpr::Column {
        index: 0,
        name: "g".into(),
        data_type: DataType::VarChar,
    };

    for workers in [1usize, 4] {
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "min_max_all_types",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches.clone())),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                vec![col_g.clone()],
                vec![DataType::VarChar],
                specs.clone(),
                Arc::clone(&out_schema),
                Arc::clone(&out_spool),
            )),
        );
        let cfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows.sort_by_key(|r| OrdValue(r[0].clone()));
        assert_eq!(rows.len(), 3);

        // Group 0: "all_null" -> all 18 MIN/MAX columns are NULL
        assert_eq!(rows[0][0], Value::VarChar("all_null".into()));
        for (idx, val) in rows[0][1..=18].iter().enumerate() {
            assert_eq!(*val, Value::Null, "all_null col {} (w={workers})", idx + 1);
        }

        // Group 1: "mix"
        let mix = &rows[1];
        assert_eq!(mix[0], Value::VarChar("mix".into()));
        assert_eq!(mix[1], Value::Bool(false));
        assert_eq!(mix[2], Value::Bool(true));
        assert_eq!(mix[3], Value::Int32(i32::MIN));
        assert_eq!(mix[4], Value::Int32(i32::MAX));
        assert_eq!(mix[5], Value::Int64(i64::MIN));
        assert_eq!(mix[6], Value::Int64(i64::MAX));
        assert_eq!(mix[7], Value::UInt64(0));
        assert_eq!(mix[8], Value::UInt64(u64::MAX));
        assert!(
            matches!(mix[9], Value::Float32(f) if f.to_bits() == neg_nan_f32.to_bits()),
            "expected min f32 = -NaN, got {:?}",
            mix[9]
        );
        assert!(
            matches!(mix[10], Value::Float32(f) if f.to_bits() == f32::NAN.to_bits()),
            "expected max f32 = +NaN, got {:?}",
            mix[10]
        );
        assert!(
            matches!(mix[11], Value::Float64(f) if f.to_bits() == neg_nan_f64.to_bits()),
            "expected min f64 = -NaN, got {:?}",
            mix[11]
        );
        assert!(
            matches!(mix[12], Value::Float64(f) if f.to_bits() == f64::NAN.to_bits()),
            "expected max f64 = +NaN, got {:?}",
            mix[12]
        );
        assert_eq!(mix[13], Value::Timestamp(i64::MIN));
        assert_eq!(mix[14], Value::Timestamp(i64::MAX));
        assert_eq!(mix[15], Value::VarChar("".into()));
        assert_eq!(mix[16], Value::VarChar("zzz".into()));
        assert_eq!(mix[17], Value::VarBytes(b"".to_vec()));
        assert_eq!(mix[18], Value::VarBytes(b"\xff".to_vec()));

        // Group 2: "zeros" -> specifically verifies -0.0 < +0.0 sign-bit preservation
        let zeros = &rows[2];
        assert_eq!(zeros[0], Value::VarChar("zeros".into()));
        assert!(
            matches!(zeros[9], Value::Float32(f) if f.to_bits() == (-0.0f32).to_bits()),
            "expected min f32 = -0.0, got {:?}",
            zeros[9]
        );
        assert!(
            matches!(zeros[10], Value::Float32(f) if f.to_bits() == 0.0f32.to_bits()),
            "expected max f32 = +0.0, got {:?}",
            zeros[10]
        );
        assert!(
            matches!(zeros[11], Value::Float64(f) if f.to_bits() == (-0.0f64).to_bits()),
            "expected min f64 = -0.0, got {:?}",
            zeros[11]
        );
        assert!(
            matches!(zeros[12], Value::Float64(f) if f.to_bits() == 0.0f64.to_bits()),
            "expected max f64 = +0.0, got {:?}",
            zeros[12]
        );
        assert_eq!(zeros[15], Value::VarChar("a".into()));
        assert_eq!(zeros[16], Value::VarChar("a\0".into()));
        assert_eq!(zeros[17], Value::VarBytes(b"\x00".to_vec()));
        assert_eq!(zeros[18], Value::VarBytes(b"\x00\xff".to_vec()));
    }
}

#[test]
fn sum_u64_sum_f64_empty_grouped_zero_col_and_parallel_except_cancellation() {
    for workers in [1usize, 4] {
        let cfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. SumU64 (normal) & SumF64 (normal + all-NULL group) across multiple morsels
        {
            let in_schema = arrow_schema_from_types(&[
                ("g", DataType::VarChar, false),
                ("u", DataType::UInt64, true),
                ("f", DataType::Float64, true),
            ]);
            let out_schema = arrow_schema_from_types(&[
                ("g", DataType::VarChar, false),
                ("sum_u", DataType::UInt64, true),
                ("sum_f", DataType::Float64, true),
            ]);
            let batches = vec![
                ExecBatch::new(
                    rows_to_record_batch(
                        &in_schema,
                        &[
                            vec![
                                Value::VarChar("ok".into()),
                                Value::UInt64(u64::MAX - 15),
                                Value::Float64(1.25),
                            ],
                            vec![Value::VarChar("nil".into()), Value::Null, Value::Null],
                        ],
                    )
                    .unwrap(),
                ),
                ExecBatch::new(
                    rows_to_record_batch(
                        &in_schema,
                        &[
                            vec![
                                Value::VarChar("ok".into()),
                                Value::UInt64(10),
                                Value::Float64(-0.5),
                            ],
                            vec![Value::VarChar("ok".into()), Value::Null, Value::Null],
                        ],
                    )
                    .unwrap(),
                ),
                ExecBatch::new(
                    rows_to_record_batch(
                        &in_schema,
                        &[vec![
                            Value::VarChar("ok".into()),
                            Value::UInt64(5),
                            Value::Float64(2.75),
                        ]],
                    )
                    .unwrap(),
                ),
            ];
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "sum_u64_f64",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![VecExpr::Column {
                        index: 0,
                        name: "g".into(),
                        data_type: DataType::VarChar,
                    }],
                    vec![DataType::VarChar],
                    vec![
                        VecAggSpec {
                            kind: AggKind::Sum,
                            args: vec![VecExpr::Column {
                                index: 1,
                                name: "u".into(),
                                data_type: DataType::UInt64,
                            }],
                            filter: None,
                            distinct: false,
                            output_type: DataType::UInt64,
                            key_type: None,
                            order_by: Vec::new(),
                        },
                        VecAggSpec {
                            kind: AggKind::Sum,
                            args: vec![VecExpr::Column {
                                index: 2,
                                name: "f".into(),
                                data_type: DataType::Float64,
                            }],
                            filter: None,
                            distinct: false,
                            output_type: DataType::Float64,
                            key_type: None,
                            order_by: Vec::new(),
                        },
                    ],
                    out_schema,
                    Arc::clone(&out_spool),
                )),
            );
            execute_pipeline(&p, &ctx).unwrap();
            let mut rows = Vec::new();
            for b in out_spool.batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows.sort_by_key(|r| OrdValue(r[0].clone()));
            assert_eq!(
                rows,
                vec![
                    vec![Value::VarChar("nil".into()), Value::Null, Value::Null],
                    vec![
                        Value::VarChar("ok".into()),
                        Value::UInt64(u64::MAX),
                        Value::Float64(3.5),
                    ],
                ]
            );
        }

        // 2. SumU64 overflow (both intra-batch and cross-morsel combine) -> Err(Error::SqlExec(_))
        {
            let u_schema = arrow_schema_from_types(&[("u", DataType::UInt64, false)]);
            let col_u = VecExpr::Column {
                index: 0,
                name: "u".into(),
                data_type: DataType::UInt64,
            };
            let intra = vec![ExecBatch::new(
                rows_to_record_batch(
                    &u_schema,
                    &[vec![Value::UInt64(u64::MAX)], vec![Value::UInt64(1)]],
                )
                .unwrap(),
            )];
            let cross = vec![
                ExecBatch::new(
                    rows_to_record_batch(&u_schema, &[vec![Value::UInt64(u64::MAX)]]).unwrap(),
                ),
                ExecBatch::new(rows_to_record_batch(&u_schema, &[vec![Value::UInt64(1)]]).unwrap()),
            ];
            for ovf_batches in [intra, cross] {
                let p = Pipeline::new(
                    "sum_u64_ovf",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(ovf_batches)),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                        vec![],
                        vec![],
                        vec![VecAggSpec {
                            kind: AggKind::Sum,
                            args: vec![col_u.clone()],
                            filter: None,
                            distinct: false,
                            output_type: DataType::UInt64,
                            key_type: None,
                            order_by: Vec::new(),
                        }],
                        arrow_schema_from_types(&[("s", DataType::UInt64, true)]),
                        Arc::new(SpoolBuffer::new()),
                    )),
                );
                assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::SqlExec(_))));
            }
        }

        // 3. Empty grouped aggregate emits 0 rows (unlike ungrouped which emits 1 row)
        {
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "empty_grouped",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![VecExpr::Column {
                        index: 0,
                        name: "g".into(),
                        data_type: DataType::Int64,
                    }],
                    vec![DataType::Int64],
                    vec![VecAggSpec {
                        kind: AggKind::CountStar,
                        args: Vec::new(),
                        filter: None,
                        distinct: false,
                        output_type: DataType::Int64,
                        key_type: None,
                        order_by: Vec::new(),
                    }],
                    arrow_schema_from_types(&[
                        ("g", DataType::Int64, true),
                        ("cnt", DataType::Int64, false),
                    ]),
                    Arc::clone(&out_spool),
                )),
            );
            execute_pipeline(&p, &ctx).unwrap();
            assert!(
                out_spool.batches().is_empty(),
                "empty grouped aggregate must emit 0 rows"
            );
        }

        // 4. Zero-column input batches (`SELECT COUNT(*)` over 0-col input) and zero-column output
        {
            let zero_schema = arrow_schema_from_types(&[]);
            let z_batches = vec![
                ExecBatch::new(zero_col_record_batch(Arc::clone(&zero_schema), 3).unwrap()),
                ExecBatch::new(zero_col_record_batch(Arc::clone(&zero_schema), 4).unwrap()),
            ];

            // 4a. SELECT COUNT(*) over 0-column input batches -> [[7]]
            let cnt_spool = Arc::new(SpoolBuffer::new());
            let p_cnt = Pipeline::new(
                "zero_col_count_star",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                    z_batches.clone(),
                )),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![],
                    vec![],
                    vec![VecAggSpec {
                        kind: AggKind::CountStar,
                        args: Vec::new(),
                        filter: None,
                        distinct: false,
                        output_type: DataType::Int64,
                        key_type: None,
                        order_by: Vec::new(),
                    }],
                    arrow_schema_from_types(&[("cnt", DataType::Int64, false)]),
                    Arc::clone(&cnt_spool),
                )),
            );
            execute_pipeline(&p_cnt, &ctx).unwrap();
            let mut cnt_rows = Vec::new();
            for b in cnt_spool.batches() {
                b.append_rows(&mut cnt_rows).unwrap();
            }
            assert_eq!(cnt_rows, vec![vec![Value::Int64(7)]]);

            // 4b. 0-column input & 0-column output ungrouped aggregate -> 1 zero-col row
            let zero_out_spool = Arc::new(SpoolBuffer::new());
            let p_zero_out = Pipeline::new(
                "zero_col_out",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(z_batches)),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashAggregateSink::new(
                    vec![],
                    vec![],
                    vec![],
                    Arc::clone(&zero_schema),
                    Arc::clone(&zero_out_spool),
                )),
            );
            execute_pipeline(&p_zero_out, &ctx).unwrap();
            let total_rows: usize = zero_out_spool
                .batches()
                .iter()
                .map(ExecBatch::num_rows)
                .sum();
            assert_eq!(total_rows, 1);
            assert_eq!(zero_out_spool.batches()[0].num_columns(), 0);
        }
    }

    // 5. Parallel (worker_threads = 4) vs single-thread DistinctSink cross-worker EXCEPT cancellation
    {
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, true),
            ("s", DataType::VarChar, true),
        ]);
        // Build 16 interleaved morsels:
        // - Positive (+1) morsels cover keys 0..64 (with duplicates) plus NULL.
        // - Negative (-1) morsels cancel all keys < 32, all even keys in 32..64, NULL,
        //   and include unmatched negative keys 100..116.
        // Surviving rows must be exactly the odd keys in 32..64 (16 rows).
        let mut morsels = Vec::with_capacity(16);
        for m in 0..8i64 {
            let mut pos_rows = Vec::new();
            for j in 0..8i64 {
                let k = m * 8 + j;
                pos_rows.push(vec![Value::Int64(k), Value::VarChar(format!("v{k}"))]);
                if k % 3 == 0 {
                    // Duplicate positive row within the same morsel
                    pos_rows.push(vec![Value::Int64(k), Value::VarChar(format!("v{k}"))]);
                }
            }
            if m == 0 || m == 4 {
                pos_rows.push(vec![Value::Null, Value::Null]);
            }
            morsels.push(ExecBatch::new(
                rows_to_record_batch(&schema, &pos_rows).unwrap(),
            ));

            // Separate negative morsel so parallel workers process +1 and -1 in different locals.
            let mut neg_rows = Vec::new();
            for j in 0..8i64 {
                let k = m * 8 + j;
                if k < 32 || k % 2 == 0 {
                    neg_rows.push(vec![Value::Int64(k), Value::VarChar(format!("v{k}"))]);
                    // Extra negative weight on duplicated keys so net weight is <= 0
                    if k % 3 == 0 {
                        neg_rows.push(vec![Value::Int64(k), Value::VarChar(format!("v{k}"))]);
                    }
                }
            }
            neg_rows.push(vec![
                Value::Int64(100 + m),
                Value::VarChar(format!("ghost{m}")),
            ]);
            if m == 2 || m == 6 {
                neg_rows.push(vec![Value::Null, Value::Null]);
            }
            let neg_len = neg_rows.len();
            morsels.push(
                ExecBatch::with_weights(
                    rows_to_record_batch(&schema, &neg_rows).unwrap(),
                    Int64Array::from(vec![-1i64; neg_len]),
                )
                .unwrap(),
            );
        }

        let expected: Vec<Vec<Value>> = (32..64i64)
            .filter(|k| k % 2 == 1)
            .map(|k| vec![Value::Int64(k), Value::VarChar(format!("v{k}"))])
            .collect();

        for workers in [1usize, 4] {
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "parallel_except_cancel",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(morsels.clone())),
                vec![],
                crate::exec::pipeline::BoxedSink::new(DistinctSink::new(
                    Arc::clone(&schema),
                    Arc::clone(&out_spool),
                )),
            );
            let cfg = ExecutionConfig {
                worker_threads: workers,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipeline(&p, &ctx).unwrap();

            let mut rows = Vec::new();
            for b in out_spool.batches() {
                assert!(b.weights.is_none());
                b.append_rows(&mut rows).unwrap();
            }
            rows.sort_by_key(|r| OrdValue(r[0].clone()));
            assert_eq!(
                rows, expected,
                "EXCEPT mismatch with worker_threads={workers}"
            );
        }
    }
}
