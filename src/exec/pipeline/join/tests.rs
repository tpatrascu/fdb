use crate::sql::expr::sql_compare;
use std::cmp::Ordering;
#[test]
fn typed_slot_checks_equality_when_hash_buckets_collide() {
    let hash = KeyHash::random();
    let mut buckets = [EMPTY_SLOT; 16];
    let first = i64::MIN;
    let slot = hash.fixed(first as u64) as usize & 15;
    let second = (0i64..)
        .find(|&v| hash.fixed(v as u64) as usize & 15 == slot)
        .unwrap();
    let values = Int64Array::from(vec![first, second]);
    buckets[slot] = 0;
    let next = fixed_slot(hash, &buckets, &values, second as u64);
    assert_eq!(next, (slot + 1) & 15);
    buckets[next] = 1;
    assert_eq!(fixed_slot(hash, &buckets, &values, first as u64), slot);
    assert_eq!(fixed_slot(hash, &buckets, &values, second as u64), next);
}

use std::sync::atomic::AtomicBool;

use super::*;
use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
use crate::exec::pipeline::spool::{ResultBuffer, ResultSink, SpoolSource};
use crate::exec::pipeline::{IndexNestedLoopJoinOp, Pipeline, execute_pipelines};
use crate::exec::{AtomicExecutionStats, ExecutionConfig};
use crate::sql::expr::{BinaryOp, BoundExpr};
use crate::types::{IndexId, TableId};

#[test]
fn grace_skew_splits_decoded_block_under_competing_memory() {
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let key = VecExpr::Column {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    };
    let config = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let rows: Vec<_> = (0..256).map(|k| vec![Value::Int64(k)]).collect();
    let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());
    let mut writer = RunFileWriter::create_budgeted_spill(
        ctx.spill_manager(),
        ctx.query_id(),
        Arc::clone(&schema),
        RunWriteOptions::unsorted(false),
        &stats,
        ctx.reserve_memory("test_grace_index"),
    )
    .unwrap();
    writer.append_block(&batch, None, Some(&stats)).unwrap();
    let reader = writer.finish(Some(&stats)).unwrap();
    let state = Arc::new(HashJoinState::new(
        Arc::clone(&schema),
        vec![key.clone()],
        vec![false],
    ));
    let probe = HashJoinProbeOp::new(
        state,
        JoinKind::Inner,
        vec![key],
        None,
        Arc::clone(&schema),
        schema,
    );
    let mut competing = ctx.memory_manager().reserve("competing query", None);
    competing
        .try_grow(ctx.memory_manager().available_bytes() - 12 * 1024)
        .unwrap();
    let baseline = ctx.memory_manager().used_bytes();
    let mut cursor = GraceBuildPosition::default();
    let mut seen = 0;
    while cursor.block == 0 {
        let (table, reservation) = probe
            .load_skew_chunk(&reader, &mut cursor, 64 * 1024, None, &ctx)
            .unwrap();
        let count = table.right_batch.num_rows();
        assert!(count < rows.len());
        assert!(
            ctx.memory_manager().used_bytes()
                >= baseline
                    + record_batch_memory_bytes(&table.right_batch)
                    + table.key_bytes.capacity()
        );
        let mut actual = Vec::new();
        ExecBatch::new(table.right_batch.clone())
            .append_rows(&mut actual)
            .unwrap();
        assert_eq!(actual, rows[seen..seen + count]);
        seen += count;
        drop((table, reservation));
        assert_eq!(ctx.memory_manager().used_bytes(), baseline);
    }
    assert_eq!(seen, rows.len());
    assert!(ctx.memory_manager().peak_bytes() <= ctx.memory_manager().limit_bytes());
}

#[test]
fn funded_hash_build_releases_shared_staging_under_a_competitor() {
    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("payload", DataType::VarChar, false),
    ]);
    let expected: Vec<_> = (0..32)
        .map(|key| {
            vec![
                Value::Int64(key),
                Value::VarChar(format!("{key}{}", "x".repeat(256))),
            ]
        })
        .collect();
    let batch = ExecBatch::new(rows_to_record_batch(&schema, &expected).unwrap());
    for (limit, ratio) in [(128 * 1024, 0.75), (256 * 1024, 1.0)] {
        for funded in [true, false] {
            let config = ExecutionConfig {
                memory_limit_bytes: limit,
                spill_trigger_ratio: ratio,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&schema),
                vec![grace_test_key(DataType::Int64)],
                vec![false],
            ));
            let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false);
            let mut local = sink.init_local(&ctx).unwrap();
            let mut competitor = ctx.memory_manager().reserve("competitor", None);
            if funded {
                sink.consume(batch.clone(), &mut local, &ctx).unwrap();
                assert_eq!(state.staged.lock().unwrap().rows, expected.len());
            }
            competitor.try_grow(competitor.available_bytes()).unwrap();
            assert!(competitor.try_grow(1).is_err());
            if funded {
                sink.combine(local, &ctx).unwrap();
                sink.finalize(&ctx).unwrap();
                assert!(state.is_spilled());
                let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() else {
                    unreachable!()
                };
                drop(competitor);
                let mut actual = Vec::new();
                for run in readers.acquire().unwrap().partitions.into_iter().flatten() {
                    for i in 0..run.block_count() {
                        run.read_batch_retained(i, ctx.reserve_memory("test_build_read"))
                            .unwrap()
                            .append_rows(&mut actual)
                            .unwrap();
                    }
                }
                actual.sort_unstable_by_key(|row| match row[0] {
                    Value::Int64(key) => key,
                    _ => unreachable!(),
                });
                assert_eq!(actual, expected);
            } else {
                assert!(matches!(
                    sink.consume(batch.clone(), &mut local, &ctx),
                    Err(Error::MemoryLimitExceeded { .. })
                ));
                assert!(state.staged.lock().unwrap().batches.is_empty());
                assert!(!state.spilled_flag.load(AtomicOrdering::Acquire));
                drop(competitor);
            }
            drop((sink, state));
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }
}

#[test]
fn ram_build_protects_the_first_probe_or_spills_before_publication() {
    for ratio in [0.75, 1.0] {
        for short in [false, true] {
            let config = ExecutionConfig {
                memory_limit_bytes: 128 * 1024,
                spill_trigger_ratio: ratio,
                worker_threads: 4,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
            let state = Arc::new(HashJoinState::new(
                schema,
                vec![grace_test_key(DataType::Int64)],
                vec![false],
            ));
            // An empty build still has to pull its probe (e.g. LEFT).
            let bytes = 32 * 1024;
            let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false)
                .with_probe_bytes(bytes, false);
            let mut competitor = ctx.memory_manager().reserve("competitor", None);
            let table_bytes = {
                let control = Arc::new(HashJoinState::new(
                    Arc::clone(&state.right_schema),
                    state.right_keys.clone(),
                    vec![false],
                ));
                HashJoinBuildSink::new(Arc::clone(&control))
                    .finalize(&ctx)
                    .unwrap();
                ctx.memory_manager().used_bytes()
            };
            competitor
                .try_grow(competitor.available_bytes() - bytes - table_bytes + usize::from(short))
                .unwrap();
            sink.finalize(&ctx).unwrap();
            assert_eq!(state.is_spilled(), short);
            if !short {
                competitor.try_grow(competitor.available_bytes()).unwrap();
                assert!(competitor.try_grow(1).is_err());
                let mut source = ctx.reserve_memory("spool_read_block");
                let mut output = ctx.reserve_memory("join_output");
                state.with_probe_credit(|| {
                    assert!(competitor.try_grow(1).is_err());
                    source.try_grow(bytes / 2).unwrap();
                    output.try_grow(bytes / 2).unwrap();
                });
                ctx.cancel();
                drop((source, output));
            }
            drop((state, sink, competitor));
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }
}

#[test]
fn hash_build_spills_untouched_rows_when_actual_key_growth_is_refused() {
    let config = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        spill_trigger_ratio: 1.0,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let schema = arrow_schema_from_types(&[("k", DataType::VarChar, false)]);
    let rows: Vec<_> = (0..64)
        .map(|key| vec![Value::VarChar(format!("{key:02}{}", "x".repeat(512)))])
        .collect();
    let batch = rows_to_record_batch(&schema, &rows).unwrap();
    let state = Arc::new(HashJoinState::new(
        Arc::clone(&schema),
        vec![grace_test_key(DataType::VarChar)],
        vec![false],
    ));
    let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false);
    let mut local = sink.init_local(&ctx).unwrap();
    sink.consume(ExecBatch::new(batch), &mut local, &ctx)
        .unwrap();
    assert_eq!(state.staged.lock().unwrap().rows, rows.len());

    let mut competitor = ctx.memory_manager().reserve("competitor", None);
    competitor
        .try_grow(competitor.available_bytes() - 12 * 1024)
        .unwrap();
    sink.combine(local, &ctx).unwrap();
    sink.finalize(&ctx).unwrap();
    assert!(ctx.memory_manager().admission_trace().iter().any(|e| {
        e.label == "hash_join_table"
            && e.outcome == crate::exec::spill::workspace::AdmissionOutcome::Refused
    }));
    let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() else {
        panic!("expected Grace fallback")
    };
    drop(competitor);
    let mut replayed = Vec::new();
    for run in readers.acquire().unwrap().partitions.into_iter().flatten() {
        for i in 0..run.block_count() {
            run.read_batch_retained(i, ctx.reserve_memory("test_build_read"))
                .unwrap()
                .append_rows(&mut replayed)
                .unwrap();
        }
    }
    replayed.sort_unstable_by(|a, b| {
        let (Value::VarChar(a), Value::VarChar(b)) = (&a[0], &b[0]) else {
            unreachable!()
        };
        a.cmp(b)
    });
    assert_eq!(replayed, rows);
    drop((sink, state));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn hash_join_build_admission_honors_competing_reservation() {
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let key = VecExpr::Column {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    };
    let rows: Vec<_> = (0..64).map(|k| vec![Value::Int64(k)]).collect();
    let batch = rows_to_record_batch(&schema, &rows).unwrap();
    let table_bytes = estimate_hash_table_bytes(record_batch_memory_bytes(&batch), 64, 1);
    let config = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    for over_trigger in [false, true] {
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![key.clone()],
            vec![false],
        ));
        let sink = HashJoinBuildSink::new(Arc::clone(&state));
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(ExecBatch::new(batch.clone()), &mut local, &ctx)
            .unwrap();
        sink.combine(local, &ctx).unwrap();

        let mut competing = ctx.memory_manager().reserve("competing query", None);
        let competing_bytes =
            ctx.memory_manager().spill_trigger_bytes() - table_bytes + usize::from(over_trigger);
        assert_eq!(
            competing.try_grow(competing_bytes).unwrap(),
            MemoryPressure::Ok
        );
        sink.finalize(&ctx).unwrap();
        assert_eq!(state.is_spilled(), over_trigger);

        drop((sink, state));
        assert_eq!(ctx.memory_manager().used_bytes(), competing_bytes);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}

#[test]
fn grace_build_readers_follow_planned_and_reusable_probe_ownership() {
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let output = arrow_schema_from_types(&[
        ("left_k", DataType::Int64, false),
        ("right_k", DataType::Int64, false),
    ]);
    let key = VecExpr::Column {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    };
    let right_rows: Vec<_> = (0..64).map(|k| vec![Value::Int64(k)]).collect();
    let right = rows_to_record_batch(&schema, &right_rows).unwrap();
    let left = ExecBatch::new(rows_to_record_batch(&schema, &right_rows[..1]).unwrap());
    let config = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        ..ExecutionConfig::default()
    };
    for planned_probes in [Some(1), Some(2), None] {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let mut state = HashJoinState::new(Arc::clone(&schema), vec![key.clone()], vec![false]);
        state.hasher = PartitionHasher::from_seed(23);
        let state = Arc::new(state);
        state
            .spill_build_batches(std::slice::from_ref(&right), false, false, &ctx)
            .unwrap();
        let build = match planned_probes {
            Some(count) => HashJoinBuildSink::new_for_plan(Arc::clone(&state), count, false),
            None => HashJoinBuildSink::new(Arc::clone(&state)),
        };
        build.finalize(&ctx).unwrap();
        drop(build);
        let retained_index_bytes = ctx.memory_manager().used_bytes();
        assert!(retained_index_bytes > 0);
        let roots: Vec<_> = std::fs::read_dir(ctx.spill_manager().dir())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "run"))
            .collect();
        assert!(roots.len() > 1, "the probe should leave unused build roots");

        for acquired in 1..=planned_probes.unwrap_or(2) {
            let retained_by_build = planned_probes != Some(acquired);
            let mut iter = crate::exec::pipeline::PipelineBatchIter::new(
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    Arc::clone(&state),
                    JoinKind::Inner,
                    vec![key.clone()],
                    None,
                    Arc::clone(&output),
                    Arc::clone(&output),
                ))],
            );
            let first = iter.next_batch(&ctx).unwrap().unwrap();
            // The output aliases the loaded build block and keeps its charge (`F-003`).
            assert!(first.is_charged_or_pinned());
            let mut rows = Vec::new();
            first.append_rows(&mut rows).unwrap();
            drop(first);
            assert_eq!(rows, [vec![Value::Int64(0), Value::Int64(0)]]);
            assert!(
                roots.iter().all(|root| root.exists() == retained_by_build),
                "roots should live until the last planned probe loads or discards them"
            );
            assert!(iter.next_batch(&ctx).unwrap().is_none());
            assert_eq!(
                ctx.memory_manager().used_bytes(),
                if retained_by_build {
                    retained_index_bytes
                } else {
                    0
                }
            );
            assert_eq!(
                ctx.spill_manager().active_file_count(),
                if retained_by_build { roots.len() } else { 0 }
            );
        }
        drop(state);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
        assert!(roots.iter().all(|root| !root.exists()));
    }
}

#[test]
fn hash_join_covers_all_join_kinds_null_safe_and_cross_numeric_keys() {
    let l_schema = arrow_schema_from_types(&[("lk", DataType::UInt64, true)]);
    let r_schema = arrow_schema_from_types(&[
        ("rk", DataType::Float64, true),
        ("tag", DataType::VarChar, true),
    ]);
    let combined_schema = arrow_schema_from_types(&[
        ("lk", DataType::UInt64, true),
        ("rk", DataType::Float64, true),
        ("tag", DataType::VarChar, true),
    ]);
    let mark_schema = arrow_schema_from_types(&[
        ("lk", DataType::UInt64, true),
        ("mark", DataType::Bool, true),
    ]);

    let left_batch = ExecBatch::new(
        rows_to_record_batch(
            &l_schema,
            &[
                vec![Value::UInt64(1)],
                vec![Value::UInt64(2)],
                vec![Value::UInt64(3)],
                vec![Value::Null],
            ],
        )
        .unwrap(),
    );
    // Right has 1.0 (matches 1), 2.0 (matches 2), -0.0 (does NOT match 0), NULL
    let right_batch = ExecBatch::new(
        rows_to_record_batch(
            &r_schema,
            &[
                vec![Value::Float64(1.0), Value::VarChar("one".into())],
                vec![Value::Float64(2.0), Value::VarChar("two".into())],
                vec![Value::Null, Value::VarChar("nil".into())],
            ],
        )
        .unwrap(),
    );

    let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "lk".into(),
        data_type: DataType::UInt64,
    })];
    let rk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "rk".into(),
        data_type: DataType::Float64,
    })];

    let run = |kind: JoinKind, null_safe: bool, out_schema: SchemaRef| -> Result<Vec<Vec<Value>>> {
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&r_schema),
            rk.clone(),
            vec![null_safe],
        ));
        let p_build = Pipeline::new(
            "build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                right_batch.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
        );
        let out_buf = Arc::new(ResultBuffer::new());
        let p_probe = Pipeline::new(
            "probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                state,
                kind,
                lk.clone(),
                None,
                Arc::clone(&combined_schema),
                out_schema,
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipelines(&[p_build, p_probe], &ctx)?;
        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows)?;
        }
        Ok(rows)
    };

    // Inner (standard SQL NULL != NULL)
    let inner = run(JoinKind::Inner, false, Arc::clone(&combined_schema)).unwrap();
    assert_eq!(
        inner,
        vec![
            vec![
                Value::UInt64(1),
                Value::Float64(1.0),
                Value::VarChar("one".into()),
            ],
            vec![
                Value::UInt64(2),
                Value::Float64(2.0),
                Value::VarChar("two".into()),
            ],
        ]
    );

    // Inner null_safe (NULL IS NOT DISTINCT FROM NULL matches!)
    let inner_ns = run(JoinKind::Inner, true, Arc::clone(&combined_schema)).unwrap();
    assert_eq!(
        inner_ns,
        vec![
            vec![
                Value::UInt64(1),
                Value::Float64(1.0),
                Value::VarChar("one".into()),
            ],
            vec![
                Value::UInt64(2),
                Value::Float64(2.0),
                Value::VarChar("two".into()),
            ],
            vec![Value::Null, Value::Null, Value::VarChar("nil".into())],
        ]
    );

    // Left
    let left = run(JoinKind::Left, false, Arc::clone(&combined_schema)).unwrap();
    assert_eq!(
        left,
        vec![
            vec![
                Value::UInt64(1),
                Value::Float64(1.0),
                Value::VarChar("one".into()),
            ],
            vec![
                Value::UInt64(2),
                Value::Float64(2.0),
                Value::VarChar("two".into()),
            ],
            vec![Value::UInt64(3), Value::Null, Value::Null],
            vec![Value::Null, Value::Null, Value::Null],
        ]
    );

    // Semi & Anti
    let semi = run(JoinKind::Semi, false, Arc::clone(&l_schema)).unwrap();
    assert_eq!(semi, vec![vec![Value::UInt64(1)], vec![Value::UInt64(2)]]);
    let anti = run(JoinKind::Anti, false, Arc::clone(&l_schema)).unwrap();
    assert_eq!(anti, vec![vec![Value::UInt64(3)], vec![Value::Null]]);

    // Single (succeeds on <= 1 match, NULL-pads unmatched)
    let single = run(JoinKind::Single, false, Arc::clone(&combined_schema)).unwrap();
    assert_eq!(
        single,
        vec![
            vec![
                Value::UInt64(1),
                Value::Float64(1.0),
                Value::VarChar("one".into()),
            ],
            vec![
                Value::UInt64(2),
                Value::Float64(2.0),
                Value::VarChar("two".into()),
            ],
            vec![Value::UInt64(3), Value::Null, Value::Null],
            vec![Value::Null, Value::Null, Value::Null],
        ]
    );

    // Mark (EXISTS)
    let mark = run(
        JoinKind::Mark { is_in: false },
        false,
        Arc::clone(&mark_schema),
    )
    .unwrap();
    assert_eq!(
        mark,
        vec![
            vec![Value::UInt64(1), Value::Bool(true)],
            vec![Value::UInt64(2), Value::Bool(true)],
            vec![Value::UInt64(3), Value::Bool(false)],
            vec![Value::Null, Value::Bool(false)],
        ]
    );

    // Mark (IN 3-valued) via NestedLoopJoin with `lk = rk`
    let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
    let p_b = Pipeline::new(
        "nlj_b",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![right_batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(&nlj_state))),
    );
    let on_in = VecExpr::from_bound(&BoundExpr::Binary {
        left: Box::new(BoundExpr::ColumnRef {
            index: 0,
            name: "lk".into(),
            data_type: DataType::UInt64,
        }),
        op: BinaryOp::Eq,
        right: Box::new(BoundExpr::ColumnRef {
            index: 1,
            name: "rk".into(),
            data_type: DataType::Float64,
        }),
    });
    let out_buf = Arc::new(ResultBuffer::new());
    let p_p = Pipeline::new(
        "nlj_p",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![left_batch])),
        vec![crate::exec::pipeline::BoxedOp::new(
            NestedLoopJoinProbeOp::new(
                nlj_state,
                JoinKind::Mark { is_in: true },
                Some(on_in),
                combined_schema,
                mark_schema,
            ),
        )],
        crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
    );
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipelines(&[p_b, p_p], &ctx).unwrap();
    let mut mark_in = Vec::new();
    for b in out_buf.take_batches() {
        b.append_rows(&mut mark_in).unwrap();
    }
    assert_eq!(
        mark_in,
        vec![
            vec![Value::UInt64(1), Value::Bool(true)],
            vec![Value::UInt64(2), Value::Bool(true)],
            vec![Value::UInt64(3), Value::Null], // 3 != 1, 3 != 2, 3 = NULL => NULL!
            vec![Value::Null, Value::Null],      // NULL = anything => NULL!
        ]
    );
}

fn temp_db_dir(label: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "fdb_join_test_{label}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn single_and_left_join_preserve_nullable_output_schema_for_non_nullable_right() {
    use crate::{ColumnDef, Database, DbConfig};

    let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, false)]);
    let r_schema_non_null = arrow_schema_from_types(&[("rk", DataType::Int64, false)]);
    let r_schema_nullable = arrow_schema_from_types(&[("rk", DataType::Int64, true)]);
    let combined_non_null = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("rk", DataType::Int64, false),
    ]);
    let output_nullable = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("rk", DataType::Int64, true),
    ]);

    let left_batch = ExecBatch::new(
        rows_to_record_batch(
            &l_schema,
            &[
                vec![Value::Int64(1)],
                vec![Value::Int64(2)],
                vec![Value::Int64(3)],
            ],
        )
        .unwrap(),
    );
    let r_single = rows_to_record_batch(
        &r_schema_non_null,
        &[vec![Value::Int64(1)], vec![Value::Int64(3)]],
    )
    .unwrap();
    let r_part1 = rows_to_record_batch(&r_schema_non_null, &[vec![Value::Int64(1)]]).unwrap();
    let r_part2 = rows_to_record_batch(&r_schema_non_null, &[vec![Value::Int64(3)]]).unwrap();

    // 1. concat_record_batches rewraps a single batch to the requested schema.
    let rewrapped =
        concat_record_batches(&r_schema_nullable, std::slice::from_ref(&r_single)).unwrap();
    assert_eq!(rewrapped.schema(), r_schema_nullable);

    let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "lk".into(),
        data_type: DataType::Int64,
    })];
    let rk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "rk".into(),
        data_type: DataType::Int64,
    })];
    let eq_on = VecExpr::from_bound(&BoundExpr::Binary {
        left: Box::new(BoundExpr::ColumnRef {
            index: 0,
            name: "lk".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Eq,
        right: Box::new(BoundExpr::ColumnRef {
            index: 1,
            name: "rk".into(),
            data_type: DataType::Int64,
        }),
    });

    // 2. HashJoin (1 build batch and 2 build batches): Single & Left.
    for right_batches in [
        vec![ExecBatch::new(r_single.clone())],
        vec![ExecBatch::new(r_part1), ExecBatch::new(r_part2)],
    ] {
        for kind in [JoinKind::Single, JoinKind::Left] {
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&r_schema_non_null),
                rk.clone(),
                vec![false],
            ));
            let p_build = Pipeline::new(
                "hj_build",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                    right_batches.clone(),
                )),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
            );
            let out_buf = Arc::new(ResultBuffer::new());
            let p_probe = Pipeline::new(
                "hj_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    state,
                    kind,
                    lk.clone(),
                    None,
                    Arc::clone(&combined_non_null),
                    Arc::clone(&output_nullable),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            let cfg = ExecutionConfig::default();
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipelines(&[p_build, p_probe], &ctx).unwrap();

            let out_batches = out_buf.take_batches();
            let rbs: Vec<RecordBatch> = out_batches
                .iter()
                .map(|b| {
                    assert_eq!(b.batch.schema(), output_nullable);
                    b.batch.clone()
                })
                .collect();
            let glued = concat::concat_batches(&output_nullable, &rbs).unwrap();
            let mut rows = Vec::new();
            ExecBatch::new(glued).append_rows(&mut rows).unwrap();
            rows.sort_by_key(|r| match r[0] {
                Value::Int64(v) => v,
                _ => i64::MIN,
            });
            assert_eq!(
                rows,
                vec![
                    vec![Value::Int64(1), Value::Int64(1)],
                    vec![Value::Int64(2), Value::Null],
                    vec![Value::Int64(3), Value::Int64(3)],
                ]
            );
        }
    }

    // 3. NestedLoopJoin: Single & Left with non-nullable right schema.
    for kind in [JoinKind::Single, JoinKind::Left] {
        let state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema_non_null)));
        let p_build = Pipeline::new(
            "nlj_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                ExecBatch::new(r_single.clone()),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(&state))),
        );
        let out_buf = Arc::new(ResultBuffer::new());
        let p_probe = Pipeline::new(
            "nlj_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(
                NestedLoopJoinProbeOp::new(
                    state,
                    kind,
                    Some(eq_on.clone()),
                    Arc::clone(&combined_non_null),
                    Arc::clone(&output_nullable),
                ),
            )],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipelines(&[p_build, p_probe], &ctx).unwrap();

        let rbs: Vec<RecordBatch> = out_buf
            .take_batches()
            .into_iter()
            .map(|b| {
                assert_eq!(b.batch.schema(), output_nullable);
                b.batch
            })
            .collect();
        let glued = concat::concat_batches(&output_nullable, &rbs).unwrap();
        let mut rows = Vec::new();
        ExecBatch::new(glued).append_rows(&mut rows).unwrap();
        rows.sort_by_key(|r| match r[0] {
            Value::Int64(v) => v,
            _ => i64::MIN,
        });
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1), Value::Int64(1)],
                vec![Value::Int64(2), Value::Null],
                vec![Value::Int64(3), Value::Int64(3)],
            ]
        );
    }

    // 4. IndexNestedLoopJoinOp: Single & Left against non-nullable PK right table.
    let dir = temp_db_dir("single_left_non_null");
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                sync_on_commit: false,
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let tid = db
        .create_table("r", vec![ColumnDef::new("rk", DataType::Int64, false)])
        .unwrap();
    let iid = db.create_index("idx_rk", tid, vec![0], false).unwrap();
    let mut w = db.begin_txn();
    w.insert(tid, vec![Value::Int64(1)]).unwrap();
    w.insert(tid, vec![Value::Int64(3)]).unwrap();
    w.commit().unwrap();

    let txn = db.begin_owned_txn();
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);

    for kind in [JoinKind::Single, JoinKind::Left] {
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "inlj_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(
                IndexNestedLoopJoinOp::new(
                    kind,
                    tid,
                    iid,
                    vec![DataType::Int64],
                    lk.clone(),
                    vec![0],
                    false,
                    Arc::clone(&r_schema_non_null),
                    vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
                        index: 0,
                        name: "rk".into(),
                        data_type: DataType::Int64,
                    })],
                    vec![DataType::Int64],
                    Arc::clone(&r_schema_non_null),
                    vec![],
                    None,
                    Arc::clone(&combined_non_null),
                    Arc::clone(&output_nullable),
                ),
            )],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p], &ctx).unwrap();

        let rbs: Vec<RecordBatch> = out_buf
            .take_batches()
            .into_iter()
            .map(|b| {
                assert_eq!(b.batch.schema(), output_nullable);
                b.batch
            })
            .collect();
        let glued = concat::concat_batches(&output_nullable, &rbs).unwrap();
        let mut rows = Vec::new();
        ExecBatch::new(glued).append_rows(&mut rows).unwrap();
        rows.sort_by_key(|r| match r[0] {
            Value::Int64(v) => v,
            _ => i64::MIN,
        });
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1), Value::Int64(1)],
                vec![Value::Int64(2), Value::Null],
                vec![Value::Int64(3), Value::Int64(3)],
            ]
        );
    }

    txn.finish_readonly().unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hash_join_table_deduplicates_key_bytes_for_duplicate_keys() {
    let schema = arrow_schema_from_types(&[("k", DataType::VarChar, false)]);
    let rows: Vec<Vec<Value>> = (0..1_000)
        .map(|i| {
            let s = if i % 2 == 0 {
                "repeated_key_alpha"
            } else {
                "repeated_key_beta"
            };
            vec![Value::VarChar(s.into())]
        })
        .collect();
    let batch = rows_to_record_batch(&schema, &rows).unwrap();
    let right_keys = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "k".into(),
        data_type: DataType::VarChar,
    })];

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let table = HashJoinTable::build(&schema, vec![batch], &right_keys, &[false], &ctx).unwrap();

    let mut enc_alpha = Vec::new();
    assert!(encode_join_key_value(
        &Value::VarChar("repeated_key_alpha".into()),
        false,
        &mut enc_alpha
    ));
    let mut enc_beta = Vec::new();
    assert!(encode_join_key_value(
        &Value::VarChar("repeated_key_beta".into()),
        false,
        &mut enc_beta
    ));

    assert_eq!(
        table.key_bytes.len(),
        enc_alpha.len() + enc_beta.len(),
        "key_bytes must store each distinct key only once"
    );

    let mut matches = Vec::new();
    table.probe_exact(&enc_alpha, &mut matches);
    let expected_alpha: Vec<u32> = (0..1_000u32).filter(|i| i % 2 == 0).collect();
    assert_eq!(matches, expected_alpha);

    table.probe_exact(&enc_beta, &mut matches);
    let expected_beta: Vec<u32> = (0..1_000u32).filter(|i| i % 2 == 1).collect();
    assert_eq!(matches, expected_beta);
}

#[test]
fn hash_join_table_rejects_empty_slot_boundary_without_allocating() {
    let schema = arrow_schema_from_types(&[]);
    let huge = zero_col_record_batch(Arc::clone(&schema), u32::MAX as usize).unwrap();
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let err = match HashJoinTable::build(&schema, vec![huge], &[], &[], &ctx) {
        Ok(_) => panic!("expected SqlExec error at EMPTY_SLOT boundary"),
        Err(e) => e,
    };
    assert!(
        matches!(err, Error::SqlExec(_)),
        "expected SqlExec error, got {err:?}"
    );
}

#[test]
fn concat_record_batches_rejects_zero_col_row_count_overflow() {
    let schema = arrow_schema_from_types(&[]);
    let b1 = zero_col_record_batch(Arc::clone(&schema), usize::MAX - 1).unwrap();
    let b2 = zero_col_record_batch(Arc::clone(&schema), 2).unwrap();
    let err = concat_record_batches(&schema, &[b1, b2]).unwrap_err();
    assert!(
        matches!(err, Error::SqlExec(_)),
        "expected SqlExec error on overflow, got {err:?}"
    );
}

#[test]
fn hash_join_table_uses_randomized_per_table_hash_seed() {
    let schema = arrow_schema_from_types(&[("k", DataType::VarChar, false)]);
    let rows = vec![
        vec![Value::VarChar("k0".into())],
        vec![Value::VarChar("k1".into())],
        vec![Value::VarChar("k2".into())],
        vec![Value::VarChar("k3".into())],
    ];
    let batch = rows_to_record_batch(&schema, &rows).unwrap();
    let right_keys = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "k".into(),
        data_type: DataType::VarChar,
    })];

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let t1 =
        HashJoinTable::build(&schema, vec![batch.clone()], &right_keys, &[false], &ctx).unwrap();
    let t2 = HashJoinTable::build(&schema, vec![batch], &right_keys, &[false], &ctx).unwrap();

    assert_ne!(
        t1.key_hashes, t2.key_hashes,
        "independent HashJoinTables must use randomized hash seeds"
    );

    let mut probe_key = Vec::new();
    for (expected_idx, label) in ["k0", "k1", "k2", "k3"].iter().enumerate() {
        probe_key.clear();
        encode_join_key_value(&Value::VarChar((*label).into()), false, &mut probe_key);
        let mut m1 = Vec::new();
        let mut m2 = Vec::new();
        t1.probe_exact(&probe_key, &mut m1);
        t2.probe_exact(&probe_key, &mut m2);
        assert_eq!(m1, vec![expected_idx as u32]);
        assert_eq!(m2, vec![expected_idx as u32]);
    }
}

struct BatchSpyStats {
    batches: std::sync::atomic::AtomicUsize,
    max_rows: std::sync::atomic::AtomicUsize,
}

impl BatchSpyStats {
    fn new() -> Self {
        Self {
            batches: std::sync::atomic::AtomicUsize::new(0),
            max_rows: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn batches(&self) -> usize {
        self.batches.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn max_rows(&self) -> usize {
        self.max_rows.load(std::sync::atomic::Ordering::Relaxed)
    }
}

struct BatchSpyOp {
    stats: Arc<BatchSpyStats>,
}

impl VectorizedOp for BatchSpyOp {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn process(
        &self,
        batch: ExecBatch,
        _local: &mut (),
        _ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        self.stats
            .batches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.stats
            .max_rows
            .fetch_max(batch.num_rows(), std::sync::atomic::Ordering::Relaxed);
        emit(batch)
    }
}

fn assert_grace_output(
    op: impl Fn() -> HashJoinProbeOp,
    probe: &RecordBatch,
    expected: &[Vec<Value>],
    ctx: &ExecContext<'_>,
) {
    use crate::exec::pipeline::{
        BoxedOp, BoxedSink, BoxedSource, LimitOffsetOp, PipelineBatchIter,
    };

    let source = || {
        BoxedSource::new(SpoolSource::from_batches(vec![ExecBatch::new(
            probe.clone(),
        )]))
    };
    let retained_files = ctx.spill_manager().active_file_count();

    let mut iter = PipelineBatchIter::new(source(), vec![BoxedOp::new(op())]);
    let mut rows = Vec::new();
    let first = iter
        .next_batch(ctx)
        .unwrap()
        .expect("first Grace output batch");
    assert!(first.num_rows() <= ctx.target_batch_size());
    assert_eq!(iter.buffered_len(), 0, "queued output after first pull");
    first.append_rows(&mut rows).unwrap();
    while let Some(batch) = iter.next_batch(ctx).unwrap() {
        assert!(batch.num_rows() <= ctx.target_batch_size());
        assert_eq!(iter.buffered_len(), 0);
        batch.append_rows(&mut rows).unwrap();
    }
    assert_eq!(rows, expected);
    assert_eq!(ctx.spill_manager().active_file_count(), retained_files);

    // Collect owned rows: a materializing `ResultSink` charges every retained batch (F-010),
    // and hundreds of tiny output batches legitimately exceed this test's 128 KiB budget.
    let pushed = Arc::new(Mutex::new(Vec::new()));
    let pipeline = Pipeline::new(
        "grace output test",
        source(),
        vec![BoxedOp::new(op())],
        BoxedSink::new(crate::exec::pipeline::spool::RowResultSink {
            rows: Arc::clone(&pushed),
            memory: None,
        }),
    );
    execute_pipelines(&[pipeline], ctx).unwrap();
    let rows = std::mem::take(&mut *pushed.lock().unwrap());
    assert_eq!(rows, expected);

    let mut limited = PipelineBatchIter::new(
        source(),
        vec![
            BoxedOp::new(op()),
            BoxedOp::new(LimitOffsetOp::new(Some(1), 0)),
        ],
    );
    let mut rows = Vec::new();
    limited
        .next_batch(ctx)
        .unwrap()
        .unwrap()
        .append_rows(&mut rows)
        .unwrap();
    assert_eq!(rows, expected[..1]);
    assert_eq!(ctx.spill_manager().active_file_count(), retained_files);
    assert!(limited.next_batch(ctx).unwrap().is_none());
}

fn grace_test_key(data_type: DataType) -> VecExpr {
    VecExpr::Column {
        index: 0,
        name: "k".into(),
        data_type,
    }
}

#[allow(clippy::too_many_arguments)]
fn run_hash_join(
    build: &[RecordBatch],
    probe: &RecordBatch,
    build_keys: Vec<VecExpr>,
    probe_keys: Vec<VecExpr>,
    kind: JoinKind,
    residual: Option<VecExpr>,
    combined: &SchemaRef,
    output: &SchemaRef,
    spill: bool,
    stop_after_first_output: bool,
    target_batch_size: usize,
) -> Result<Vec<Vec<Value>>> {
    let config = ExecutionConfig {
        target_batch_size,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let null_safe = vec![false; build_keys.len()];
    let state = Arc::new(HashJoinState::new(build[0].schema(), build_keys, null_safe));
    let sink = HashJoinBuildSink::new(Arc::clone(&state));
    if spill {
        for batch in build {
            sink.spill_build_batches(std::slice::from_ref(batch), &ctx)?;
        }
    } else {
        let mut local = sink.init_local(&ctx)?;
        for batch in build {
            sink.consume(ExecBatch::new(batch.clone()), &mut local, &ctx)?;
        }
        sink.combine(local, &ctx)?;
    }
    sink.finalize(&ctx)?;
    assert_eq!(state.is_spilled(), spill);

    let op = HashJoinProbeOp::new(
        state,
        kind,
        probe_keys,
        residual,
        Arc::clone(combined),
        Arc::clone(output),
    );
    let mut local = op.init_local(&ctx)?;
    let mut rows = Vec::new();
    let mut emit = |batch: ExecBatch| {
        assert!(batch.num_rows() <= target_batch_size);
        batch.append_rows(&mut rows)?;
        Ok(!stop_after_first_output)
    };
    if op.process(ExecBatch::new(probe.clone()), &mut local, &ctx, &mut emit)? {
        while op.flush_next(&mut local, &ctx, &mut emit)? == FlushStatus::More {}
    }
    drop((op, local, sink));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
    Ok(rows)
}

#[test]
fn grace_cross_family_join_qualifies_matches_before_finalizing_rows() {
    let left_schema = arrow_schema_from_types(&[("text", DataType::VarChar, false)]);
    let right_schema = arrow_schema_from_types(&[
        ("ts", DataType::Timestamp, false),
        ("qualifies", DataType::Bool, true),
    ]);
    let combined = arrow_schema_from_types(&[
        ("text", DataType::VarChar, false),
        ("ts", DataType::Timestamp, true),
        ("qualifies", DataType::Bool, true),
    ]);
    let marked = arrow_schema_from_types(&[
        ("text", DataType::VarChar, false),
        ("mark", DataType::Bool, true),
    ]);
    let left = Value::VarChar("1970-01-01 00:00:00".into());
    let probe = rows_to_record_batch(&left_schema, &[vec![left.clone()]]).unwrap();
    let residual = VecExpr::Column {
        index: 2,
        name: "qualifies".into(),
        data_type: DataType::Bool,
    };

    for (qualifies, include_hit) in [
        (Value::Bool(false), false),
        (Value::Null, false),
        (Value::Null, true),
    ] {
        // Separate consume calls preserve separate fallback build blocks.
        let build: Vec<_> = [qualifies.clone(), Value::Bool(include_hit)]
            .into_iter()
            .map(|value| {
                rows_to_record_batch(&right_schema, &[vec![Value::Timestamp(0), value]]).unwrap()
            })
            .collect();
        let joined = vec![vec![left.clone(), Value::Timestamp(0), Value::Bool(true)]];
        let unmatched = vec![vec![left.clone(), Value::Null, Value::Null]];
        let left_only = vec![vec![left.clone()]];
        for kind in [
            JoinKind::Inner,
            JoinKind::Cross,
            JoinKind::Left,
            JoinKind::Single,
            JoinKind::Semi,
            JoinKind::Anti,
            JoinKind::Mark { is_in: false },
            JoinKind::Mark { is_in: true },
        ] {
            let (output, expected) = match kind {
                JoinKind::Inner | JoinKind::Cross if !include_hit => (&combined, vec![]),
                JoinKind::Left | JoinKind::Single if !include_hit => (&combined, unmatched.clone()),
                JoinKind::Inner | JoinKind::Cross | JoinKind::Left | JoinKind::Single => {
                    (&combined, joined.clone())
                }
                JoinKind::Semi if include_hit => (&left_schema, left_only.clone()),
                JoinKind::Anti if !include_hit => (&left_schema, left_only.clone()),
                JoinKind::Semi | JoinKind::Anti => (&left_schema, vec![]),
                JoinKind::Mark { is_in } => {
                    let mark = if is_in && !include_hit && qualifies == Value::Null {
                        Value::Null
                    } else {
                        Value::Bool(include_hit)
                    };
                    (&marked, vec![vec![left.clone(), mark]])
                }
                JoinKind::Asof | JoinKind::Full => {
                    unreachable!("ASOF/Full not exercised by this hash-join test")
                }
            };
            for spill in [false, true] {
                let got = run_hash_join(
                    &build,
                    &probe,
                    vec![grace_test_key(DataType::Timestamp)],
                    vec![grace_test_key(DataType::VarChar)],
                    kind,
                    Some(residual.clone()),
                    &combined,
                    output,
                    spill,
                    false,
                    3,
                )
                .unwrap();
                assert_eq!(got, expected, "{kind:?}, {qualifies:?}, spilled={spill}");
            }
        }
    }
}

#[test]
fn grace_cross_family_single_checks_later_blocks_before_output() {
    let left_schema = arrow_schema_from_types(&[("text", DataType::VarChar, false)]);
    let right_schema = arrow_schema_from_types(&[("ts", DataType::Timestamp, false)]);
    let combined = arrow_schema_from_types(&[
        ("text", DataType::VarChar, false),
        ("ts", DataType::Timestamp, true),
    ]);
    let probe = rows_to_record_batch(
        &left_schema,
        &[vec![Value::VarChar("1970-01-01 00:00:00".into())]],
    )
    .unwrap();
    let right = rows_to_record_batch(&right_schema, &[vec![Value::Timestamp(0)]]).unwrap();
    for residual in [None, Some(VecExpr::Literal(Value::Bool(true)))] {
        for spill in [false, true] {
            for stop_after_first_output in [false, true] {
                let err = run_hash_join(
                    &[right.clone(), right.clone()],
                    &probe,
                    vec![grace_test_key(DataType::Timestamp)],
                    vec![grace_test_key(DataType::VarChar)],
                    JoinKind::Single,
                    residual.clone(),
                    &combined,
                    &combined,
                    spill,
                    stop_after_first_output,
                    3,
                )
                .unwrap_err();
                assert!(
                    matches!(err, Error::SqlExec(ref msg) if msg.contains("more than one row"))
                );
            }
        }
    }
}

fn assert_single_join_before_early_stop(hash: bool) {
    let left_schema = arrow_schema_from_types(&[
        ("left_key", DataType::Int64, false),
        ("minimum", DataType::Int64, false),
    ]);
    let right_schema = arrow_schema_from_types(&[
        ("right_key", DataType::Int64, false),
        ("score", DataType::Int64, true),
    ]);
    let output = arrow_schema_from_types(&[
        ("left_key", DataType::Int64, false),
        ("minimum", DataType::Int64, false),
        ("right_key", DataType::Int64, true),
        ("score", DataType::Int64, true),
    ]);
    let on = VecExpr::Binary {
        left: Box::new(VecExpr::Column {
            index: 3,
            name: "score".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Gt,
        right: Box::new(VecExpr::Column {
            index: 1,
            name: "minimum".into(),
            data_type: DataType::Int64,
        }),
    };
    let mut build_rows = vec![vec![Value::Int64(1), Value::Null]; 3000];
    build_rows[0][1] = Value::Int64(1);
    build_rows[2999][1] = Value::Int64(2);
    let build: Vec<_> = build_rows
        .chunks(1500)
        .map(|rows| rows_to_record_batch(&right_schema, rows).unwrap())
        .collect();
    for (spill, target_batch_size) in [(false, 1), (true, 1), (false, 2), (true, 2)] {
        let config = ExecutionConfig {
            target_batch_size,
            memory_limit_bytes: if spill { 128 * 1024 } else { 1024 * 1024 },
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let op = if hash {
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&right_schema),
                vec![grace_test_key(DataType::Int64)],
                vec![false],
            ));
            let sink = HashJoinBuildSink::new(Arc::clone(&state));
            if spill {
                sink.spill_build_batches(&build, &ctx).unwrap();
            } else {
                let mut local = sink.init_local(&ctx).unwrap();
                for batch in &build {
                    sink.consume(ExecBatch::new(batch.clone()), &mut local, &ctx)
                        .unwrap();
                }
                sink.combine(local, &ctx).unwrap();
            }
            sink.finalize(&ctx).unwrap();
            assert_eq!(state.is_spilled(), spill);
            if let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() {
                let readers = readers.acquire().unwrap();
                let reader = readers.partitions.iter().flatten().next().unwrap();
                assert_eq!(reader.row_count(), 3000);
                assert!(reader.block_count() > 1);
                let budget = (ctx.memory_manager().spill_trigger_bytes() * 3 / 4).max(64 * 1024);
                // Even without payload bytes, one skew chunk cannot contain both ends.
                assert!(estimate_hash_table_bytes(0, 3000, 1) > budget);
            }
            crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                state,
                JoinKind::Single,
                vec![grace_test_key(DataType::Int64)],
                Some(on.clone()),
                Arc::clone(&output),
                Arc::clone(&output),
            ))
        } else {
            let state = Arc::new(NestedLoopJoinState::new(Arc::clone(&right_schema)));
            let sink = NestedLoopJoinBuildSink::new(Arc::clone(&state));
            if spill {
                state.spill_batches(&build, &ctx).unwrap();
            } else {
                let mut local = sink.init_local(&ctx).unwrap();
                for batch in &build {
                    sink.consume(ExecBatch::new(batch.clone()), &mut local, &ctx)
                        .unwrap();
                }
                sink.combine(local, &ctx).unwrap();
            }
            sink.finalize(&ctx).unwrap();
            match state.mode().unwrap() {
                NestedLoopJoinMode::Spilled(reader) => {
                    assert!(spill);
                    assert_eq!(reader.row_count(), build_rows.len() as u64);
                    // Bounded writes split the input batches. The two matching rows
                    // still land in the first and last blocks of the run.
                    assert!(reader.block_count() > build.len());
                    for block in 0..reader.block_count() {
                        assert!(
                            reader.retained_block_read_bytes(block).unwrap().unwrap()
                                <= ctx.memory_manager().limit_bytes()
                        );
                    }
                }
                NestedLoopJoinMode::InMemory { .. } => assert!(!spill),
            }
            crate::exec::pipeline::BoxedOp::new(NestedLoopJoinProbeOp::new(
                state,
                JoinKind::Single,
                Some(on.clone()),
                Arc::clone(&output),
                Arc::clone(&output),
            ))
        };
        let retained_files = ctx.spill_manager().active_file_count();
        let retained_bytes = ctx.memory_manager().used_bytes();
        let run = |minimums: &[i64], stop_after_output: bool| {
            let probe_rows: Vec<_> = minimums
                .iter()
                .map(|&minimum| vec![Value::Int64(1), Value::Int64(minimum)])
                .collect();
            let probe = rows_to_record_batch(&left_schema, &probe_rows).unwrap();
            let mut local = op.0.init_local_dyn(&ctx).unwrap();
            let mut rows = Vec::new();
            let emitted_batches = std::cell::Cell::new(0);
            let mut emit = |batch: ExecBatch| {
                assert!(batch.num_rows() <= target_batch_size);
                emitted_batches.set(emitted_batches.get() + 1);
                batch.append_rows(&mut rows)?;
                Ok(!stop_after_output)
            };
            let result = (|| {
                if op
                    .0
                    .process_dyn(ExecBatch::new(probe), &mut local, &ctx, &mut emit)?
                {
                    loop {
                        let before = emitted_batches.get();
                        let status = op.0.flush_next_dyn(&mut local, &ctx, &mut emit);
                        assert!(emitted_batches.get() - before <= 1);
                        if status? != FlushStatus::More {
                            break;
                        }
                    }
                }
                Ok(())
            })();
            assert_eq!(ctx.memory_manager().used_bytes(), retained_bytes);
            assert_eq!(ctx.spill_manager().active_file_count(), retained_files);
            (result, rows)
        };

        let assert_duplicate = |(result, rows): (Result<()>, Vec<Vec<Value>>)| {
            assert!(
                matches!(result, Err(Error::SqlExec(ref msg))
                if msg == "scalar subquery produced more than one row"),
                "{result:?}"
            );
            assert!(rows.is_empty());
        };
        for stop_after_output in [true, false] {
            assert_duplicate(run(&[0], stop_after_output));
        }
        let unique = vec![
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(2),
        ];
        let unmatched = vec![Value::Int64(1), Value::Int64(2), Value::Null, Value::Null];
        let (result, rows) = run(&[1, 2], false);
        result.unwrap();
        assert_eq!(rows, vec![unique.clone(), unmatched]);

        if target_batch_size == 1 {
            let (result, rows) = run(&[1, 0], true);
            result.unwrap();
            assert_eq!(rows, vec![unique]);
        } else {
            assert_duplicate(run(&[1, 0], true));
        }
    }
}

#[test]
fn grace_skew_single_checks_later_chunks_before_output() {
    assert_single_join_before_early_stop(true);
}

#[test]
fn spilled_nested_loop_single_checks_later_blocks_before_output() {
    assert_single_join_before_early_stop(false);
}

#[test]
fn grace_cross_family_join_retains_rows_before_dynamic_family_change() {
    let left_schema = arrow_schema_from_types(&[("ts", DataType::Timestamp, false)]);
    let right_schema = arrow_schema_from_types(&[("timestamp_key", DataType::Bool, false)]);
    let combined = arrow_schema_from_types(&[
        ("ts", DataType::Timestamp, false),
        ("timestamp_key", DataType::Bool, false),
    ]);
    let build: Vec<_> = [true, false]
        .into_iter()
        .map(|value| rows_to_record_batch(&right_schema, &[vec![Value::Bool(value)]]).unwrap())
        .collect();
    let probe = rows_to_record_batch(&left_schema, &[vec![Value::Timestamp(0)]]).unwrap();
    let dynamic_key = VecExpr::Case {
        operand: None,
        when_then: vec![(
            grace_test_key(DataType::Bool),
            VecExpr::Literal(Value::Timestamp(0)),
        )],
        else_expr: Some(Box::new(VecExpr::Literal(Value::VarChar(
            "1970-01-02 00:00:00".into(),
        )))),
    };
    for spill in [false, true] {
        let got = run_hash_join(
            &build,
            &probe,
            vec![dynamic_key.clone()],
            vec![grace_test_key(DataType::Timestamp)],
            JoinKind::Inner,
            None,
            &combined,
            &combined,
            spill,
            false,
            1,
        )
        .unwrap();
        assert_eq!(got, vec![vec![Value::Timestamp(0), Value::Bool(true)]]);
    }
}

#[test]
fn grace_cross_family_join_gates_both_sides_before_composite_comparison() {
    let left_schema = arrow_schema_from_types(&[
        ("ts", DataType::Timestamp, false),
        ("left_id", DataType::Int64, true),
    ]);
    let right_schema = arrow_schema_from_types(&[
        ("text", DataType::VarChar, false),
        ("right_id", DataType::Int64, true),
    ]);
    let combined = arrow_schema_from_types(&[
        ("ts", DataType::Timestamp, false),
        ("left_id", DataType::Int64, true),
        ("text", DataType::VarChar, true),
        ("right_id", DataType::Int64, true),
    ]);
    let id_key = VecExpr::Column {
        index: 1,
        name: "id".into(),
        data_type: DataType::Int64,
    };
    let valid = Value::VarChar("1970-01-01 00:00:00".into());
    let invalid = Value::VarChar("not a timestamp".into());

    // A later ordinary NULL excludes this build row even when the probe
    // is eligible. An invalid timestamp on an eligible row still fails.
    let build: Vec<_> = [
        vec![invalid.clone(), Value::Null],
        vec![valid.clone(), Value::Int64(1)],
    ]
    .into_iter()
    .map(|row| rows_to_record_batch(&right_schema, &[row]).unwrap())
    .collect();
    let probe =
        rows_to_record_batch(&left_schema, &[vec![Value::Timestamp(0), Value::Int64(1)]]).unwrap();
    let run = |build: &[RecordBatch], spill| {
        run_hash_join(
            build,
            &probe,
            vec![grace_test_key(DataType::VarChar), id_key.clone()],
            vec![grace_test_key(DataType::Timestamp), id_key.clone()],
            JoinKind::Inner,
            None,
            &combined,
            &combined,
            spill,
            false,
            1,
        )
    };
    let eligible =
        [rows_to_record_batch(&right_schema, &[vec![invalid.clone(), Value::Int64(1)]]).unwrap()];
    for spill in [false, true] {
        assert_eq!(
            run(&build, spill).unwrap(),
            vec![vec![
                Value::Timestamp(0),
                Value::Int64(1),
                valid.clone(),
                Value::Int64(1)
            ]]
        );
        assert!(run(&eligible, spill).is_err());
    }

    // A probe that fails the NULL gate is excluded even when another
    // probe row in its batch needs the cross-family comparison.
    let reversed_combined = arrow_schema_from_types(&[
        ("text", DataType::VarChar, false),
        ("left_id", DataType::Int64, true),
        ("ts", DataType::Timestamp, true),
        ("right_id", DataType::Int64, true),
    ]);
    let probe = rows_to_record_batch(
        &right_schema,
        &[
            vec![valid.clone(), Value::Int64(1)],
            vec![invalid.clone(), Value::Null],
        ],
    )
    .unwrap();
    let build = [
        rows_to_record_batch(&left_schema, &[vec![Value::Timestamp(0), Value::Int64(1)]]).unwrap(),
    ];
    for spill in [false, true] {
        let mut got = run_hash_join(
            &build,
            &probe,
            vec![grace_test_key(DataType::Timestamp), id_key.clone()],
            vec![grace_test_key(DataType::VarChar), id_key.clone()],
            JoinKind::Left,
            None,
            &reversed_combined,
            &reversed_combined,
            spill,
            false,
            1,
        )
        .unwrap();
        got.sort_by_key(|row| row[1] == Value::Null);
        assert_eq!(
            got,
            vec![
                vec![
                    valid.clone(),
                    Value::Int64(1),
                    Value::Timestamp(0),
                    Value::Int64(1)
                ],
                vec![invalid.clone(), Value::Null, Value::Null, Value::Null],
            ]
        );
    }
}

#[test]
fn grace_cross_family_exists_checks_build_rows_in_order() {
    let left_schema = arrow_schema_from_types(&[("ts", DataType::Timestamp, false)]);
    let right_schema = arrow_schema_from_types(&[("text", DataType::VarChar, false)]);
    let combined = arrow_schema_from_types(&[
        ("ts", DataType::Timestamp, false),
        ("text", DataType::VarChar, false),
    ]);
    let probe_rows = vec![vec![Value::Timestamp(0)]];
    let probe = rows_to_record_batch(&left_schema, &probe_rows).unwrap();
    let build: Vec<_> = ["1970-01-01 00:00:00", "not a timestamp"]
        .into_iter()
        .map(|s| rows_to_record_batch(&right_schema, &[vec![Value::VarChar(s.into())]]).unwrap())
        .collect();
    for (residual, target, fails) in [
        (None, 2, false),
        (Some(VecExpr::Literal(Value::Bool(true))), 1, false),
        (Some(VecExpr::Literal(Value::Bool(true))), 2, true),
    ] {
        let run = |spill| {
            run_hash_join(
                &build,
                &probe,
                vec![grace_test_key(DataType::VarChar)],
                vec![grace_test_key(DataType::Timestamp)],
                JoinKind::Semi,
                residual.clone(),
                &combined,
                &left_schema,
                spill,
                false,
                target,
            )
        };
        if fails {
            assert_eq!(
                run(true).unwrap_err().to_string(),
                run(false).unwrap_err().to_string()
            );
        } else {
            assert_eq!(run(false).unwrap(), probe_rows);
            assert_eq!(run(true).unwrap(), probe_rows);
        }
    }
}

#[test]
fn grace_duplicate_fanout_is_bounded_across_probe_paths() {
    for target in [3, 17] {
        for (right_count, kind, cross_family) in [
            (37, JoinKind::Inner, false),
            (1500, JoinKind::Left, false),
            (49, JoinKind::Inner, true),
        ] {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let config = ExecutionConfig {
                target_batch_size: target,
                memory_limit_bytes: 128 * 1024,
                ..ExecutionConfig::default()
            };
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let (left_type, right_type, left_key, right_key) = if cross_family {
                (
                    DataType::VarChar,
                    DataType::Timestamp,
                    Value::VarChar("1970-01-01 00:00:00".into()),
                    Value::Timestamp(0),
                )
            } else {
                (
                    DataType::Int64,
                    DataType::Int64,
                    Value::Int64(1),
                    Value::Int64(1),
                )
            };
            let left_schema = arrow_schema_from_types(&[
                ("left_k", left_type, false),
                ("qualifies", DataType::Bool, true),
            ]);
            let right_schema = arrow_schema_from_types(&[
                ("right_k", right_type, false),
                ("right_id", DataType::Int64, false),
            ]);
            let output_schema = arrow_schema_from_types(&[
                ("left_k", left_type, false),
                ("qualifies", DataType::Bool, true),
                ("right_k", right_type, kind == JoinKind::Left),
                ("right_id", DataType::Int64, kind == JoinKind::Left),
            ]);
            let mut probe_rows = vec![vec![left_key.clone(), Value::Bool(true)]];
            if kind == JoinKind::Left {
                probe_rows.push(vec![left_key.clone(), Value::Null]);
            }
            let probe = rows_to_record_batch(&left_schema, &probe_rows).unwrap();
            let right_rows: Vec<_> = (0..right_count)
                .map(|id| vec![right_key.clone(), Value::Int64(id)])
                .collect();
            let right_batches: Vec<_> = right_rows
                .chunks(128)
                .map(|rows| rows_to_record_batch(&right_schema, rows).unwrap())
                .collect();
            let state = Arc::new(HashJoinState::new(
                right_schema,
                vec![grace_test_key(right_type)],
                vec![false],
            ));
            state
                .spill_build_batches(&right_batches, cross_family, false, &ctx)
                .unwrap();
            HashJoinBuildSink::new(Arc::clone(&state))
                .finalize(&ctx)
                .unwrap();

            let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() else {
                panic!("expected Grace build");
            };
            let readers = readers.acquire().unwrap();
            let reader = readers.partitions.iter().flatten().next().unwrap();
            let estimate = estimate_hash_table_bytes(
                reader.file_bytes() as usize,
                reader.row_count() as usize,
                1,
            );
            let budget = (ctx.memory_manager().spill_trigger_bytes() * 3 / 4).max(64 * 1024);
            assert_eq!(estimate > budget, kind == JoinKind::Left);
            if kind == JoinKind::Left {
                assert!(
                    reader.block_count() > 1,
                    "skew fixture should span build blocks"
                );
            }
            drop(readers);

            let mut expected: Vec<_> = right_rows
                .into_iter()
                .map(|right_row| [probe_rows[0].clone(), right_row].concat())
                .collect();
            if kind == JoinKind::Left {
                expected.push(vec![left_key, Value::Null, Value::Null, Value::Null]);
            }
            assert_grace_output(
                || {
                    HashJoinProbeOp::new(
                        Arc::clone(&state),
                        kind,
                        vec![grace_test_key(left_type)],
                        (kind == JoinKind::Left).then(|| VecExpr::Column {
                            index: 1,
                            name: "qualifies".into(),
                            data_type: DataType::Bool,
                        }),
                        Arc::clone(&output_schema),
                        Arc::clone(&output_schema),
                    )
                },
                &probe,
                &expected,
                &ctx,
            );
            drop(state);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }
    }
}

#[test]
fn grace_repartition_empty_child_output_is_bounded() {
    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("id", DataType::Int64, false),
    ]);
    let output = arrow_schema_from_types(&[
        ("left_k", DataType::Int64, false),
        ("left_id", DataType::Int64, false),
        ("right_k", DataType::Int64, true),
        ("right_id", DataType::Int64, true),
    ]);
    for target in [3, 17] {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let config = ExecutionConfig {
            target_batch_size: target,
            memory_limit_bytes: 128 * 1024,
            ..ExecutionConfig::default()
        };
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let mut state = HashJoinState::new(
            Arc::clone(&schema),
            vec![grace_test_key(DataType::Int64)],
            vec![false],
        );
        state.hasher = PartitionHasher::from_seed(23);
        let sub_hasher = state.hasher.next_depth(1);
        let part_count = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());
        let part_budget = (ctx.memory_manager().spill_trigger_bytes() * 3 / 4).max(64 * 1024);
        let child_count = choose_partition_count(part_budget);
        let mut keys = [None; 3];
        let mut encoded = Vec::new();
        for key in 0..10_000 {
            encoded.clear();
            encode_join_key_value(&Value::Int64(key), false, &mut encoded);
            if state.hasher.partition_of(&encoded, part_count) == 0 {
                let child = sub_hasher.partition_of(&encoded, child_count);
                if let Some(slot) = keys.get_mut(child) {
                    slot.get_or_insert(key);
                }
            }
            if keys.iter().all(Option::is_some) {
                break;
            }
        }
        let [first, second, empty] = keys.map(Option::unwrap);
        let state = Arc::new(state);
        let build_rows: Vec<_> = [first, second]
            .into_iter()
            .flat_map(|key| (0..620).map(move |id| vec![Value::Int64(key), Value::Int64(id)]))
            .collect();
        let build = rows_to_record_batch(&schema, &build_rows).unwrap();
        state
            .spill_build_batches(&[build], false, false, &ctx)
            .unwrap();
        HashJoinBuildSink::new(Arc::clone(&state))
            .finalize(&ctx)
            .unwrap();

        let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() else {
            panic!("expected Grace build");
        };
        let roots = readers.acquire().unwrap();
        let reader = roots.partitions[0].as_ref().unwrap();
        assert!(
            estimate_hash_table_bytes(reader.file_bytes() as usize, build_rows.len(), 1)
                > part_budget
        );
        drop(roots);

        let mut probe_rows: Vec<_> = (0..90)
            .map(|id| vec![Value::Int64(empty), Value::Int64(id)])
            .collect();
        let mut expected: Vec<_> = probe_rows
            .iter()
            .map(|row| [row.clone(), vec![Value::Null, Value::Null]].concat())
            .collect();
        probe_rows.push(vec![Value::Int64(first), Value::Int64(90)]);
        expected.extend(
            build_rows[..620]
                .iter()
                .map(|row| [probe_rows[90].clone(), row.clone()].concat()),
        );
        let probe = rows_to_record_batch(&schema, &probe_rows).unwrap();
        assert_grace_output(
            || {
                HashJoinProbeOp::new(
                    Arc::clone(&state),
                    JoinKind::Left,
                    vec![grace_test_key(DataType::Int64)],
                    None,
                    Arc::clone(&output),
                    Arc::clone(&output),
                )
            },
            &probe,
            &expected,
            &ctx,
        );
        drop(state);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }
}

#[test]
fn recursive_probe_repartition_writes_from_its_workspace_under_a_competitor() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("id", DataType::Int64, false),
    ]);
    let output = arrow_schema_from_types(&[
        ("left_k", DataType::Int64, false),
        ("left_id", DataType::Int64, false),
        ("right_k", DataType::Int64, false),
        ("right_id", DataType::Int64, false),
    ]);
    for withheld in [false, true] {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let config = ExecutionConfig {
            target_batch_size: 64,
            memory_limit_bytes: 128 * 1024,
            ..ExecutionConfig::default()
        };
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let mut state = HashJoinState::new(
            Arc::clone(&schema),
            vec![grace_test_key(DataType::Int64)],
            vec![false],
        );
        state.hasher = PartitionHasher::from_seed(23);
        let sub_hasher = state.hasher.next_depth(1);
        let part_count = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());
        let part_budget = (ctx.memory_manager().spill_trigger_bytes() * 3 / 4).max(64 * 1024);
        let child_count = choose_partition_count(part_budget);
        // Three keys in root partition 0 that open three different child partitions,
        // the last without any build rows.
        let mut keys = [None; 3];
        let mut encoded = Vec::new();
        for key in 0..10_000 {
            encoded.clear();
            encode_join_key_value(&Value::Int64(key), false, &mut encoded);
            if state.hasher.partition_of(&encoded, part_count) == 0 {
                let child = sub_hasher.partition_of(&encoded, child_count);
                if let Some(slot) = keys.get_mut(child) {
                    slot.get_or_insert(key);
                }
            }
            if keys.iter().all(Option::is_some) {
                break;
            }
        }
        let [first, second, empty] = keys.map(Option::unwrap);
        let state = Arc::new(state);
        let build_rows: Vec<_> = [first, second]
            .into_iter()
            .flat_map(|key| (0..620).map(move |id| vec![Value::Int64(key), Value::Int64(id)]))
            .collect();
        let build = rows_to_record_batch(&schema, &build_rows).unwrap();
        state
            .spill_build_batches(&[build], false, false, &ctx)
            .unwrap();
        HashJoinBuildSink::new(Arc::clone(&state))
            .finalize(&ctx)
            .unwrap();

        let probe_rows: Vec<_> = [first, empty, second, first, second, empty]
            .into_iter()
            .enumerate()
            .map(|(id, key)| vec![Value::Int64(key), Value::Int64(id as i64)])
            .collect();
        let mut expected: Vec<_> = probe_rows
            .iter()
            .flat_map(|probe| {
                build_rows
                    .iter()
                    .filter(move |build| build[0] == probe[0])
                    .map(move |build| [probe.clone(), build.clone()].concat())
            })
            .collect();
        let ints = |row: &Vec<Value>| -> Vec<i64> {
            row.iter()
                .map(|value| match value {
                    Value::Int64(value) => *value,
                    other => panic!("unexpected {other:?}"),
                })
                .collect()
        };
        expected.sort_by_key(ints);
        let probe = rows_to_record_batch(&schema, &probe_rows).unwrap();

        let memory = Arc::clone(ctx.memory_manager());
        let spill = Arc::clone(ctx.spill_manager());
        let competitor = Rc::new(RefCell::new(memory.reserve("competitor", None)));
        let events = Rc::new(RefCell::new(Vec::new()));
        let spill_before_funding = Rc::new(RefCell::new(None));
        let previous = PROBE_REPARTITION_HOOK.with(|slot| {
            let (competitor, events, files, memory, spill) = (
                Rc::clone(&competitor),
                Rc::clone(&events),
                Rc::clone(&spill_before_funding),
                Arc::clone(&memory),
                Arc::clone(&spill),
            );
            slot.borrow_mut().replace(Box::new(move |point| {
                events.borrow_mut().push(point);
                let claim = match point {
                    ProbeRepartitionPoint::BeforeFunding => withheld,
                    ProbeRepartitionPoint::Funded => true,
                    ProbeRepartitionPoint::Scattered => {
                        competitor.borrow_mut().release_all();
                        false
                    }
                };
                if claim {
                    *files.borrow_mut() =
                        Some((spill.total_files_created(), spill.total_bytes_spilled()));
                    let mut competitor = competitor.borrow_mut();
                    competitor.try_grow(memory.available_bytes()).unwrap();
                    assert!(competitor.try_grow(1).is_err());
                }
            }) as Box<dyn FnMut(ProbeRepartitionPoint)>)
        });
        assert!(previous.is_none());

        let op = HashJoinProbeOp::new(
            Arc::clone(&state),
            JoinKind::Inner,
            vec![grace_test_key(DataType::Int64)],
            None,
            Arc::clone(&output),
            Arc::clone(&output),
        );
        let mut local = op.init_local(&ctx).unwrap();
        let mut rows = Vec::new();
        let mut emit = |batch: ExecBatch| {
            batch.append_rows(&mut rows)?;
            Ok(true)
        };
        let result = op
            .process(ExecBatch::new(probe), &mut local, &ctx, &mut emit)
            .and_then(|_| {
                while op.flush_next(&mut local, &ctx, &mut emit)? == FlushStatus::More {}
                Ok(())
            });
        PROBE_REPARTITION_HOOK.with(|slot| slot.borrow_mut().take());
        let events = events.borrow().clone();
        if withheld {
            // The mandatory routing and write workspace is refused before the block is
            // routed or any child probe file is opened.
            assert!(
                matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                "{result:?}"
            );
            assert_eq!(events, [ProbeRepartitionPoint::BeforeFunding]);
            assert_eq!(
                Some((spill.total_files_created(), spill.total_bytes_spilled())),
                *spill_before_funding.borrow()
            );
            assert!(rows.is_empty());
        } else {
            result.unwrap();
            assert!(!events.is_empty());
            assert_eq!(
                events,
                events
                    .chunks(3)
                    .flat_map(|_| [
                        ProbeRepartitionPoint::BeforeFunding,
                        ProbeRepartitionPoint::Funded,
                        ProbeRepartitionPoint::Scattered,
                    ])
                    .collect::<Vec<_>>()
            );
            rows.sort_by_key(ints);
            assert_eq!(rows, expected);
        }
        drop((op, local, state, competitor));
        assert_eq!(spill.active_file_count(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }
}

/// Every sampled admission refusal and run-file write failure across the build sink,
/// the Grace partitions and the probe either leaves the exact join result or fails
/// cleanly: `MemoryLimitExceeded` or the write error, zero memory and zero files.
#[test]
fn hash_join_refusal_or_write_failure_at_each_boundary_is_exact_or_clean() {
    use std::collections::BTreeMap;

    use crate::exec::spill::memory::{
        act_at_nth_admission, record_admission_labels, refuse_nth_admission,
    };
    use crate::exec::spill::run_file::{count_run_writes, fail_run_write_after};

    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("payload", DataType::VarChar, false),
    ]);
    let output = arrow_schema_from_types(&[
        ("left_k", DataType::Int64, false),
        ("left_payload", DataType::VarChar, false),
        ("right_k", DataType::Int64, true),
        ("right_payload", DataType::VarChar, true),
    ]);
    let row = |key: i64, tag: &str| {
        vec![
            Value::Int64(key),
            Value::VarChar(format!("{tag}{key:05}{}", "x".repeat(180))),
        ]
    };
    let build: Vec<_> = (0..1200)
        .map(|i| row(i % 400, &format!("b{}", i / 400)))
        .collect();
    let probe: Vec<_> = (-60..540).map(|key| row(key, "p")).collect();
    let batches = |rows: &[Vec<Value>]| -> Vec<ExecBatch> {
        rows.chunks(100)
            .map(|chunk| ExecBatch::new(rows_to_record_batch(&schema, chunk).unwrap()))
            .collect()
    };
    let config = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        target_batch_size: 64,
        ..ExecutionConfig::default()
    };
    let run = |ctx: &ExecContext<'_>| -> Result<Vec<Vec<Value>>> {
        let mut state = HashJoinState::new(
            Arc::clone(&schema),
            vec![grace_test_key(DataType::Int64)],
            vec![false],
        );
        state.hasher = PartitionHasher::from_seed(41);
        let state = Arc::new(state);
        let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false);
        let mut local = sink.init_local(ctx)?;
        for batch in batches(&build) {
            sink.consume(batch, &mut local, ctx)?;
        }
        sink.combine(local, ctx)?;
        sink.finalize(ctx)?;
        let op = HashJoinProbeOp::new(
            state,
            JoinKind::Left,
            vec![grace_test_key(DataType::Int64)],
            None,
            Arc::clone(&output),
            Arc::clone(&output),
        );
        let mut local = op.init_local(ctx)?;
        let mut rows = Vec::new();
        let mut emit = |batch: ExecBatch| {
            batch.append_rows(&mut rows)?;
            Ok(true)
        };
        for batch in batches(&probe) {
            op.process(batch, &mut local, ctx, &mut emit)?;
        }
        while op.flush_next(&mut local, ctx, &mut emit)? == FlushStatus::More {}
        drop((op, local, sink));
        rows.sort_by_key(|row| format!("{row:?}"));
        Ok(rows)
    };
    let fresh = |check: &mut dyn FnMut(&ExecContext<'_>)| {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        check(&ctx);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    };

    let mut expected = Vec::new();
    let mut labels = Vec::new();
    let mut writes = 0;
    fresh(&mut |ctx| {
        let ((rows, recorded), count) = count_run_writes(|| record_admission_labels(|| run(ctx)));
        expected = rows.unwrap();
        labels = recorded;
        writes = count;
        assert!(
            ctx.stats.snapshot().bytes_spilled > 0,
            "the build must spill"
        );
    });
    assert_eq!(expected.len(), 1200 + 200);

    let mut occurrences: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (nth, label) in labels.iter().enumerate() {
        occurrences.entry(label).or_default().push(nth);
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
    let mut outcomes: BTreeMap<&str, [usize; 2]> = BTreeMap::new();
    for &nth in &selected {
        fresh(&mut |ctx| {
            let (result, fired) = refuse_nth_admission(nth, || run(ctx));
            assert_eq!(fired, Some(labels[nth]), "admission {nth}");
            let entry = outcomes.entry(labels[nth]).or_default();
            match result {
                Ok(rows) => {
                    entry[0] += 1;
                    assert!(
                        rows == expected,
                        "admission {nth} ({}) changed rows",
                        labels[nth]
                    );
                }
                Err(Error::MemoryLimitExceeded { .. }) => entry[1] += 1,
                Err(error) => panic!("admission {nth} ({}): {error}", labels[nth]),
            }
        });
    }
    eprintln!("admissions={} outcomes={outcomes:?}", labels.len());

    // Writes fail from the chosen one onwards, as on a failed device.
    assert!(writes > 2);
    let mut failed = 0;
    for write in (0..writes)
        .step_by(writes.div_ceil(24).max(1))
        .chain([writes - 1])
    {
        fresh(&mut |ctx| match fail_run_write_after(write, || run(ctx)) {
            Err(error) if error.to_string().contains("injected run write failure") => {
                failed += 1;
            }
            other => panic!("write {write}: {other:?}"),
        });
    }
    eprintln!("writes={writes} failed={failed}");

    // Cancellation just before each sampled admission ends the query with `Cancelled`
    // and releases everything, or arrives after the last check and leaves exact rows.
    let mut cancelled_runs = 0;
    for &nth in &selected {
        let stats = AtomicExecutionStats::default();
        let cancelled = Arc::new(AtomicBool::new(false));
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let flag = Arc::clone(&cancelled);
        let (result, fired) = act_at_nth_admission(
            nth,
            move || flag.store(true, AtomicOrdering::Release),
            || run(&ctx),
        );
        assert_eq!(fired, Some(labels[nth]), "admission {nth}");
        match result {
            Ok(rows) => assert!(rows == expected, "cancel at {nth} changed rows"),
            Err(Error::Cancelled) => cancelled_runs += 1,
            Err(error) => panic!("cancel at {nth} ({}): {error}", labels[nth]),
        }
        assert_eq!(ctx.memory_manager().used_bytes(), 0, "cancel at {nth}");
        assert_eq!(
            ctx.spill_manager().active_file_count(),
            0,
            "cancel at {nth}"
        );
    }
    eprintln!(
        "cancellation points={} cancelled={cancelled_runs}",
        selected.len()
    );
    assert!(cancelled_runs * 2 > selected.len());
}

/// A1.3.3 with four real build workers. Workers stage into one shared build under its
/// lock, so the one-worker sweep already reaches every admission; this adds contention.
/// Four threads start together, and one of them is refused at a sampled admission of its
/// own, fails from a sampled run write, or cancels the query there. Whatever the
/// interleaving, the join returns the exact rows or a clean error, every fired build
/// refusal recovers, and nothing is left charged or on disk.
#[test]
fn four_build_workers_refusal_write_failure_or_cancellation_is_exact_or_clean() {
    use std::sync::Barrier;

    use crate::exec::spill::memory::{
        act_at_nth_admission, record_admission_labels, refuse_nth_admission,
    };
    use crate::exec::spill::run_file::{count_run_writes, fail_run_write_after};

    #[derive(Clone, Copy, Debug)]
    enum Fault {
        Refuse(usize),
        FailWrite(usize),
        Cancel(usize),
    }
    const WORKERS: usize = 4;

    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("payload", DataType::VarChar, false),
    ]);
    let output = arrow_schema_from_types(&[
        ("left_k", DataType::Int64, false),
        ("left_payload", DataType::VarChar, false),
        ("right_k", DataType::Int64, true),
        ("right_payload", DataType::VarChar, true),
    ]);
    let row = |key: i64, tag: &str| {
        vec![
            Value::Int64(key),
            Value::VarChar(format!("{tag}{key:05}{}", "x".repeat(180))),
        ]
    };
    let build: Vec<_> = (0..1200)
        .map(|i| row(i % 400, &format!("b{}", i / 400)))
        .collect();
    let probe: Vec<_> = (-60..540).map(|key| row(key, "p")).collect();
    let batches = |rows: &[Vec<Value>], size: usize| -> Vec<ExecBatch> {
        rows.chunks(size)
            .map(|chunk| ExecBatch::new(rows_to_record_batch(&schema, chunk).unwrap()))
            .collect()
    };
    let config = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        target_batch_size: 64,
        ..ExecutionConfig::default()
    };
    // Returns the rows, and per worker its admission labels, run writes and fired label.
    type WorkerReport = (Vec<&'static str>, usize, Option<&'static str>);
    let run = |ctx: &ExecContext<'_>,
               cancel: &Arc<AtomicBool>,
               target: usize,
               fault: Option<Fault>|
     -> (Result<Vec<Vec<Value>>>, Vec<WorkerReport>) {
        let mut state = HashJoinState::new(
            Arc::clone(&schema),
            vec![grace_test_key(DataType::Int64)],
            vec![false],
        );
        state.hasher = PartitionHasher::from_seed(41);
        let state = Arc::new(state);
        let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false);
        let mut assigned: Vec<Vec<ExecBatch>> = (0..WORKERS).map(|_| Vec::new()).collect();
        for (index, batch) in batches(&build, 25).into_iter().enumerate() {
            assigned[index % WORKERS].push(batch);
        }
        let barrier = Barrier::new(WORKERS);
        let (sink_ref, barrier) = (&sink, &barrier);
        let joined: Vec<(Result<HashJoinBuildLocal>, WorkerReport)> = std::thread::scope(|scope| {
            let handles: Vec<_> = assigned
                .into_iter()
                .enumerate()
                .map(|(worker, own)| {
                    scope.spawn(move || {
                        let consume = || -> Result<HashJoinBuildLocal> {
                            let mut local = sink_ref.init_local(ctx)?;
                            barrier.wait();
                            for batch in own {
                                sink_ref.consume(batch, &mut local, ctx)?;
                            }
                            Ok(local)
                        };
                        let (((result, labels), writes), fired) = match (worker == target)
                            .then_some(fault)
                            .flatten()
                        {
                            None => (count_run_writes(|| record_admission_labels(consume)), None),
                            Some(Fault::Refuse(nth)) => {
                                let (value, fired) = refuse_nth_admission(nth, consume);
                                (((value, Vec::new()), 0), fired)
                            }
                            Some(Fault::FailWrite(write)) => (
                                ((fail_run_write_after(write, consume), Vec::new()), 0),
                                None,
                            ),
                            Some(Fault::Cancel(nth)) => {
                                let flag = Arc::clone(cancel);
                                let (value, fired) = act_at_nth_admission(
                                    nth,
                                    move || flag.store(true, AtomicOrdering::Release),
                                    consume,
                                );
                                (((value, Vec::new()), 0), fired)
                            }
                        };
                        (result, (labels, writes, fired))
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let mut reports = Vec::with_capacity(WORKERS);
        let mut locals = Vec::with_capacity(WORKERS);
        let mut first_error = None;
        for (result, report) in joined {
            reports.push(report);
            match result {
                Ok(local) => locals.push(local),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        let rows = (|| {
            if let Some(error) = first_error {
                return Err(error);
            }
            for local in locals {
                sink.combine(local, ctx)?;
            }
            sink.finalize(ctx)?;
            let op = HashJoinProbeOp::new(
                Arc::clone(&state),
                JoinKind::Left,
                vec![grace_test_key(DataType::Int64)],
                None,
                Arc::clone(&output),
                Arc::clone(&output),
            );
            let mut local = op.init_local(ctx)?;
            let mut rows = Vec::new();
            let mut emit = |batch: ExecBatch| {
                batch.append_rows(&mut rows)?;
                Ok(true)
            };
            for batch in batches(&probe, 100) {
                op.process(batch, &mut local, ctx, &mut emit)?;
            }
            while op.flush_next(&mut local, ctx, &mut emit)? == FlushStatus::More {}
            drop((op, local));
            rows.sort_by_key(|row| format!("{row:?}"));
            Ok(rows)
        })();
        drop((sink, state));
        (rows, reports)
    };
    let fresh = |fault: Option<(usize, Fault)>| {
        let stats = AtomicExecutionStats::default();
        let cancelled = Arc::new(AtomicBool::new(false));
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let (target, fault) = fault.map_or((usize::MAX, None), |(w, f)| (w, Some(f)));
        let result = run(&ctx, &cancelled, target, fault);
        assert_eq!(ctx.memory_manager().used_bytes(), 0, "{fault:?}");
        assert_eq!(ctx.spill_manager().active_file_count(), 0, "{fault:?}");
        assert!(ctx.stats.snapshot().bytes_spilled > 0 || fault.is_some());
        result
    };

    let (rows, reports) = fresh(None);
    let expected = rows.unwrap();
    assert_eq!(expected.len(), 1200 + 200);
    let sample = |count: usize| -> Vec<usize> {
        let mut points: Vec<usize> = (0..8)
            .map(|step| step * count.saturating_sub(1) / 7)
            .collect();
        points.dedup();
        points
    };
    let (mut refused, mut recovered, mut failed_writes, mut cancelled_runs) = (0, 0, 0, 0);
    let mut runs = 0;
    for (worker, (labels, writes, _)) in reports.iter().enumerate() {
        assert!(!labels.is_empty(), "worker {worker} admitted nothing");
        for nth in sample(labels.len()) {
            runs += 1;
            let (result, reports) = fresh(Some((worker, Fault::Refuse(nth))));
            let fired = reports[worker].2;
            match result {
                Ok(rows) => {
                    assert!(rows == expected, "refusal {nth} on worker {worker}");
                    if fired.is_some() {
                        refused += 1;
                        recovered += 1;
                    }
                }
                Err(error) => {
                    panic!("worker {worker} refused at {nth} ({fired:?}) ended the query: {error}")
                }
            }
        }
        for write in sample(*writes).into_iter().filter(|_| *writes > 0) {
            runs += 1;
            match fresh(Some((worker, Fault::FailWrite(write)))).0 {
                Ok(rows) => assert!(rows == expected, "write {write} on worker {worker}"),
                // A sibling that next writes to the shared partition reports the poisoned
                // writer, which may be the error the query returns.
                Err(error)
                    if error.to_string().contains("injected run write failure")
                        || error
                            .to_string()
                            .contains("poisoned after a prior write error") =>
                {
                    failed_writes += 1;
                }
                Err(error) => panic!("write {write} on worker {worker}: {error}"),
            }
        }
        for nth in sample(labels.len()) {
            runs += 1;
            match fresh(Some((worker, Fault::Cancel(nth)))).0 {
                Ok(rows) => assert!(rows == expected, "cancel {nth} on worker {worker}"),
                Err(Error::Cancelled) => cancelled_runs += 1,
                Err(error) => panic!("cancel {nth} on worker {worker}: {error}"),
            }
        }
    }
    eprintln!(
        "runs={runs} admissions={:?} writes={:?} refused={refused} recovered={recovered} \
         failed_writes={failed_writes} cancelled={cancelled_runs}",
        reports.iter().map(|r| r.0.len()).collect::<Vec<_>>(),
        reports.iter().map(|r| r.1).collect::<Vec<_>>(),
    );
    assert!(refused > 0 && failed_writes > 0 && cancelled_runs > 0);
}

#[test]
fn hash_join_skewed_many_to_many_streams_and_early_stops_under_limit() {
    use crate::exec::pipeline::LimitOffsetOp;

    let l_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("l_id", DataType::Int64, false),
    ]);
    let r_schema = arrow_schema_from_types(&[
        ("rk", DataType::Int64, false),
        ("r_id", DataType::Int64, false),
    ]);
    let combined_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("l_id", DataType::Int64, false),
        ("rk", DataType::Int64, false),
        ("r_id", DataType::Int64, false),
    ]);

    // 5,000 x 5,000 = 25,000,000 potential pairs on a single skewed key.
    let left_rows: Vec<Vec<Value>> = (0..5_000i64)
        .map(|i| vec![Value::Int64(1), Value::Int64(i)])
        .collect();
    let right_rows: Vec<Vec<Value>> = (0..5_000i64)
        .map(|i| vec![Value::Int64(1), Value::Int64(i)])
        .collect();
    let left_batch = ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap());
    let right_batch = ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap());

    let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "lk".into(),
        data_type: DataType::Int64,
    })];
    let rk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "rk".into(),
        data_type: DataType::Int64,
    })];

    let state = Arc::new(HashJoinState::new(Arc::clone(&r_schema), rk, vec![false]));
    let p_build = Pipeline::new(
        "skew_build",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![right_batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
    );
    let spy = Arc::new(BatchSpyStats::new());
    let out_buf = Arc::new(ResultBuffer::new());
    let p_probe = Pipeline::new(
        "skew_probe",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![left_batch])),
        vec![
            crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                state,
                JoinKind::Inner,
                lk,
                None,
                Arc::clone(&combined_schema),
                Arc::clone(&combined_schema),
            )),
            crate::exec::pipeline::BoxedOp::new(BatchSpyOp {
                stats: Arc::clone(&spy),
            }),
            crate::exec::pipeline::BoxedOp::new(LimitOffsetOp::new(Some(3), 0)),
        ],
        crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
    );

    let cfg = ExecutionConfig {
        target_batch_size: 16,
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipelines(&[p_build, p_probe], &ctx).unwrap();

    let mut rows = Vec::new();
    for b in out_buf.take_batches() {
        b.append_rows(&mut rows).unwrap();
    }
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(0),
            ],
            vec![
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(1),
            ],
            vec![
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(2),
            ],
        ]
    );
    assert_eq!(
        spy.batches(),
        1,
        "HashJoinProbeOp must stop after emitting 1 chunk under LIMIT 3"
    );
    assert_eq!(spy.max_rows(), 16);
}

#[test]
fn nested_loop_join_2d_tiling_and_early_stop() {
    use crate::exec::pipeline::LimitOffsetOp;

    let l_schema = arrow_schema_from_types(&[("l", DataType::Int64, false)]);
    let r_schema = arrow_schema_from_types(&[("r", DataType::Int64, false)]);
    let combined_schema =
        arrow_schema_from_types(&[("l", DataType::Int64, false), ("r", DataType::Int64, true)]);
    let mark_schema =
        arrow_schema_from_types(&[("l", DataType::Int64, false), ("m", DataType::Bool, true)]);

    let left_rows: Vec<Vec<Value>> = (0..200i64).map(|i| vec![Value::Int64(i)]).collect();
    let right_rows: Vec<Vec<Value>> = (0..200i64).map(|i| vec![Value::Int64(i)]).collect();
    let left_batch = ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap());
    let right_batch = ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap());

    let state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
    let p_build = Pipeline::new(
        "nlj_2d_build",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![right_batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(&state))),
    );
    let cfg = ExecutionConfig {
        target_batch_size: 16,
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipelines(&[p_build], &ctx).unwrap();

    // 1. Inner join with n_right = 200 > target_batch_size = 16 under LIMIT 5.
    let spy = Arc::new(BatchSpyStats::new());
    let out_buf = Arc::new(ResultBuffer::new());
    let p_inner = Pipeline::new(
        "nlj_2d_inner",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
            left_batch.clone(),
        ])),
        vec![
            crate::exec::pipeline::BoxedOp::new(NestedLoopJoinProbeOp::new(
                Arc::clone(&state),
                JoinKind::Inner,
                None,
                Arc::clone(&combined_schema),
                Arc::clone(&combined_schema),
            )),
            crate::exec::pipeline::BoxedOp::new(BatchSpyOp {
                stats: Arc::clone(&spy),
            }),
            crate::exec::pipeline::BoxedOp::new(LimitOffsetOp::new(Some(5), 0)),
        ],
        crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
    );
    execute_pipelines(&[p_inner], &ctx).unwrap();
    let mut inner_rows = Vec::new();
    for b in out_buf.take_batches() {
        b.append_rows(&mut inner_rows).unwrap();
    }
    assert_eq!(inner_rows.len(), 5);
    assert_eq!(
        spy.batches(),
        1,
        "NLJ must flush after 16 pairs and stop immediately under LIMIT 5"
    );
    assert!(spy.max_rows() <= 16);

    // 2. Left, Single, Mark { is_in: false | true } with equality predicate `l = r` on 200x200.
    let eq_on = VecExpr::from_bound(&BoundExpr::Binary {
        left: Box::new(BoundExpr::ColumnRef {
            index: 0,
            name: "l".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Eq,
        right: Box::new(BoundExpr::ColumnRef {
            index: 1,
            name: "r".into(),
            data_type: DataType::Int64,
        }),
    });
    for (kind, out_schema) in [
        (JoinKind::Left, Arc::clone(&combined_schema)),
        (JoinKind::Single, Arc::clone(&combined_schema)),
        (JoinKind::Mark { is_in: false }, Arc::clone(&mark_schema)),
        (JoinKind::Mark { is_in: true }, Arc::clone(&mark_schema)),
    ] {
        let spy = Arc::new(BatchSpyStats::new());
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "nlj_2d_kind",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![
                crate::exec::pipeline::BoxedOp::new(NestedLoopJoinProbeOp::new(
                    Arc::clone(&state),
                    kind,
                    Some(eq_on.clone()),
                    Arc::clone(&combined_schema),
                    out_schema,
                )),
                crate::exec::pipeline::BoxedOp::new(BatchSpyOp {
                    stats: Arc::clone(&spy),
                }),
            ],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p], &ctx).unwrap();
        let batches = out_buf.take_batches();
        let total: usize = batches.iter().map(ExecBatch::num_rows).sum();
        assert_eq!(total, 200, "unexpected total rows for {kind:?}");
        assert!(
            spy.max_rows() <= 16,
            "batch exceeded target_batch_size for {kind:?}: {}",
            spy.max_rows()
        );
        assert!(
            spy.batches() >= 13,
            "expected chunked emission for {kind:?}, got {} batches",
            spy.batches()
        );
    }
}

fn wide_key_batch(schema: &SchemaRef, keys: impl Iterator<Item = i64>, pad: usize) -> ExecBatch {
    let rows: Vec<Vec<Value>> = keys
        .map(|k| vec![Value::Int64(k), Value::VarChar("w".repeat(pad))])
        .collect();
    ExecBatch::new(rows_to_record_batch(schema, &rows).unwrap())
}

/// `F-014`/`F-003`: wide probe outputs are cut by bytes, not only rows, and every output
/// carries its own charge.
#[test]
fn hash_join_probe_outputs_are_byte_bounded_and_charged() {
    let l_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("lp", DataType::VarChar, false),
    ]);
    let r_schema = arrow_schema_from_types(&[
        ("rk", DataType::Int64, false),
        ("rp", DataType::VarChar, false),
    ]);
    let out_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("lp", DataType::VarChar, false),
        ("rk", DataType::Int64, false),
        ("rp", DataType::VarChar, false),
    ]);
    let col = |name: &str| VecExpr::Column {
        index: 0,
        name: name.into(),
        data_type: DataType::Int64,
    };
    let cfg = ExecutionConfig {
        memory_limit_bytes: 64 * 1024 * 1024,
        target_batch_size: 4096,
        target_batch_bytes: 16 * 1024,
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let budget = join_byte_budget(&ctx);
    assert_eq!(budget, 16 * 1024);

    let state = Arc::new(HashJoinState::new(
        Arc::clone(&r_schema),
        vec![col("rk")],
        vec![false],
    ));
    let build =
        Pipeline::new(
            "wide_hj_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                wide_key_batch(&r_schema, std::iter::repeat_n(1, 4), 2048),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
        );
    execute_pipelines(&[build], &ctx).unwrap();

    for kind in [JoinKind::Inner, JoinKind::Left] {
        let op = HashJoinProbeOp::new(
            Arc::clone(&state),
            kind,
            vec![col("lk")],
            None,
            Arc::clone(&out_schema),
            Arc::clone(&out_schema),
        );
        let mut local = op.init_local(&ctx).unwrap();
        let mut outputs = Vec::new();
        op.process(
            wide_key_batch(&l_schema, std::iter::repeat_n(1, 64), 2048),
            &mut local,
            &ctx,
            &mut |out| {
                outputs.push(out);
                Ok(true)
            },
        )
        .unwrap();
        while op
            .flush_next(&mut local, &ctx, &mut |out| {
                outputs.push(out);
                Ok(true)
            })
            .unwrap()
            != FlushStatus::Done
        {}
        let total: usize = outputs.iter().map(ExecBatch::num_rows).sum();
        assert_eq!(total, 256, "{kind:?}");
        assert!(outputs.len() > 16, "{kind:?}: {} outputs", outputs.len());
        for out in &outputs {
            let bytes = crate::exec::spill::logical_exec_batch_bytes(out);
            let row = bytes / out.num_rows();
            assert!(bytes <= budget + row, "{kind:?}: {bytes} bytes > {budget}");
            assert!(out.is_charged_or_pinned(), "{kind:?}: uncharged output");
        }
        let used = ctx.memory_manager().used_bytes();
        drop(outputs);
        assert!(ctx.memory_manager().used_bytes() < used, "{kind:?}");
    }
}

/// Build workers share one staging area, so their combined staged bytes spill before any
/// worker admits a batch past the spill trigger.
#[test]
fn hash_join_build_workers_share_staging_below_trigger() {
    let schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("p", DataType::VarChar, false),
    ]);
    let cfg = ExecutionConfig {
        memory_limit_bytes: 512 * 1024,
        worker_threads: 2,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let state = Arc::new(HashJoinState::new(
        Arc::clone(&schema),
        vec![VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        }],
        vec![false],
    ));
    let sink = HashJoinBuildSink::new(Arc::clone(&state));
    let trigger = ctx.memory_manager().spill_trigger_bytes();
    std::thread::scope(|scope| {
        for worker in 0..2i64 {
            let (sink, ctx, state, schema) = (&sink, &ctx, &state, &schema);
            scope.spawn(move || {
                let mut local = sink.init_local(ctx).unwrap();
                for i in 0..24i64 {
                    let start = (worker * 24 + i) * 32;
                    sink.consume(
                        wide_key_batch(schema, start..start + 32, 512),
                        &mut local,
                        ctx,
                    )
                    .unwrap();
                    let staged = state.staged.lock().unwrap().bytes;
                    assert!(staged <= trigger, "staged {staged} > trigger {trigger}");
                }
                sink.combine(local, ctx).unwrap();
            });
        }
    });
    assert!(
        state.spilled_flag.load(AtomicOrdering::Acquire),
        "48 x 32 wide rows must exceed the trigger"
    );
    assert!(
        ctx.memory_manager().peak_bytes() <= cfg.memory_limit_bytes,
        "peak {} > limit",
        ctx.memory_manager().peak_bytes()
    );
    sink.finalize(&ctx).unwrap();
    assert!(state.is_spilled());
    drop((sink, state));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn join_final_outputs_are_chunked_for_all_kinds_when_left_exceeds_target_batch_size() {
    let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, true)]);
    let r_schema = arrow_schema_from_types(&[("rk", DataType::Int64, true)]);
    let combined_schema =
        arrow_schema_from_types(&[("lk", DataType::Int64, true), ("rk", DataType::Int64, true)]);
    let mark_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, true),
        ("mark", DataType::Bool, true),
    ]);

    // n_left = 50, right has only even keys 0, 2, ..., 28 (15 matches, 35 unmatched).
    let left_rows: Vec<Vec<Value>> = (0..50i64).map(|i| vec![Value::Int64(i)]).collect();
    let right_rows: Vec<Vec<Value>> = (0..30i64)
        .step_by(2)
        .map(|i| vec![Value::Int64(i)])
        .collect();
    let left_batch = ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap());
    let right_batch = ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap());

    let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "lk".into(),
        data_type: DataType::Int64,
    })];
    let rk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "rk".into(),
        data_type: DataType::Int64,
    })];

    let cfg = ExecutionConfig {
        target_batch_size: 16,
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let hj_state = Arc::new(HashJoinState::new(Arc::clone(&r_schema), rk, vec![false]));
    let p_build = Pipeline::new(
        "chunk_hj_build",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
            right_batch.clone(),
        ])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&hj_state))),
    );
    execute_pipelines(&[p_build], &ctx).unwrap();

    let cases = [
        (JoinKind::Left, Arc::clone(&combined_schema), 50usize),
        (JoinKind::Semi, Arc::clone(&l_schema), 15usize),
        (JoinKind::Anti, Arc::clone(&l_schema), 35usize),
        (JoinKind::Single, Arc::clone(&combined_schema), 50usize),
        (
            JoinKind::Mark { is_in: false },
            Arc::clone(&mark_schema),
            50usize,
        ),
        (
            JoinKind::Mark { is_in: true },
            Arc::clone(&mark_schema),
            50usize,
        ),
    ];

    for (kind, out_schema, expected_rows) in cases {
        let out_buf = Arc::new(ResultBuffer::new());
        let p_probe = Pipeline::new(
            "chunk_hj_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                Arc::clone(&hj_state),
                kind,
                lk.clone(),
                None,
                Arc::clone(&combined_schema),
                Arc::clone(&out_schema),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p_probe], &ctx).unwrap();
        let batches = out_buf.take_batches();
        let mut total = 0usize;
        for b in &batches {
            assert!(
                b.num_rows() <= 16,
                "HashJoin {kind:?} emitted unchunked batch of {} rows (> 16)",
                b.num_rows()
            );
            total += b.num_rows();
        }
        assert_eq!(total, expected_rows, "HashJoin {kind:?} row count mismatch");
    }

    // Also check empty right side chunking in NestedLoopJoin for unmatched Left/Anti/Single/Mark.
    let empty_nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
    let p_empty_build = Pipeline::new(
        "chunk_empty_nlj_build",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
            &empty_nlj_state,
        ))),
    );
    execute_pipelines(&[p_empty_build], &ctx).unwrap();

    for (kind, out_schema, expected_rows) in [
        (JoinKind::Left, Arc::clone(&combined_schema), 50usize),
        (JoinKind::Anti, Arc::clone(&l_schema), 50usize),
        (JoinKind::Single, Arc::clone(&combined_schema), 50usize),
        (
            JoinKind::Mark { is_in: false },
            Arc::clone(&mark_schema),
            50usize,
        ),
        (
            JoinKind::Mark { is_in: true },
            Arc::clone(&mark_schema),
            50usize,
        ),
    ] {
        let out_buf = Arc::new(ResultBuffer::new());
        let p_probe = Pipeline::new(
            "chunk_empty_nlj_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(
                NestedLoopJoinProbeOp::new(
                    Arc::clone(&empty_nlj_state),
                    kind,
                    None,
                    Arc::clone(&combined_schema),
                    out_schema,
                ),
            )],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p_probe], &ctx).unwrap();
        let batches = out_buf.take_batches();
        let mut total = 0usize;
        for b in &batches {
            assert!(
                b.num_rows() <= 16,
                "Empty-right NLJ {kind:?} emitted unchunked batch of {} rows (> 16)",
                b.num_rows()
            );
            total += b.num_rows();
        }
        assert_eq!(
            total, expected_rows,
            "Empty-right NLJ {kind:?} row count mismatch"
        );
    }
}

#[test]
fn index_nested_loop_join_streams_chunks_short_circuits_and_checks_single_across_chunks() {
    use crate::exec::pipeline::LimitOffsetOp;
    use crate::{ColumnDef, Database, DbConfig};

    let dir = temp_db_dir("inlj_streaming");
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                sync_on_commit: false,
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let tid = db
        .create_table(
            "r",
            vec![
                ColumnDef::new("rk", DataType::Int64, false),
                ColumnDef::new("val", DataType::Int64, false),
            ],
        )
        .unwrap();
    let iid = db.create_index("idx_rk", tid, vec![0], false).unwrap();
    let mut w = db.begin_txn();
    for v in 0..50i64 {
        w.insert(tid, vec![Value::Int64(1), Value::Int64(v)])
            .unwrap();
    }
    w.commit().unwrap();

    let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, false)]);
    let r_schema = arrow_schema_from_types(&[
        ("rk", DataType::Int64, false),
        ("val", DataType::Int64, false),
    ]);
    let combined_non_null = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("rk", DataType::Int64, false),
        ("val", DataType::Int64, false),
    ]);
    let output_nullable = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("rk", DataType::Int64, true),
        ("val", DataType::Int64, true),
    ]);

    let left_batch =
        ExecBatch::new(rows_to_record_batch(&l_schema, &[vec![Value::Int64(1)]]).unwrap());
    let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "lk".into(),
        data_type: DataType::Int64,
    })];
    let widen_exprs = vec![
        VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "rk".into(),
            data_type: DataType::Int64,
        }),
        VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 1,
            name: "val".into(),
            data_type: DataType::Int64,
        }),
    ];

    let txn = db.begin_owned_txn();
    let cfg = ExecutionConfig {
        target_batch_size: 8,
        worker_threads: 1,
        ..ExecutionConfig::default()
    };

    let make_inlj = |kind: JoinKind, right_filters: Vec<VecExpr>, out_schema: SchemaRef| {
        IndexNestedLoopJoinOp::new(
            kind,
            tid,
            iid,
            vec![DataType::Int64],
            lk.clone(),
            vec![0, 1],
            false,
            Arc::clone(&r_schema),
            widen_exprs.clone(),
            vec![DataType::Int64, DataType::Int64],
            Arc::clone(&r_schema),
            right_filters,
            None,
            Arc::clone(&combined_non_null),
            out_schema,
        )
    };

    // 1. Inner + LimitOffsetOp(Some(3), 0): fetches/emits at most 1 chunk (8 rows < 50).
    {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
        let spy = Arc::new(BatchSpyStats::new());
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "inlj_inner_limit",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![
                crate::exec::pipeline::BoxedOp::new(make_inlj(
                    JoinKind::Inner,
                    vec![],
                    Arc::clone(&combined_non_null),
                )),
                crate::exec::pipeline::BoxedOp::new(BatchSpyOp {
                    stats: Arc::clone(&spy),
                }),
                crate::exec::pipeline::BoxedOp::new(LimitOffsetOp::new(Some(3), 0)),
            ],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p], &ctx).unwrap();
        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(rows.len(), 3);
        assert_eq!(spy.batches(), 1);
        assert!(spy.max_rows() <= 8);
        assert!(
            stats.snapshot().rows_scanned <= 8,
            "expected <= 8 rows scanned under LIMIT 3, got {}",
            stats.snapshot().rows_scanned
        );
    }

    // 2. Semi & Anti short-circuit on the first matching row (rows_scanned < 50).
    for (kind, expected_rows) in [(JoinKind::Semi, 1usize), (JoinKind::Anti, 0usize)] {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "inlj_semi_anti",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(make_inlj(
                kind,
                vec![],
                Arc::clone(&l_schema),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p], &ctx).unwrap();
        let total: usize = out_buf.take_batches().iter().map(ExecBatch::num_rows).sum();
        assert_eq!(total, expected_rows);
        assert!(
            stats.snapshot().rows_scanned < 50,
            "INLJ {kind:?} must short-circuit, scanned {}",
            stats.snapshot().rows_scanned
        );
        assert_eq!(stats.snapshot().rows_scanned, 1);
    }

    // 2b. Semi with a right_filter still short-circuits after the first matching chunk.
    {
        let filter_ge_10 = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef {
                index: 1,
                name: "val".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Ge,
            right: Box::new(BoundExpr::Literal(Value::Int64(10))),
        });
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "inlj_semi_filtered",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(make_inlj(
                JoinKind::Semi,
                vec![filter_ge_10],
                Arc::clone(&l_schema),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p], &ctx).unwrap();
        let total: usize = out_buf.take_batches().iter().map(ExecBatch::num_rows).sum();
        assert_eq!(total, 1);
        assert!(
            stats.snapshot().rows_scanned <= 16 && stats.snapshot().rows_scanned < 50,
            "filtered Semi must short-circuit after matching chunk, scanned {}",
            stats.snapshot().rows_scanned
        );
    }

    // 3. Single detects >1 match across chunk boundary (match at val=2 in chunk 1 and val=20 in chunk 3).
    {
        let filter_two_chunks = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(BoundExpr::Binary {
                left: Box::new(BoundExpr::ColumnRef {
                    index: 1,
                    name: "val".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Eq,
                right: Box::new(BoundExpr::Literal(Value::Int64(2))),
            }),
            op: BinaryOp::Or,
            right: Box::new(BoundExpr::Binary {
                left: Box::new(BoundExpr::ColumnRef {
                    index: 1,
                    name: "val".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Eq,
                right: Box::new(BoundExpr::Literal(Value::Int64(20))),
            }),
        });
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "inlj_single_multi_chunk_err",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(make_inlj(
                JoinKind::Single,
                vec![filter_two_chunks],
                Arc::clone(&output_nullable),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        let err = execute_pipelines(&[p], &ctx).unwrap_err();
        assert!(
            matches!(err, Error::SqlExec(ref msg) if msg.contains("more than one row")),
            "expected Single >1 match SqlExec error, got {err:?}"
        );
        assert!(
            stats.snapshot().rows_scanned < 50,
            "Single error must stop immediately upon 2nd match, scanned {}",
            stats.snapshot().rows_scanned
        );
    }

    // 4. Single succeeds when exactly 1 row survives right_filters across multiple chunks.
    {
        let filter_only_20 = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef {
                index: 1,
                name: "val".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(BoundExpr::Literal(Value::Int64(20))),
        });
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
        let out_buf = Arc::new(ResultBuffer::new());
        let p = Pipeline::new(
            "inlj_single_ok",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![left_batch])),
            vec![crate::exec::pipeline::BoxedOp::new(make_inlj(
                JoinKind::Single,
                vec![filter_only_20],
                Arc::clone(&output_nullable),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p], &ctx).unwrap();
        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            assert_eq!(b.batch.schema(), output_nullable);
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(
            rows,
            vec![vec![Value::Int64(1), Value::Int64(1), Value::Int64(20)]]
        );
    }

    txn.finish_readonly().unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn join_build_sinks_and_probe_ops_respect_cancellation() {
    use std::sync::atomic::Ordering as AtomicOrdering;

    struct CancelAfterOneOp {
        fired: AtomicBool,
    }
    impl VectorizedOp for CancelAfterOneOp {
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

    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let combined_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("rk", DataType::Int64, false),
    ]);
    let col0 = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    });
    let batch = ExecBatch::new(
        rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]]).unwrap(),
    );

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();

    // 1. HashJoinBuildSink direct consume / combine / finalize cancellation
    {
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![false],
        ));
        let sink = HashJoinBuildSink::new(Arc::clone(&state));
        let live_flag = AtomicBool::new(false);
        let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
        let cancel_flag = AtomicBool::new(true);
        let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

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
        assert!(state.staged.lock().unwrap().batches.is_empty());
        assert!(state.mode.get().is_none());

        let mut local2 = sink.init_local(&live_ctx).unwrap();
        sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
        sink.combine(local2, &live_ctx).unwrap();
        assert!(!state.staged.lock().unwrap().batches.is_empty());
        assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
        assert!(state.staged.lock().unwrap().batches.is_empty());
        assert!(state.mode.get().is_none());

        // Direct HashJoinTable::build cancellation
        assert!(matches!(
            HashJoinTable::build(
                &schema,
                vec![batch.batch.clone()],
                std::slice::from_ref(&col0),
                &[false],
                &cancel_ctx,
            ),
            Err(Error::Cancelled)
        ));
    }

    // 2. NestedLoopJoinBuildSink direct consume / combine / finalize cancellation
    {
        let state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
        let sink = NestedLoopJoinBuildSink::new(Arc::clone(&state));
        let live_flag = AtomicBool::new(false);
        let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
        let cancel_flag = AtomicBool::new(true);
        let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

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
        assert!(state.staged.lock().unwrap().is_empty());
        assert!(state.mode.get().is_none());

        let mut local2 = sink.init_local(&live_ctx).unwrap();
        sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
        sink.combine(local2, &live_ctx).unwrap();
        assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
        assert!(state.staged.lock().unwrap().is_empty());
        assert!(state.mode.get().is_none());
    }

    // 3. HashJoinProbeOp, HashJoinTable::probe_fallback_each, and NestedLoopJoinProbeOp
    {
        let live_flag = AtomicBool::new(false);
        let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
        let cancel_flag = AtomicBool::new(true);
        let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

        let hj_state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![false],
        ));
        let hj_sink = HashJoinBuildSink::new(Arc::clone(&hj_state));
        let mut local = hj_sink.init_local(&live_ctx).unwrap();
        hj_sink
            .consume(batch.clone(), &mut local, &live_ctx)
            .unwrap();
        hj_sink.combine(local, &live_ctx).unwrap();
        hj_sink.finalize(&live_ctx).unwrap();

        let hj_probe = HashJoinProbeOp::new(
            Arc::clone(&hj_state),
            JoinKind::Inner,
            vec![col0.clone()],
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        assert!(matches!(
            hj_probe.process(
                batch.clone(),
                &mut HashJoinProbeLocal::in_memory(),
                &cancel_ctx,
                &mut |_| Ok(true)
            ),
            Err(Error::Cancelled)
        ));

        let probe_col = col0.eval(&batch.batch, &[]).unwrap();
        assert!(matches!(
            hj_state.table().unwrap().probe_fallback_each(
                &[probe_col],
                0,
                &[false],
                &cancel_ctx,
                |_| Ok(ProbeAction::Continue),
            ),
            Err(Error::Cancelled)
        ));

        let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
        let nlj_sink = NestedLoopJoinBuildSink::new(Arc::clone(&nlj_state));
        let mut nlj_local = nlj_sink.init_local(&live_ctx).unwrap();
        nlj_sink
            .consume(batch.clone(), &mut nlj_local, &live_ctx)
            .unwrap();
        nlj_sink.combine(nlj_local, &live_ctx).unwrap();
        nlj_sink.finalize(&live_ctx).unwrap();

        let nlj_probe = NestedLoopJoinProbeOp::new(
            nlj_state,
            JoinKind::Cross,
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        assert!(matches!(
            nlj_probe.process(
                batch.clone(),
                &mut NestedLoopJoinProbeLocal::default(),
                &cancel_ctx,
                &mut |_| Ok(true)
            ),
            Err(Error::Cancelled)
        ));
    }

    // 4. execute_pipeline mid-run cancellation on HashJoinBuildSink and NestedLoopJoinBuildSink
    for workers in [1usize, 2] {
        let wcfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };

        let hj_state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![false],
        ));
        let hj_cancel = AtomicBool::new(false);
        let hj_ctx = ExecContext::for_test(&[], &wcfg, &stats, &hj_cancel);
        let p_hj = Pipeline::new(
            "hj_mid_cancel",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                batch.clone(),
                batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                fired: AtomicBool::new(false),
            })],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&hj_state))),
        );
        assert!(matches!(
            crate::exec::pipeline::execute_pipeline(&p_hj, &hj_ctx),
            Err(Error::Cancelled)
        ));
        assert!(hj_state.mode.get().is_none());

        let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
        let nlj_cancel = AtomicBool::new(false);
        let nlj_ctx = ExecContext::for_test(&[], &wcfg, &stats, &nlj_cancel);
        let p_nlj = Pipeline::new(
            "nlj_mid_cancel",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                batch.clone(),
                batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                fired: AtomicBool::new(false),
            })],
            crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                &nlj_state,
            ))),
        );
        assert!(matches!(
            crate::exec::pipeline::execute_pipeline(&p_nlj, &nlj_ctx),
            Err(Error::Cancelled)
        ));
        assert!(nlj_state.mode.get().is_none());
    }
}

#[test]
fn join_operators_reject_weighted_zset_batches() {
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let combined_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("rk", DataType::Int64, false),
    ]);
    let col0 = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    });
    let unweighted =
        ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(1)]]).unwrap());
    let weighted = ExecBatch::with_weights(
        rows_to_record_batch(&schema, &[vec![Value::Int64(1)]]).unwrap(),
        Int64Array::from(vec![-1i64]),
    )
    .unwrap();
    let empty_weighted = ExecBatch::with_weights(
        RecordBatch::new_empty(Arc::clone(&schema)),
        Int64Array::from(Vec::<i64>::new()),
    )
    .unwrap();

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    // 1. HashJoinBuildSink & HashJoinProbeOp
    let hj_state = Arc::new(HashJoinState::new(
        Arc::clone(&schema),
        vec![col0.clone()],
        vec![false],
    ));
    let hj_sink = HashJoinBuildSink::new(Arc::clone(&hj_state));
    for wb in [&weighted, &empty_weighted] {
        let mut local = hj_sink.init_local(&ctx).unwrap();
        assert!(matches!(
            hj_sink.consume(wb.clone(), &mut local, &ctx),
            Err(Error::Unsupported(_))
        ));
    }
    let mut local = hj_sink.init_local(&ctx).unwrap();
    hj_sink
        .consume(unweighted.clone(), &mut local, &ctx)
        .unwrap();
    hj_sink.combine(local, &ctx).unwrap();
    hj_sink.finalize(&ctx).unwrap();

    let hj_probe = HashJoinProbeOp::new(
        hj_state,
        JoinKind::Inner,
        vec![col0.clone()],
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    for wb in [&weighted, &empty_weighted] {
        assert!(matches!(
            hj_probe.process(
                wb.clone(),
                &mut HashJoinProbeLocal::in_memory(),
                &ctx,
                &mut |_| Ok(true)
            ),
            Err(Error::Unsupported(_))
        ));
    }

    // 2. NestedLoopJoinBuildSink & NestedLoopJoinProbeOp
    let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
    let nlj_sink = NestedLoopJoinBuildSink::new(Arc::clone(&nlj_state));
    for wb in [&weighted, &empty_weighted] {
        let mut local = nlj_sink.init_local(&ctx).unwrap();
        assert!(matches!(
            nlj_sink.consume(wb.clone(), &mut local, &ctx),
            Err(Error::Unsupported(_))
        ));
    }
    let mut local = nlj_sink.init_local(&ctx).unwrap();
    nlj_sink.consume(unweighted, &mut local, &ctx).unwrap();
    nlj_sink.combine(local, &ctx).unwrap();
    nlj_sink.finalize(&ctx).unwrap();

    let nlj_probe = NestedLoopJoinProbeOp::new(
        nlj_state,
        JoinKind::Cross,
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    for wb in [&weighted, &empty_weighted] {
        assert!(matches!(
            nlj_probe.process(
                wb.clone(),
                &mut NestedLoopJoinProbeLocal::default(),
                &ctx,
                &mut |_| Ok(true)
            ),
            Err(Error::Unsupported(_))
        ));
    }

    // 3. IndexNestedLoopJoinOp
    let inlj_op = IndexNestedLoopJoinOp::new(
        JoinKind::Inner,
        TableId(1),
        IndexId(1),
        vec![DataType::Int64],
        vec![col0.clone()],
        vec![0],
        false,
        Arc::clone(&schema),
        vec![col0],
        vec![DataType::Int64],
        Arc::clone(&schema),
        vec![],
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    for wb in [&weighted, &empty_weighted] {
        assert!(matches!(
            inlj_op.process(wb.clone(), &mut (), &ctx, &mut |_| Ok(true)),
            Err(Error::Unsupported(_))
        ));
    }
}

#[test]
fn join_state_unfinalized_probe_double_finalize_and_poisoned_mutex_return_errors() {
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let combined_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("rk", DataType::Int64, false),
    ]);
    let col0 = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    });
    let batch = ExecBatch::new(
        rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]]).unwrap(),
    );
    let empty_batch = ExecBatch::new(RecordBatch::new_empty(Arc::clone(&schema)));

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let live = AtomicBool::new(false);
    let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live);
    let cancelled = AtomicBool::new(true);
    let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    // 1. HashJoinProbeOp before finalize (and after cancelled build) returns SqlExec instead of panicking.
    let hj_uninit = Arc::new(HashJoinState::new(
        Arc::clone(&schema),
        vec![col0.clone()],
        vec![false],
    ));
    let hj_sink_cancelled = HashJoinBuildSink::new(Arc::clone(&hj_uninit));
    assert!(matches!(
        hj_sink_cancelled.finalize(&cancel_ctx),
        Err(Error::Cancelled)
    ));
    let hj_probe_uninit = HashJoinProbeOp::new(
        Arc::clone(&hj_uninit),
        JoinKind::Inner,
        vec![col0.clone()],
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    for b in [&batch, &empty_batch] {
        assert!(matches!(
            hj_probe_uninit.process(
                b.clone(),
                &mut HashJoinProbeLocal::in_memory(),
                &live_ctx,
                &mut |_| Ok(true)
            ),
            Err(Error::SqlExec(_))
        ));
    }

    // 2. HashJoinBuildSink double finalize returns SqlExec instead of silently dropping.
    let hj_state = Arc::new(HashJoinState::new(
        Arc::clone(&schema),
        vec![col0.clone()],
        vec![false],
    ));
    let hj_sink = HashJoinBuildSink::new(Arc::clone(&hj_state));
    let mut hj_local = hj_sink.init_local(&live_ctx).unwrap();
    hj_sink
        .consume(batch.clone(), &mut hj_local, &live_ctx)
        .unwrap();
    hj_sink.combine(hj_local, &live_ctx).unwrap();
    hj_sink.finalize(&live_ctx).unwrap();
    assert!(matches!(
        hj_sink.finalize(&live_ctx),
        Err(Error::SqlExec(_))
    ));

    // 3. NestedLoopJoinProbeOp before finalize (and after cancelled build) returns SqlExec instead of panicking.
    let nlj_uninit = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
    let nlj_sink_cancelled = NestedLoopJoinBuildSink::new(Arc::clone(&nlj_uninit));
    assert!(matches!(
        nlj_sink_cancelled.finalize(&cancel_ctx),
        Err(Error::Cancelled)
    ));
    let nlj_probe_uninit = NestedLoopJoinProbeOp::new(
        Arc::clone(&nlj_uninit),
        JoinKind::Cross,
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    for b in [&batch, &empty_batch] {
        assert!(matches!(
            nlj_probe_uninit.process(
                b.clone(),
                &mut NestedLoopJoinProbeLocal::default(),
                &live_ctx,
                &mut |_| Ok(true)
            ),
            Err(Error::SqlExec(_))
        ));
    }

    // 4. NestedLoopJoinBuildSink double finalize returns SqlExec instead of silently dropping.
    let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
    let nlj_sink = NestedLoopJoinBuildSink::new(Arc::clone(&nlj_state));
    let mut nlj_local = nlj_sink.init_local(&live_ctx).unwrap();
    nlj_sink
        .consume(batch.clone(), &mut nlj_local, &live_ctx)
        .unwrap();
    nlj_sink.combine(nlj_local, &live_ctx).unwrap();
    nlj_sink.finalize(&live_ctx).unwrap();
    assert!(matches!(
        nlj_sink.finalize(&live_ctx),
        Err(Error::SqlExec(_))
    ));

    // 5. Poisoned staging mutex returns SqlExec error instead of panicking.
    let hj_poisoned = Arc::new(HashJoinState::new(
        Arc::clone(&schema),
        vec![col0],
        vec![false],
    ));
    let hj_p_clone = Arc::clone(&hj_poisoned);
    let _ = std::thread::spawn(move || {
        let _guard = hj_p_clone.staged.lock().unwrap();
        panic!("intentional poison");
    })
    .join();
    let hj_poison_sink = HashJoinBuildSink::new(hj_poisoned);
    assert!(matches!(
        hj_poison_sink.combine(
            HashJoinBuildLocal {
                template: live_ctx.reserve_memory("test"),
            },
            &live_ctx,
        ),
        Err(Error::SqlExec(_))
    ));
    assert!(matches!(
        hj_poison_sink.finalize(&live_ctx),
        Err(Error::SqlExec(_))
    ));

    let nlj_poisoned = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
    let nlj_p_clone = Arc::clone(&nlj_poisoned);
    let _ = std::thread::spawn(move || {
        let _guard = nlj_p_clone.staged.lock().unwrap();
        panic!("intentional poison");
    })
    .join();
    let nlj_poison_sink = NestedLoopJoinBuildSink::new(nlj_poisoned);
    assert!(matches!(
        nlj_poison_sink.combine(
            {
                let template = live_ctx.reserve_memory("test");
                let staged = StagedBatch::prepare_strict(batch, &template).unwrap().0;
                NestedLoopJoinBuildLocal {
                    staged_bytes: staged.reserved_bytes(),
                    staged: vec![staged],
                    template,
                }
            },
            &live_ctx,
        ),
        Err(Error::SqlExec(_))
    ));
    assert!(matches!(
        nlj_poison_sink.finalize(&live_ctx),
        Err(Error::SqlExec(_))
    ));
}

#[test]
fn join_operators_validate_key_and_inlj_invariants() {
    let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
    let combined_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("rk", DataType::Int64, false),
    ]);
    let col0 = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    });
    let batch = ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(1)]]).unwrap());

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    // 1. HashJoinBuildSink with right_keys.len() != null_safe.len() returns InvalidSchema.
    let bad_build_state = Arc::new(HashJoinState::new(
        Arc::clone(&schema),
        vec![col0.clone(), col0.clone()],
        vec![false],
    ));
    let bad_build_sink = HashJoinBuildSink::new(Arc::clone(&bad_build_state));
    assert!(matches!(
        bad_build_sink.init_local(&ctx),
        Err(Error::InvalidSchema(_))
    ));
    assert!(matches!(
        bad_build_sink.finalize(&ctx),
        Err(Error::InvalidSchema(_))
    ));

    // 2. HashJoinProbeOp with left_keys.len() != state.right_keys.len() returns InvalidSchema (no panic).
    let good_state = Arc::new(HashJoinState::new(
        Arc::clone(&schema),
        vec![col0.clone()],
        vec![false],
    ));
    let good_sink = HashJoinBuildSink::new(Arc::clone(&good_state));
    let mut local = good_sink.init_local(&ctx).unwrap();
    good_sink.consume(batch.clone(), &mut local, &ctx).unwrap();
    good_sink.combine(local, &ctx).unwrap();
    good_sink.finalize(&ctx).unwrap();

    let bad_probe = HashJoinProbeOp::new(
        Arc::clone(&good_state),
        JoinKind::Inner,
        vec![col0.clone(), col0.clone()],
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    assert!(matches!(
        bad_probe.init_local(&ctx),
        Err(Error::InvalidSchema(_))
    ));
    assert!(matches!(
        bad_probe.process(
            batch.clone(),
            &mut HashJoinProbeLocal::in_memory(),
            &ctx,
            &mut |_| Ok(true)
        ),
        Err(Error::InvalidSchema(_))
    ));

    // Also check probe_fallback_each rejects mismatched key counts.
    let probe_col = col0.eval(&batch.batch, &[]).unwrap();
    assert!(matches!(
        good_state.table().unwrap().probe_fallback_each(
            &[probe_col.clone(), probe_col],
            0,
            &[false],
            &ctx,
            |_| Ok(ProbeAction::Continue),
        ),
        Err(Error::InvalidSchema(_))
    ));

    // 3. IndexNestedLoopJoinOp rejects JoinKind::Mark { is_in: true } with Unsupported.
    let mark_in_op = IndexNestedLoopJoinOp::new(
        JoinKind::Mark { is_in: true },
        TableId(1),
        IndexId(1),
        vec![DataType::Int64],
        vec![col0.clone()],
        vec![0],
        false,
        Arc::clone(&schema),
        vec![col0.clone()],
        vec![DataType::Int64],
        Arc::clone(&schema),
        vec![],
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    assert!(matches!(
        mark_in_op.init_local(&ctx),
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(
        mark_in_op.process(batch.clone(), &mut (), &ctx, &mut |_| Ok(true)),
        Err(Error::Unsupported(_))
    ));

    // 4. IndexNestedLoopJoinOp rejects empty key_col_types with InvalidSchema.
    let empty_keys_op = IndexNestedLoopJoinOp::new(
        JoinKind::Inner,
        TableId(1),
        IndexId(1),
        vec![],
        vec![],
        vec![0],
        false,
        Arc::clone(&schema),
        vec![col0.clone()],
        vec![DataType::Int64],
        Arc::clone(&schema),
        vec![],
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    assert!(matches!(
        empty_keys_op.init_local(&ctx),
        Err(Error::InvalidSchema(_))
    ));
    assert!(matches!(
        empty_keys_op.process(batch.clone(), &mut (), &ctx, &mut |_| Ok(true)),
        Err(Error::InvalidSchema(_))
    ));

    // 5. IndexNestedLoopJoinOp rejects mismatched key_col_types / probe_exprs with InvalidSchema.
    let mismatched_probe_op = IndexNestedLoopJoinOp::new(
        JoinKind::Inner,
        TableId(1),
        IndexId(1),
        vec![DataType::Int64, DataType::Int64],
        vec![col0.clone()],
        vec![0],
        false,
        Arc::clone(&schema),
        vec![col0.clone()],
        vec![DataType::Int64],
        Arc::clone(&schema),
        vec![],
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    assert!(matches!(
        mismatched_probe_op.init_local(&ctx),
        Err(Error::InvalidSchema(_))
    ));
    assert!(matches!(
        mismatched_probe_op.process(batch.clone(), &mut (), &ctx, &mut |_| Ok(true)),
        Err(Error::InvalidSchema(_))
    ));

    // 6. IndexNestedLoopJoinOp rejects mismatched right_widen_exprs / right_output_types with InvalidSchema.
    let mismatched_widen_op = IndexNestedLoopJoinOp::new(
        JoinKind::Inner,
        TableId(1),
        IndexId(1),
        vec![DataType::Int64],
        vec![col0.clone()],
        vec![0],
        false,
        Arc::clone(&schema),
        vec![col0],
        vec![DataType::Int64, DataType::Int64],
        Arc::clone(&schema),
        vec![],
        None,
        Arc::clone(&combined_schema),
        Arc::clone(&combined_schema),
    );
    assert!(matches!(
        mismatched_widen_op.init_local(&ctx),
        Err(Error::InvalidSchema(_))
    ));
    assert!(matches!(
        mismatched_widen_op.process(batch, &mut (), &ctx, &mut |_| Ok(true)),
        Err(Error::InvalidSchema(_))
    ));
}

#[test]
fn hash_join_numeric_total_cmp_signed_zero_nan_u64_max_and_cross_single_errors() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    // 1. Cross-numeric float/int total_cmp edge cases verified against `sql_compare`:
    //    - `-0.0` vs `+0.0` must NOT match (and `UInt64(0)` matches `+0.0` but NOT `-0.0`)
    //    - `Float32(NaN)` vs `Float64(NaN)` matches iff `sql_compare == Equal`
    //    - `-NaN` vs `+NaN` must NOT match
    //    - `u64::MAX` vs `u64::MAX as f64` (`2^64`) must NOT falsely match
    assert_ne!(
        sql_compare(&Value::Float64(-0.0), &Value::Float64(0.0)).unwrap(),
        Some(Ordering::Equal)
    );
    assert_ne!(
        sql_compare(&Value::UInt64(0), &Value::Float64(-0.0)).unwrap(),
        Some(Ordering::Equal)
    );
    assert_eq!(
        sql_compare(&Value::UInt64(0), &Value::Float64(0.0)).unwrap(),
        Some(Ordering::Equal)
    );
    assert_eq!(
        sql_compare(&Value::Float32(f32::NAN), &Value::Float64(f64::NAN)).unwrap(),
        Some(Ordering::Equal)
    );
    assert_ne!(
        sql_compare(&Value::Float32(-f32::NAN), &Value::Float64(f64::NAN)).unwrap(),
        Some(Ordering::Equal)
    );
    assert_eq!(
        sql_compare(&Value::Float32(-f32::NAN), &Value::Float64(-f64::NAN)).unwrap(),
        Some(Ordering::Equal)
    );
    assert_ne!(
        sql_compare(&Value::UInt64(u64::MAX), &Value::Float64(u64::MAX as f64)).unwrap(),
        Some(Ordering::Equal)
    );

    // 1a. Float32 left vs Float64 right: -0.0, +0.0, -NaN, +NaN
    {
        let l_schema = arrow_schema_from_types(&[
            ("lid", DataType::Int64, false),
            ("lk", DataType::Float32, true),
        ]);
        let r_schema = arrow_schema_from_types(&[
            ("rid", DataType::Int64, false),
            ("rk", DataType::Float64, true),
        ]);
        let combined = arrow_schema_from_types(&[
            ("lid", DataType::Int64, false),
            ("lk", DataType::Float32, true),
            ("rid", DataType::Int64, false),
            ("rk", DataType::Float64, true),
        ]);
        let left_rows = vec![
            vec![Value::Int64(1), Value::Float32(-0.0)],
            vec![Value::Int64(2), Value::Float32(0.0)],
            vec![Value::Int64(3), Value::Float32(f32::NAN)],
            vec![Value::Int64(4), Value::Float32(-f32::NAN)],
        ];
        let right_rows = vec![
            vec![Value::Int64(10), Value::Float64(0.0)],
            vec![Value::Int64(20), Value::Float64(-0.0)],
            vec![Value::Int64(30), Value::Float64(f64::NAN)],
            vec![Value::Int64(40), Value::Float64(-f64::NAN)],
        ];
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&r_schema),
            vec![VecExpr::Column {
                index: 1,
                name: "rk".into(),
                data_type: DataType::Float64,
            }],
            vec![false],
        ));
        let p_b = Pipeline::new(
            "f32_f64_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap()),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
        );
        let out_buf = Arc::new(ResultBuffer::new());
        let p_p = Pipeline::new(
            "f32_f64_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap()),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                state,
                JoinKind::Inner,
                vec![VecExpr::Column {
                    index: 1,
                    name: "lk".into(),
                    data_type: DataType::Float32,
                }],
                None,
                Arc::clone(&combined),
                Arc::clone(&combined),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p_b, p_p], &ctx).unwrap();
        let mut got = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut got).unwrap();
        }
        let pairs: Vec<(i64, i64)> = got
            .iter()
            .map(|r| match (&r[0], &r[2]) {
                (Value::Int64(l), Value::Int64(ri)) => (*l, *ri),
                _ => unreachable!(),
            })
            .collect();
        // Exact total_cmp matches: (-0.0 == -0.0), (+0.0 == +0.0), (+NaN == +NaN), (-NaN == -NaN).
        assert_eq!(pairs, vec![(1, 20), (2, 10), (3, 30), (4, 40)]);
    }

    // 1b. UInt64 left vs Float64 right: 0 vs -0.0/+0.0, u64::MAX vs u64::MAX as f64, 2^53 vs 2^53+1
    {
        let l_schema = arrow_schema_from_types(&[
            ("lid", DataType::Int64, false),
            ("lk", DataType::UInt64, true),
        ]);
        let r_schema = arrow_schema_from_types(&[
            ("rid", DataType::Int64, false),
            ("rk", DataType::Float64, true),
        ]);
        let combined = arrow_schema_from_types(&[
            ("lid", DataType::Int64, false),
            ("lk", DataType::UInt64, true),
            ("rid", DataType::Int64, false),
            ("rk", DataType::Float64, true),
        ]);
        let exact_pow53 = 1u64 << 53;
        let left_rows = vec![
            vec![Value::Int64(1), Value::UInt64(0)],
            vec![Value::Int64(2), Value::UInt64(u64::MAX)],
            vec![Value::Int64(3), Value::UInt64(exact_pow53)],
            vec![Value::Int64(4), Value::UInt64(exact_pow53 + 1)],
        ];
        let right_rows = vec![
            vec![Value::Int64(10), Value::Float64(-0.0)],
            vec![Value::Int64(11), Value::Float64(0.0)],
            vec![Value::Int64(20), Value::Float64(u64::MAX as f64)],
            vec![Value::Int64(30), Value::Float64(exact_pow53 as f64)],
        ];
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&r_schema),
            vec![VecExpr::Column {
                index: 1,
                name: "rk".into(),
                data_type: DataType::Float64,
            }],
            vec![false],
        ));
        let p_b = Pipeline::new(
            "u64_f64_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap()),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
        );
        let out_buf = Arc::new(ResultBuffer::new());
        let p_p = Pipeline::new(
            "u64_f64_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap()),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                state,
                JoinKind::Inner,
                vec![VecExpr::Column {
                    index: 1,
                    name: "lk".into(),
                    data_type: DataType::UInt64,
                }],
                None,
                Arc::clone(&combined),
                Arc::clone(&combined),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p_b, p_p], &ctx).unwrap();
        let mut got = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut got).unwrap();
        }
        assert_eq!(
            got,
            vec![
                vec![
                    Value::Int64(1),
                    Value::UInt64(0),
                    Value::Int64(11),
                    Value::Float64(0.0),
                ],
                vec![
                    Value::Int64(3),
                    Value::UInt64(exact_pow53),
                    Value::Int64(30),
                    Value::Float64(exact_pow53 as f64),
                ],
            ]
        );
    }

    // 2. Cross join exact rows on both HashJoin (0 keys) and NestedLoopJoin
    {
        let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, true)]);
        let r_schema = arrow_schema_from_types(&[("rk", DataType::VarChar, true)]);
        let combined = arrow_schema_from_types(&[
            ("lk", DataType::Int64, true),
            ("rk", DataType::VarChar, true),
        ]);
        let l_batch = ExecBatch::new(
            rows_to_record_batch(&l_schema, &[vec![Value::Int64(1)], vec![Value::Null]]).unwrap(),
        );
        let r_batch = ExecBatch::new(
            rows_to_record_batch(
                &r_schema,
                &[vec![Value::VarChar("x".into())], vec![Value::Null]],
            )
            .unwrap(),
        );
        let expected_cross = vec![
            vec![Value::Int64(1), Value::VarChar("x".into())],
            vec![Value::Int64(1), Value::Null],
            vec![Value::Null, Value::VarChar("x".into())],
            vec![Value::Null, Value::Null],
        ];

        // HashJoin Cross (0 equi keys)
        let hj_state = Arc::new(HashJoinState::new(Arc::clone(&r_schema), vec![], vec![]));
        let p_hb = Pipeline::new(
            "hj_cross_b",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                r_batch.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&hj_state))),
        );
        let hj_buf = Arc::new(ResultBuffer::new());
        let p_hp = Pipeline::new(
            "hj_cross_p",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                l_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                hj_state,
                JoinKind::Cross,
                vec![],
                None,
                Arc::clone(&combined),
                Arc::clone(&combined),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&hj_buf))),
        );
        execute_pipelines(&[p_hb, p_hp], &ctx).unwrap();
        let mut hj_rows = Vec::new();
        for b in hj_buf.take_batches() {
            b.append_rows(&mut hj_rows).unwrap();
        }
        assert_eq!(hj_rows, expected_cross);

        // NestedLoopJoin Cross
        let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
        let p_nb = Pipeline::new(
            "nlj_cross_b",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![r_batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                &nlj_state,
            ))),
        );
        let nlj_buf = Arc::new(ResultBuffer::new());
        let p_np = Pipeline::new(
            "nlj_cross_p",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![l_batch])),
            vec![crate::exec::pipeline::BoxedOp::new(
                NestedLoopJoinProbeOp::new(
                    nlj_state,
                    JoinKind::Cross,
                    None,
                    Arc::clone(&combined),
                    Arc::clone(&combined),
                ),
            )],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&nlj_buf))),
        );
        execute_pipelines(&[p_nb, p_np], &ctx).unwrap();
        let mut nlj_rows = Vec::new();
        for b in nlj_buf.take_batches() {
            b.append_rows(&mut nlj_rows).unwrap();
        }
        assert_eq!(nlj_rows, expected_cross);
    }

    // 3. Single > 1 match error on BOTH HashJoin and NestedLoopJoin (with and without residual)
    {
        let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, false)]);
        let r_schema = arrow_schema_from_types(&[
            ("rk", DataType::Int64, false),
            ("rv", DataType::Int64, false),
        ]);
        let combined = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("rk", DataType::Int64, true),
            ("rv", DataType::Int64, true),
        ]);
        let l_batch =
            ExecBatch::new(rows_to_record_batch(&l_schema, &[vec![Value::Int64(1)]]).unwrap());
        let r_batch = ExecBatch::new(
            rows_to_record_batch(
                &r_schema,
                &[
                    vec![Value::Int64(1), Value::Int64(10)],
                    vec![Value::Int64(1), Value::Int64(20)],
                ],
            )
            .unwrap(),
        );
        let residual_gt_0 = VecExpr::Binary {
            left: Box::new(VecExpr::Column {
                index: 2,
                name: "rv".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Gt,
            right: Box::new(VecExpr::Literal(Value::Int64(0))),
        };
        let eq_on = VecExpr::Binary {
            left: Box::new(VecExpr::Column {
                index: 0,
                name: "lk".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(VecExpr::Column {
                index: 1,
                name: "rk".into(),
                data_type: DataType::Int64,
            }),
        };

        // HashJoin Single (>1 match without residual and with residual)
        for residual in [None, Some(residual_gt_0.clone())] {
            let hj_state = Arc::new(HashJoinState::new(
                Arc::clone(&r_schema),
                vec![VecExpr::Column {
                    index: 0,
                    name: "rk".into(),
                    data_type: DataType::Int64,
                }],
                vec![false],
            ));
            let p_b = Pipeline::new(
                "hj_single_err_b",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    r_batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(
                    &hj_state,
                ))),
            );
            let p_p = Pipeline::new(
                "hj_single_err_p",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    l_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    hj_state,
                    JoinKind::Single,
                    vec![VecExpr::Column {
                        index: 0,
                        name: "lk".into(),
                        data_type: DataType::Int64,
                    }],
                    residual,
                    Arc::clone(&combined),
                    Arc::clone(&combined),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::new(
                    ResultBuffer::new(),
                ))),
            );
            let err = execute_pipelines(&[p_b, p_p], &ctx).unwrap_err();
            assert!(
                matches!(err, Error::SqlExec(ref m) if m.contains("more than one row")),
                "expected HashJoin Single >1 match error, got {err:?}"
            );
        }

        // NestedLoopJoin Single (>1 match without ON and with ON)
        for on_expr in [None, Some(eq_on)] {
            let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
            let p_b = Pipeline::new(
                "nlj_single_err_b",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    r_batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                    &nlj_state,
                ))),
            );
            let p_p = Pipeline::new(
                "nlj_single_err_p",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    l_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(
                    NestedLoopJoinProbeOp::new(
                        nlj_state,
                        JoinKind::Single,
                        on_expr,
                        Arc::clone(&combined),
                        Arc::clone(&combined),
                    ),
                )],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::new(
                    ResultBuffer::new(),
                ))),
            );
            let err = execute_pipelines(&[p_b, p_p], &ctx).unwrap_err();
            assert!(
                matches!(err, Error::SqlExec(ref m) if m.contains("more than one row")),
                "expected NestedLoopJoin Single >1 match error, got {err:?}"
            );
        }
    }
}

#[test]
fn hash_join_timestamp_varchar_cross_family_fallback_and_empty_mark_in_null() {
    use crate::sql::types::parse_timestamp_micros;

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    // 1. Timestamp vs VarChar cross-family join exercising `HashJoinTable::probe_fallback_each`.
    let ts1 = parse_timestamp_micros("2024-01-02 03:04:05").unwrap();
    let ts2 = parse_timestamp_micros("2025-06-07 08:09:10").unwrap();
    let l_schema = arrow_schema_from_types(&[("ls", DataType::VarChar, true)]);
    let r_schema = arrow_schema_from_types(&[
        ("rt", DataType::Timestamp, true),
        ("tag", DataType::VarChar, true),
    ]);
    let combined = arrow_schema_from_types(&[
        ("ls", DataType::VarChar, true),
        ("rt", DataType::Timestamp, true),
        ("tag", DataType::VarChar, true),
    ]);
    let l_batch = ExecBatch::new(
        rows_to_record_batch(
            &l_schema,
            &[
                vec![Value::VarChar("2024-01-02 03:04:05".into())],
                vec![Value::VarChar("1999-12-31 23:59:59".into())],
                vec![Value::Null],
            ],
        )
        .unwrap(),
    );
    let r_batch = ExecBatch::new(
        rows_to_record_batch(
            &r_schema,
            &[
                vec![Value::Timestamp(ts1), Value::VarChar("hit".into())],
                vec![Value::Timestamp(ts2), Value::VarChar("miss".into())],
                vec![Value::Null, Value::VarChar("nil".into())],
            ],
        )
        .unwrap(),
    );
    let lk = vec![VecExpr::Column {
        index: 0,
        name: "ls".into(),
        data_type: DataType::VarChar,
    }];
    let rk = vec![VecExpr::Column {
        index: 0,
        name: "rt".into(),
        data_type: DataType::Timestamp,
    }];

    for (null_safe, expected_inner) in [
        (
            false,
            vec![vec![
                Value::VarChar("2024-01-02 03:04:05".into()),
                Value::Timestamp(ts1),
                Value::VarChar("hit".into()),
            ]],
        ),
        (
            true,
            vec![
                vec![
                    Value::VarChar("2024-01-02 03:04:05".into()),
                    Value::Timestamp(ts1),
                    Value::VarChar("hit".into()),
                ],
                vec![Value::Null, Value::Null, Value::VarChar("nil".into())],
            ],
        ),
    ] {
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&r_schema),
            rk.clone(),
            vec![null_safe],
        ));
        let p_b = Pipeline::new(
            "ts_vc_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                r_batch.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
        );
        let out_buf = Arc::new(ResultBuffer::new());
        let p_p = Pipeline::new(
            "ts_vc_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                l_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                Arc::clone(&state),
                JoinKind::Inner,
                lk.clone(),
                None,
                Arc::clone(&combined),
                Arc::clone(&combined),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p_b, p_p], &ctx).unwrap();
        // Confirm families are indeed incompatible so `probe_fallback_each` was taken.
        assert!(
            !state
                .table()
                .unwrap()
                .has_compatible_families(&[Some(KeyFamily::Other(DataType::VarChar))])
        );
        let mut got = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut got).unwrap();
        }
        assert_eq!(got, expected_inner);
    }

    // Also test Left join on Timestamp(probe) vs VarChar(build).
    {
        let rev_combined = arrow_schema_from_types(&[
            ("rt", DataType::Timestamp, true),
            ("tag", DataType::VarChar, true),
            ("ls", DataType::VarChar, true),
        ]);
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&l_schema),
            lk.clone(),
            vec![false],
        ));
        let p_b = Pipeline::new(
            "vc_ts_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![l_batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
        );
        let out_buf = Arc::new(ResultBuffer::new());
        let p_p = Pipeline::new(
            "vc_ts_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![r_batch])),
            vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                state,
                JoinKind::Left,
                rk,
                None,
                Arc::clone(&rev_combined),
                Arc::clone(&rev_combined),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p_b, p_p], &ctx).unwrap();
        let mut got = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut got).unwrap();
        }
        assert_eq!(
            got,
            vec![
                vec![
                    Value::Timestamp(ts1),
                    Value::VarChar("hit".into()),
                    Value::VarChar("2024-01-02 03:04:05".into()),
                ],
                vec![
                    Value::Timestamp(ts2),
                    Value::VarChar("miss".into()),
                    Value::Null
                ],
                vec![Value::Null, Value::VarChar("nil".into()), Value::Null],
            ]
        );
    }

    // 2. Mark { is_in: true } on EMPTY build side with a NULL left key -> must return `Some(false)`, NOT `NULL`!
    {
        let ml_schema = arrow_schema_from_types(&[("lk", DataType::Int64, true)]);
        let mr_schema = arrow_schema_from_types(&[("rk", DataType::Int64, true)]);
        let m_combined = arrow_schema_from_types(&[
            ("lk", DataType::Int64, true),
            ("rk", DataType::Int64, true),
        ]);
        let m_out = arrow_schema_from_types(&[
            ("lk", DataType::Int64, true),
            ("mark", DataType::Bool, true),
        ]);
        let ml_batch = ExecBatch::new(
            rows_to_record_batch(&ml_schema, &[vec![Value::Int64(1)], vec![Value::Null]]).unwrap(),
        );
        let eq_on = VecExpr::Binary {
            left: Box::new(VecExpr::Column {
                index: 0,
                name: "lk".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(VecExpr::Column {
                index: 1,
                name: "rk".into(),
                data_type: DataType::Int64,
            }),
        };
        let expected = vec![
            vec![Value::Int64(1), Value::Bool(false)],
            vec![Value::Null, Value::Bool(false)],
        ];

        // NestedLoopJoin empty right
        let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&mr_schema)));
        let p_nb = Pipeline::new(
            "empty_mark_in_nlj_b",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                &nlj_state,
            ))),
        );
        let nlj_buf = Arc::new(ResultBuffer::new());
        let p_np = Pipeline::new(
            "empty_mark_in_nlj_p",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                ml_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(
                NestedLoopJoinProbeOp::new(
                    nlj_state,
                    JoinKind::Mark { is_in: true },
                    Some(eq_on.clone()),
                    Arc::clone(&m_combined),
                    Arc::clone(&m_out),
                ),
            )],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&nlj_buf))),
        );
        execute_pipelines(&[p_nb, p_np], &ctx).unwrap();
        let mut nlj_rows = Vec::new();
        for b in nlj_buf.take_batches() {
            b.append_rows(&mut nlj_rows).unwrap();
        }
        assert_eq!(nlj_rows, expected);

        // HashJoin empty right (both without and with residual_on)
        for residual in [None, Some(eq_on)] {
            let hj_state = Arc::new(HashJoinState::new(
                Arc::clone(&mr_schema),
                vec![VecExpr::Column {
                    index: 0,
                    name: "rk".into(),
                    data_type: DataType::Int64,
                }],
                vec![false],
            ));
            let p_hb = Pipeline::new(
                "empty_mark_in_hj_b",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(
                    &hj_state,
                ))),
            );
            let hj_buf = Arc::new(ResultBuffer::new());
            let p_hp = Pipeline::new(
                "empty_mark_in_hj_p",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    ml_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    hj_state,
                    JoinKind::Mark { is_in: true },
                    vec![VecExpr::Column {
                        index: 0,
                        name: "lk".into(),
                        data_type: DataType::Int64,
                    }],
                    residual,
                    Arc::clone(&m_combined),
                    Arc::clone(&m_out),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&hj_buf))),
            );
            execute_pipelines(&[p_hb, p_hp], &ctx).unwrap();
            let mut hj_rows = Vec::new();
            for b in hj_buf.take_batches() {
                b.append_rows(&mut hj_rows).unwrap();
            }
            assert_eq!(hj_rows, expected);
        }
    }
}

#[test]
fn hash_join_parallel_workers_match_single_thread_across_join_kinds() {
    use crate::types::OrdValue;

    let l_schema = arrow_schema_from_types(&[
        ("lid", DataType::Int64, false),
        ("lk", DataType::Int64, true),
    ]);
    let r_schema = arrow_schema_from_types(&[
        ("rid", DataType::Int64, false),
        ("rk", DataType::Int64, true),
    ]);
    let combined = arrow_schema_from_types(&[
        ("lid", DataType::Int64, false),
        ("lk", DataType::Int64, true),
        ("rid", DataType::Int64, true),
        ("rk", DataType::Int64, true),
    ]);
    let mark_schema = arrow_schema_from_types(&[
        ("lid", DataType::Int64, false),
        ("lk", DataType::Int64, true),
        ("mark", DataType::Bool, true),
    ]);

    // 8 probe morsels (64 rows with hits, misses, NULLs) and 4 build morsels (20 rows with dupes + NULL).
    let left_batches: Vec<ExecBatch> = (0..8i64)
        .map(|m| {
            let rows: Vec<Vec<Value>> = (0..8i64)
                .map(|j| {
                    let lid = m * 8 + j;
                    let lk = if lid % 11 == 0 {
                        Value::Null
                    } else {
                        Value::Int64(lid % 12)
                    };
                    vec![Value::Int64(lid), lk]
                })
                .collect();
            ExecBatch::new(rows_to_record_batch(&l_schema, &rows).unwrap())
        })
        .collect();

    let right_batches_dup: Vec<ExecBatch> = (0..4i64)
        .map(|m| {
            let rows: Vec<Vec<Value>> = (0..5i64)
                .map(|j| {
                    let rid = m * 5 + j;
                    let rk = if rid == 19 {
                        Value::Null
                    } else {
                        Value::Int64(rid % 8)
                    };
                    vec![Value::Int64(rid), rk]
                })
                .collect();
            ExecBatch::new(rows_to_record_batch(&r_schema, &rows).unwrap())
        })
        .collect();

    let right_batches_unique: Vec<ExecBatch> = (0..4i64)
        .map(|m| {
            let rows: Vec<Vec<Value>> = (0..2i64)
                .map(|j| {
                    let k = m * 2 + j;
                    vec![Value::Int64(100 + k), Value::Int64(k)]
                })
                .collect();
            ExecBatch::new(rows_to_record_batch(&r_schema, &rows).unwrap())
        })
        .collect();

    let lk = vec![VecExpr::Column {
        index: 1,
        name: "lk".into(),
        data_type: DataType::Int64,
    }];
    let rk = vec![VecExpr::Column {
        index: 1,
        name: "rk".into(),
        data_type: DataType::Int64,
    }];

    let run_with_workers = |workers: usize,
                            kind: JoinKind,
                            null_safe: bool,
                            right_batches: &[ExecBatch],
                            out_schema: &SchemaRef|
     -> Vec<Vec<Value>> {
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&r_schema),
            rk.clone(),
            vec![null_safe],
        ));
        let p_b = Pipeline::new(
            "par_hj_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                right_batches.to_vec(),
            )),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
        );
        let out_buf = Arc::new(ResultBuffer::new());
        let p_p = Pipeline::new(
            "par_hj_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                left_batches.clone(),
            )),
            vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                state,
                kind,
                lk.clone(),
                None,
                Arc::clone(&combined),
                Arc::clone(out_schema),
            ))],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        let cfg = ExecutionConfig {
            worker_threads: workers,
            target_batch_size: 16,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipelines(&[p_b, p_p], &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows.sort_by_key(|r| r.iter().cloned().map(OrdValue).collect::<Vec<_>>());
        rows
    };

    for (kind, null_safe, right_batches, out_schema) in [
        (JoinKind::Inner, false, &right_batches_dup, &combined),
        (JoinKind::Inner, true, &right_batches_dup, &combined),
        (JoinKind::Left, false, &right_batches_dup, &combined),
        (JoinKind::Semi, false, &right_batches_dup, &l_schema),
        (JoinKind::Anti, false, &right_batches_dup, &l_schema),
        (JoinKind::Single, false, &right_batches_unique, &combined),
        (
            JoinKind::Mark { is_in: false },
            false,
            &right_batches_dup,
            &mark_schema,
        ),
    ] {
        let single = run_with_workers(1, kind, null_safe, right_batches, out_schema);
        let parallel = run_with_workers(4, kind, null_safe, right_batches, out_schema);
        assert!(
            !single.is_empty(),
            "expected non-empty output for {kind:?} (null_safe={null_safe})"
        );
        assert_eq!(
            parallel, single,
            "worker_threads=4 diverged from worker_threads=1 for {kind:?} (null_safe={null_safe})"
        );
    }
}

#[test]
fn index_nested_loop_join_mvcc_visibility_widen_filters_and_residual_end_to_end() {
    use crate::{ColumnDef, Database, DbConfig};

    let dir = temp_db_dir("inlj_mvcc_e2e");
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                sync_on_commit: false,
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let tid = db
        .create_table(
            "r",
            vec![
                ColumnDef::new("rk", DataType::Int64, false),
                ColumnDef::new("val", DataType::Int64, false),
                ColumnDef::new("tag", DataType::VarChar, false),
            ],
        )
        .unwrap();
    let iid = db.create_index("idx_rk", tid, vec![0], false).unwrap();

    // 1. Committed baseline rows (some will be deleted before the read snapshot).
    let (rid_del_10, rid_del_20) = {
        let mut w = db.begin_txn();
        // Live match: rk=10, val=5 -> scaled = 51, passes right_filters (scaled >= 30) & residual (51 > 45).
        w.insert(
            tid,
            vec![
                Value::Int64(10),
                Value::Int64(5),
                Value::VarChar("live_match".into()),
            ],
        )
        .unwrap();
        // Live but rejected by right_filters (val=1 -> scaled=11 < 30).
        w.insert(
            tid,
            vec![
                Value::Int64(10),
                Value::Int64(1),
                Value::VarChar("filtered_by_right".into()),
            ],
        )
        .unwrap();
        // Live & passes right_filters (val=4 -> scaled=41 >= 30), rejected by residual_on (41 <= 45).
        w.insert(
            tid,
            vec![
                Value::Int64(10),
                Value::Int64(4),
                Value::VarChar("filtered_by_residual".into()),
            ],
        )
        .unwrap();
        // Rows to delete before snapshot (index entries exist, MVCC versions are deleted).
        let rid_del_10 = w
            .insert(
                tid,
                vec![
                    Value::Int64(10),
                    Value::Int64(9),
                    Value::VarChar("deleted_10".into()),
                ],
            )
            .unwrap();
        let rid_del_20 = w
            .insert(
                tid,
                vec![
                    Value::Int64(20),
                    Value::Int64(9),
                    Value::VarChar("deleted_20".into()),
                ],
            )
            .unwrap();
        w.commit().unwrap();
        (rid_del_10, rid_del_20)
    };

    // 2. Delete both deleted_* rows and commit before snapshot.
    {
        let mut w_del = db.begin_txn();
        assert!(w_del.delete(tid, rid_del_10).unwrap());
        assert!(w_del.delete(tid, rid_del_20).unwrap());
        w_del.commit().unwrap();
    }

    // 3. Aborted insert before snapshot (must be invisible).
    {
        let mut w_abort = db.begin_txn();
        w_abort
            .insert(
                tid,
                vec![
                    Value::Int64(10),
                    Value::Int64(99),
                    Value::VarChar("aborted_10".into()),
                ],
            )
            .unwrap();
        w_abort
            .insert(
                tid,
                vec![
                    Value::Int64(20),
                    Value::Int64(99),
                    Value::VarChar("aborted_20".into()),
                ],
            )
            .unwrap();
        w_abort.abort().unwrap();
    }

    // 4. Uncommitted in-flight write txn held open across the read snapshot.
    let mut w_uncommitted = db.begin_txn();
    w_uncommitted
        .insert(
            tid,
            vec![
                Value::Int64(10),
                Value::Int64(88),
                Value::VarChar("uncommitted_10".into()),
            ],
        )
        .unwrap();
    w_uncommitted
        .insert(
            tid,
            vec![
                Value::Int64(20),
                Value::Int64(88),
                Value::VarChar("uncommitted_20".into()),
            ],
        )
        .unwrap();

    // 5. Open read snapshot BEFORE future committed writes.
    let txn = db.begin_owned_txn();

    // 6. Future committed insert AFTER read snapshot opened (must be invisible to `txn`).
    {
        let mut w_future = db.begin_txn();
        w_future
            .insert(
                tid,
                vec![
                    Value::Int64(10),
                    Value::Int64(77),
                    Value::VarChar("future_10".into()),
                ],
            )
            .unwrap();
        w_future
            .insert(
                tid,
                vec![
                    Value::Int64(20),
                    Value::Int64(77),
                    Value::VarChar("future_20".into()),
                ],
            )
            .unwrap();
        w_future.commit().unwrap();
    }

    let l_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, true),
        ("min_scaled", DataType::Int64, false),
    ]);
    let r_compact_schema = arrow_schema_from_types(&[
        ("rk", DataType::Int64, false),
        ("val", DataType::Int64, false),
        ("tag", DataType::VarChar, false),
    ]);
    // Widened right schema computes `scaled = val * 10 + 1` and reorders `(tag, scaled)`.
    let r_widened_schema = arrow_schema_from_types(&[
        ("tag", DataType::VarChar, false),
        ("scaled", DataType::Int64, false),
    ]);
    let combined_non_null = arrow_schema_from_types(&[
        ("lk", DataType::Int64, true),
        ("min_scaled", DataType::Int64, false),
        ("tag", DataType::VarChar, false),
        ("scaled", DataType::Int64, false),
    ]);
    let combined_nullable = arrow_schema_from_types(&[
        ("lk", DataType::Int64, true),
        ("min_scaled", DataType::Int64, false),
        ("tag", DataType::VarChar, true),
        ("scaled", DataType::Int64, true),
    ]);
    let mark_schema = arrow_schema_from_types(&[
        ("lk", DataType::Int64, true),
        ("min_scaled", DataType::Int64, false),
        ("mark", DataType::Bool, false),
    ]);

    let left_batch = ExecBatch::new(
        rows_to_record_batch(
            &l_schema,
            &[
                vec![Value::Int64(10), Value::Int64(45)],
                vec![Value::Int64(20), Value::Int64(10)],
                vec![Value::Null, Value::Int64(10)],
            ],
        )
        .unwrap(),
    );
    let probe_exprs = vec![VecExpr::Column {
        index: 0,
        name: "lk".into(),
        data_type: DataType::Int64,
    }];
    let scaled_expr = VecExpr::Binary {
        left: Box::new(VecExpr::Binary {
            left: Box::new(VecExpr::Column {
                index: 1,
                name: "val".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Mul,
            right: Box::new(VecExpr::Literal(Value::Int64(10))),
        }),
        op: BinaryOp::Add,
        right: Box::new(VecExpr::Literal(Value::Int64(1))),
    };
    let widen_exprs = vec![
        VecExpr::Column {
            index: 2,
            name: "tag".into(),
            data_type: DataType::VarChar,
        },
        scaled_expr,
    ];
    // `right_filters` evaluates on `r_widened_schema`: `scaled >= 30` (drops val=1 => 11).
    let right_filter = VecExpr::Binary {
        left: Box::new(VecExpr::Column {
            index: 1,
            name: "scaled".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Ge,
        right: Box::new(VecExpr::Literal(Value::Int64(30))),
    };
    // `residual_on` evaluates on `combined`: `scaled > min_scaled` (col 3 > col 1; drops val=4 => 41).
    let residual_on = VecExpr::Binary {
        left: Box::new(VecExpr::Column {
            index: 3,
            name: "scaled".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Gt,
        right: Box::new(VecExpr::Column {
            index: 1,
            name: "min_scaled".into(),
            data_type: DataType::Int64,
        }),
    };

    let cfg = ExecutionConfig {
        target_batch_size: 4,
        worker_threads: 1,
        ..ExecutionConfig::default()
    };

    let run_inlj = |kind: JoinKind, out_schema: SchemaRef| -> Vec<Vec<Value>> {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
        let out_buf = Arc::new(ResultBuffer::new());
        let op = IndexNestedLoopJoinOp::new(
            kind,
            tid,
            iid,
            vec![DataType::Int64],
            probe_exprs.clone(),
            vec![0, 1, 2],
            false,
            Arc::clone(&r_compact_schema),
            widen_exprs.clone(),
            vec![DataType::VarChar, DataType::Int64],
            Arc::clone(&r_widened_schema),
            vec![right_filter.clone()],
            Some(residual_on.clone()),
            Arc::clone(&combined_non_null),
            out_schema,
        );
        let p = Pipeline::new(
            "inlj_mvcc",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(op)],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p], &ctx).unwrap();
        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows
    };

    // Only `(10, 45) -> ("live_match", 51)` survives MVCC + right_filters + residual_on.
    assert_eq!(
        run_inlj(JoinKind::Inner, Arc::clone(&combined_non_null)),
        vec![vec![
            Value::Int64(10),
            Value::Int64(45),
            Value::VarChar("live_match".into()),
            Value::Int64(51),
        ]]
    );
    assert_eq!(
        run_inlj(JoinKind::Left, Arc::clone(&combined_nullable)),
        vec![
            vec![
                Value::Int64(10),
                Value::Int64(45),
                Value::VarChar("live_match".into()),
                Value::Int64(51),
            ],
            vec![Value::Int64(20), Value::Int64(10), Value::Null, Value::Null],
            vec![Value::Null, Value::Int64(10), Value::Null, Value::Null],
        ]
    );
    // Single succeeds because all invisible/filtered rows are excluded, leaving exactly 1 match for lk=10!
    assert_eq!(
        run_inlj(JoinKind::Single, Arc::clone(&combined_nullable)),
        vec![
            vec![
                Value::Int64(10),
                Value::Int64(45),
                Value::VarChar("live_match".into()),
                Value::Int64(51),
            ],
            vec![Value::Int64(20), Value::Int64(10), Value::Null, Value::Null],
            vec![Value::Null, Value::Int64(10), Value::Null, Value::Null],
        ]
    );
    assert_eq!(
        run_inlj(JoinKind::Semi, Arc::clone(&l_schema)),
        vec![vec![Value::Int64(10), Value::Int64(45)]]
    );
    assert_eq!(
        run_inlj(JoinKind::Anti, Arc::clone(&l_schema)),
        vec![
            vec![Value::Int64(20), Value::Int64(10)],
            vec![Value::Null, Value::Int64(10)],
        ]
    );
    assert_eq!(
        run_inlj(JoinKind::Mark { is_in: false }, Arc::clone(&mark_schema)),
        vec![
            vec![Value::Int64(10), Value::Int64(45), Value::Bool(true)],
            vec![Value::Int64(20), Value::Int64(10), Value::Bool(false)],
            vec![Value::Null, Value::Int64(10), Value::Bool(false)],
        ]
    );

    w_uncommitted.abort().unwrap();
    txn.finish_readonly().unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn chained_grace_hash_join_respects_downstream_radix_headroom() {
    let schema_a = arrow_schema_from_types(&[
        ("a_id", DataType::Int64, false),
        ("a_k", DataType::Int64, false),
    ]);
    let schema_b = arrow_schema_from_types(&[
        ("b_id", DataType::Int64, false),
        ("b_k", DataType::Int64, false),
        ("b_pad", DataType::VarChar, false),
    ]);
    let schema_c = arrow_schema_from_types(&[
        ("c_k", DataType::Int64, false),
        ("c_label", DataType::VarChar, false),
    ]);
    let ab_schema = arrow_schema_from_types(&[
        ("a_id", DataType::Int64, false),
        ("a_k", DataType::Int64, false),
        ("b_id", DataType::Int64, false),
        ("b_k", DataType::Int64, false),
        ("b_pad", DataType::VarChar, false),
    ]);
    let abc_schema = arrow_schema_from_types(&[
        ("a_id", DataType::Int64, false),
        ("a_k", DataType::Int64, false),
        ("b_id", DataType::Int64, false),
        ("b_k", DataType::Int64, false),
        ("b_pad", DataType::VarChar, false),
        ("c_k", DataType::Int64, false),
        ("c_label", DataType::VarChar, false),
    ]);

    // Deterministic dataset sized so a single depth-0 build partition of `b` sits right
    // under the legacy 72 KiB part_budget (~60 KiB) while emitting many rows into join 2's
    // downstream RadixPartitionWriter under a strict 128 KiB hard limit.
    let rows_a: Vec<_> = (0..640i64)
        .map(|i| vec![Value::Int64(i), Value::Int64(i % 320)])
        .collect();
    let pad_b = "B".repeat(500);
    let rows_b: Vec<_> = (0..640i64)
        .map(|i| {
            vec![
                Value::Int64(i),
                Value::Int64(i % 320),
                Value::VarChar(format!("b{i:04}_{pad_b}")),
            ]
        })
        .collect();
    let pad_c = "C".repeat(600);
    let rows_c: Vec<_> = (0..320i64)
        .map(|i| vec![Value::Int64(i), Value::VarChar(format!("c{i:04}_{pad_c}"))])
        .collect();

    let batch_a = ExecBatch::new(rows_to_record_batch(&schema_a, &rows_a).unwrap());
    let batch_b = ExecBatch::new(rows_to_record_batch(&schema_b, &rows_b).unwrap());
    let batch_c = ExecBatch::new(rows_to_record_batch(&schema_c, &rows_c).unwrap());

    let config = ExecutionConfig {
        memory_limit_bytes: 128 * 1024,
        spill_trigger_ratio: 0.75,
        worker_threads: 1,
        target_batch_size: 256,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);

    let key_col = |index: usize, name: &str| VecExpr::Column {
        index,
        name: name.into(),
        data_type: DataType::Int64,
    };

    let mut state_ab =
        HashJoinState::new(Arc::clone(&schema_b), vec![key_col(1, "b_k")], vec![false]);
    state_ab.hasher = PartitionHasher::from_seed(0x1234_5678_9ABC_DEF0);
    let state_ab = Arc::new(state_ab);

    let mut state_abc =
        HashJoinState::new(Arc::clone(&schema_c), vec![key_col(0, "c_k")], vec![false]);
    state_abc.hasher = PartitionHasher::from_seed(0x0FED_CBA9_8765_4321);
    let state_abc = Arc::new(state_abc);

    let build_pipelines = vec![
        Pipeline::new(
            "build_b",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch_b])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new_for_plan(
                Arc::clone(&state_ab),
                1,
                false,
            )),
        ),
        Pipeline::new(
            "build_c",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch_c])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new_for_plan(
                Arc::clone(&state_abc),
                1,
                false,
            )),
        ),
    ];

    // Add competing pressure during lazy streaming probe to force the tight chained headroom path.
    execute_pipelines(&build_pipelines, &ctx).unwrap();
    assert!(state_ab.is_spilled());
    assert!(state_abc.is_spilled());
    let mut competing = ctx.memory_manager().reserve("chained_competing", None);
    competing.try_grow(32 * 1024).unwrap();
    let mut stream = crate::exec::pipeline::PipelineBatchIter::new(
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch_a])),
        vec![
            crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                Arc::clone(&state_ab),
                JoinKind::Inner,
                vec![key_col(1, "a_k")],
                None,
                Arc::clone(&ab_schema),
                Arc::clone(&ab_schema),
            )),
            crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                Arc::clone(&state_abc),
                JoinKind::Inner,
                vec![key_col(3, "b_k")],
                None,
                Arc::clone(&abc_schema),
                Arc::clone(&abc_schema),
            )),
        ],
    );
    let mut total_rows = 0usize;
    while let Some(batch) = stream.next_batch(&ctx).unwrap() {
        total_rows += batch.num_rows();
    }
    drop(stream);
    drop(competing);
    // Each of 320 keys appears twice in `a`, twice in `b`, and once in `c` => 320 * 4 = 1280.
    assert_eq!(total_rows, 1_280);
    drop(build_pipelines);
    drop(state_ab);
    drop(state_abc);
    assert!(ctx.memory_manager().peak_bytes() <= config.memory_limit_bytes);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}
