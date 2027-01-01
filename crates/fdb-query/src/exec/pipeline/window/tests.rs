#[test]
fn a3_delayed_prefix_suffix_and_peer_frames_match_ram_across_runs() {
    use WindowFrameBoundSpec::*;
    use WindowFuncKind::*;
    let batches = replay_window_batches(
        641,
        &[
            ("k", DataType::Int64, false),
            ("x", DataType::Float64, true),
        ],
        |i| {
            vec![
                Value::Int64((i / 173) as i64),
                match i % 5 {
                    0 => Value::Float64(1.0e16),
                    1 => Value::Float64(1.0),
                    2 => Value::Float64(-1.0e16),
                    3 => Value::Null,
                    _ => Value::Float64(2.0),
                },
            ]
        },
    );
    let order = vec![SortKeySpec {
        expr: window_col(0, DataType::Int64),
        asc: true,
        nulls_first: false,
    }];
    for frame in [
        WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: Preceding(1),
            end: Following(1),
        },
        WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: Preceding(2),
            end: Preceding(5),
        },
        WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: Following(1),
            end: UnboundedFollowing,
        },
        window_rows_frame(UnboundedPreceding, Preceding(1)),
        window_rows_frame(UnboundedPreceding, Following(19)),
        window_rows_frame(Preceding(5), UnboundedFollowing),
        window_rows_frame(CurrentRow, UnboundedFollowing),
        window_rows_frame(Following(8), UnboundedFollowing),
        WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: CurrentRow,
            end: CurrentRow,
        },
        WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: CurrentRow,
            end: UnboundedFollowing,
        },
    ] {
        let funcs = [Sum, Avg, Min, Max, FirstValue, LastValue, Count, CountStar]
            .into_iter()
            .map(|func| VecWindowFunc {
                func,
                frame,
                args: if func == CountStar {
                    vec![]
                } else {
                    vec![window_col(1, DataType::Float64)]
                },
                output_type: if matches!(func, Count | CountStar) {
                    DataType::Int64
                } else {
                    DataType::Float64
                },
            })
            .collect::<Vec<_>>();
        let ram = replay_window_test(
            &batches,
            funcs.clone(),
            order.clone(),
            8 * 1024 * 1024,
            false,
        )
        .unwrap();
        let spill = replay_window_test(&batches, funcs, order.clone(), 256 * 1024, true).unwrap();
        if frame.end == Preceding(1) {
            assert_eq!(spill[3].0[2], Value::Float64(1.0));
        }
        assert_eq!(spill, ram, "{frame:?}");
    }
}

use std::sync::atomic::AtomicBool;

use super::*;
use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
use crate::exec::pipeline::spool::SpoolSource;
use crate::exec::pipeline::{Pipeline, PipelineSource, execute_pipeline};
use crate::exec::{AtomicExecutionStats, ExecutionConfig};
use crate::sql::expr::BoundExpr;

#[test]
fn window_sink_evaluates_ranking_lag_lead_and_running_and_sliding_frames() {
    let in_schema = arrow_schema_from_types(&[
        ("dept", DataType::VarChar, true),
        ("sal", DataType::Int64, true),
    ]);
    let out_schema = arrow_schema_from_types(&[
        ("dept", DataType::VarChar, true),
        ("sal", DataType::Int64, true),
        ("rn", DataType::Int64, false),
        ("rk", DataType::Int64, false),
        ("drk", DataType::Int64, false),
        ("prev_sal", DataType::Int64, true),
        ("run_sum_range", DataType::Int64, true),
        ("slide_sum_rows", DataType::Int64, true),
    ]);

    let batch = ExecBatch::new(
        rows_to_record_batch(
            &in_schema,
            &[
                vec![Value::VarChar("eng".into()), Value::Int64(100)],
                vec![Value::VarChar("eng".into()), Value::Int64(100)],
                vec![Value::VarChar("eng".into()), Value::Int64(200)],
                vec![Value::VarChar("hr".into()), Value::Int64(50)],
            ],
        )
        .unwrap(),
    );

    let col_dept = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "dept".into(),
        data_type: DataType::VarChar,
    });
    let col_sal = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 1,
        name: "sal".into(),
        data_type: DataType::Int64,
    });

    let range_default = WindowFrameSpec {
        units: WindowFrameUnits::Range,
        start: WindowFrameBoundSpec::UnboundedPreceding,
        end: WindowFrameBoundSpec::CurrentRow,
    };
    let rows_sliding = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::Preceding(1),
        end: WindowFrameBoundSpec::CurrentRow,
    };

    let funcs = vec![
        VecWindowFunc {
            func: WindowFuncKind::RowNumber,
            args: vec![],
            frame: range_default,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Rank,
            args: vec![],
            frame: range_default,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::DenseRank,
            args: vec![],
            frame: range_default,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Lag,
            args: vec![
                col_sal.clone(),
                VecExpr::Literal(Value::Int64(1)),
                VecExpr::Literal(Value::Int64(-1)),
            ],
            frame: range_default,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_sal.clone()],
            frame: range_default,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_sal.clone()],
            frame: rows_sliding,
            output_type: DataType::Int64,
        },
    ];

    let out_spool = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "win",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            in_schema,
            out_schema,
            vec![col_dept],
            vec![SortKeySpec {
                expr: col_sal,
                asc: true,
                nulls_first: false,
            }],
            funcs,
            Arc::clone(&out_spool),
        )),
    );

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&p, &ctx).unwrap();

    let mut rows = Vec::new();
    for b in out_spool.batches() {
        b.append_rows(&mut rows).unwrap();
    }
    assert_eq!(
        rows,
        vec![
            // eng, 100 (peer group [0..=1]): rn=1, rk=1, drk=1, lag=-1, range_sum=200, slide=100
            vec![
                Value::VarChar("eng".into()),
                Value::Int64(100),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(-1),
                Value::Int64(200),
                Value::Int64(100),
            ],
            // eng, 100 (peer group [0..=1]): rn=2, rk=1, drk=1, lag=100, range_sum=200, slide=200
            vec![
                Value::VarChar("eng".into()),
                Value::Int64(100),
                Value::Int64(2),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(100),
                Value::Int64(200),
                Value::Int64(200),
            ],
            // eng, 200: rn=3, rk=3, drk=2, lag=100, range_sum=400, slide=300
            vec![
                Value::VarChar("eng".into()),
                Value::Int64(200),
                Value::Int64(3),
                Value::Int64(3),
                Value::Int64(2),
                Value::Int64(100),
                Value::Int64(400),
                Value::Int64(300),
            ],
            // hr, 50: rn=1, rk=1, drk=1, lag=-1, range_sum=50, slide=50
            vec![
                Value::VarChar("hr".into()),
                Value::Int64(50),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(-1),
                Value::Int64(50),
                Value::Int64(50),
            ],
        ]
    );
}

#[test]
fn window_dynamic_mixed_type_order_by_returns_sql_exec_error_without_panic() {
    let in_schema = arrow_schema_from_types(&[
        ("flag", DataType::Bool, false),
        ("n", DataType::Int64, false),
        ("s", DataType::VarChar, false),
    ]);
    let out_schema = arrow_schema_from_types(&[
        ("flag", DataType::Bool, false),
        ("n", DataType::Int64, false),
        ("s", DataType::VarChar, false),
        ("rn", DataType::Int64, false),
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
    let batch = ExecBatch::new(rows_to_record_batch(&in_schema, &rows).unwrap());

    let mixed_expr = VecExpr::Case {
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
    };

    let frame = WindowFrameSpec {
        units: WindowFrameUnits::Range,
        start: WindowFrameBoundSpec::UnboundedPreceding,
        end: WindowFrameBoundSpec::CurrentRow,
    };
    let funcs = vec![VecWindowFunc {
        func: WindowFuncKind::RowNumber,
        args: vec![],
        frame,
        output_type: DataType::Int64,
    }];

    let out_spool = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "win_dyn_order_err",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            in_schema,
            out_schema,
            vec![],
            vec![SortKeySpec {
                expr: mixed_expr,
                asc: true,
                nulls_first: false,
            }],
            funcs,
            out_spool,
        )),
    );

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let err = execute_pipeline(&p, &ctx).unwrap_err();
    assert!(
        matches!(err, Error::SqlExec(_)),
        "expected SqlExec error from WindowSink dynamic ORDER BY, got {err:?}"
    );
}

#[test]
fn window_dynamic_mixed_type_partition_by_groups_cleanly() {
    use std::collections::BTreeMap;

    let in_schema = arrow_schema_from_types(&[
        ("flag", DataType::Bool, false),
        ("n", DataType::Int64, true),
        ("s", DataType::VarChar, true),
        ("id", DataType::Int64, false),
    ]);
    let out_schema = arrow_schema_from_types(&[
        ("flag", DataType::Bool, false),
        ("n", DataType::Int64, true),
        ("s", DataType::VarChar, true),
        ("id", DataType::Int64, false),
        ("rn", DataType::Int64, false),
    ]);

    // 64 interleaved rows across 5 dynamic partition keys:
    // NULL (12), Int64(0) (13), Int64(1) (13), VarChar("a") (13), VarChar("b") (13).
    let rows: Vec<Vec<Value>> = (0..64i64)
        .map(|i| match i % 5 {
            0 => vec![
                Value::Bool(true),
                Value::Int64(0),
                Value::Null,
                Value::Int64(i),
            ],
            1 => vec![
                Value::Bool(false),
                Value::Null,
                Value::VarChar("a".into()),
                Value::Int64(i),
            ],
            2 => vec![
                Value::Bool(true),
                Value::Int64(1),
                Value::Null,
                Value::Int64(i),
            ],
            3 => vec![
                Value::Bool(false),
                Value::Null,
                Value::VarChar("b".into()),
                Value::Int64(i),
            ],
            _ => vec![Value::Bool(true), Value::Null, Value::Null, Value::Int64(i)],
        })
        .collect();
    let batch = ExecBatch::new(rows_to_record_batch(&in_schema, &rows).unwrap());

    let part_expr = VecExpr::Case {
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
    };
    let id_expr = VecExpr::Column {
        index: 3,
        name: "id".into(),
        data_type: DataType::Int64,
    };

    let frame = WindowFrameSpec {
        units: WindowFrameUnits::Range,
        start: WindowFrameBoundSpec::UnboundedPreceding,
        end: WindowFrameBoundSpec::CurrentRow,
    };
    let funcs = vec![VecWindowFunc {
        func: WindowFuncKind::RowNumber,
        args: vec![],
        frame,
        output_type: DataType::Int64,
    }];

    let out_spool = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "win_dyn_part",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            in_schema,
            out_schema,
            vec![part_expr],
            vec![SortKeySpec {
                expr: id_expr,
                asc: true,
                nulls_first: false,
            }],
            funcs,
            Arc::clone(&out_spool),
        )),
    );

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&p, &ctx).unwrap();

    let mut out_rows = Vec::new();
    for b in out_spool.batches() {
        b.append_rows(&mut out_rows).unwrap();
    }
    assert_eq!(out_rows.len(), 64);

    let mut by_part: BTreeMap<OrdValue, Vec<(i64, i64)>> = BTreeMap::new();
    for r in out_rows {
        let key = match r[0] {
            Value::Bool(true) => OrdValue(r[1].clone()),
            Value::Bool(false) => OrdValue(r[2].clone()),
            _ => unreachable!(),
        };
        let Value::Int64(id) = r[3] else {
            unreachable!();
        };
        let Value::Int64(rn) = r[4] else {
            unreachable!();
        };
        by_part.entry(key).or_default().push((id, rn));
    }

    assert_eq!(by_part.len(), 5);
    let expected_counts = [
        (OrdValue(Value::Null), 12usize),
        (OrdValue(Value::Int64(0)), 13),
        (OrdValue(Value::Int64(1)), 13),
        (OrdValue(Value::VarChar("a".into())), 13),
        (OrdValue(Value::VarChar("b".into())), 13),
    ];
    for (key, expected_len) in expected_counts {
        let entries = by_part.get(&key).expect("missing partition");
        assert_eq!(entries.len(), expected_len, "wrong row count for {key:?}");
        for (pos, &(id, rn)) in entries.iter().enumerate() {
            assert_eq!(rn, (pos + 1) as i64);
            if pos > 0 {
                assert!(entries[pos - 1].0 < id);
            }
        }
    }
}

#[cfg(target_pointer_width = "64")]
#[test]
fn window_sink_and_partition_and_sort_reject_zero_col_batch_exceeding_u32_max() {
    use crate::exec::batch::zero_col_record_batch;

    let in_schema = arrow_schema_from_types(&[]);
    let out_schema = arrow_schema_from_types(&[("rn", DataType::Int64, false)]);
    let huge_rows = (u32::MAX as usize) + 1;
    let huge = ExecBatch::new(zero_col_record_batch(Arc::clone(&in_schema), huge_rows).unwrap());

    let part_err = partition_and_sort(&huge, &[], &[], &[], None, false).unwrap_err();
    assert!(
        matches!(part_err, Error::SqlExec(_)),
        "expected SqlExec error from partition_and_sort, got {part_err:?}"
    );

    let frame = WindowFrameSpec {
        units: WindowFrameUnits::Range,
        start: WindowFrameBoundSpec::UnboundedPreceding,
        end: WindowFrameBoundSpec::CurrentRow,
    };
    let funcs = vec![VecWindowFunc {
        func: WindowFuncKind::RowNumber,
        args: vec![],
        frame,
        output_type: DataType::Int64,
    }];
    let out_spool = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "win_u32_overflow",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![huge])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            in_schema,
            out_schema,
            vec![],
            vec![],
            funcs,
            out_spool,
        )),
    );
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let win_err = execute_pipeline(&p, &ctx).unwrap_err();
    assert!(
        matches!(win_err, Error::SqlExec(_)),
        "expected SqlExec error from WindowSink, got {win_err:?}"
    );
}

#[test]
fn window_sum_i64_avoids_spurious_intermediate_overflow_and_detects_true_overflow() {
    let in_schema =
        arrow_schema_from_types(&[("k", DataType::Int64, false), ("v", DataType::Int64, false)]);
    let out_schema = arrow_schema_from_types(&[
        ("k", DataType::Int64, false),
        ("v", DataType::Int64, false),
        ("sum_prefix", DataType::Int64, true),
        ("sum_slide", DataType::Int64, true),
    ]);
    let col_k = VecExpr::Column {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    };
    let col_v = VecExpr::Column {
        index: 1,
        name: "v".into(),
        data_type: DataType::Int64,
    };

    let frames = [
        WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        },
        WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::Preceding(2),
            end: WindowFrameBoundSpec::Following(2),
        },
    ];

    let vals = [i64::MAX, 1, -10];
    let perms = [
        [0usize, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for perm in perms {
        let batches: Vec<ExecBatch> = perm
            .iter()
            .map(|&idx| {
                ExecBatch::new(
                    rows_to_record_batch(
                        &in_schema,
                        &[vec![Value::Int64(1), Value::Int64(vals[idx])]],
                    )
                    .unwrap(),
                )
            })
            .collect();
        for workers in [1usize, 4] {
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "win_sum_i64_det",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches.clone())),
                vec![],
                crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                    Arc::clone(&in_schema),
                    Arc::clone(&out_schema),
                    vec![],
                    vec![SortKeySpec {
                        expr: col_k.clone(),
                        asc: true,
                        nulls_first: false,
                    }],
                    vec![
                        VecWindowFunc {
                            func: WindowFuncKind::Sum,
                            args: vec![col_v.clone()],
                            frame: frames[0],
                            output_type: DataType::Int64,
                        },
                        VecWindowFunc {
                            func: WindowFuncKind::Sum,
                            args: vec![col_v.clone()],
                            frame: frames[1],
                            output_type: DataType::Int64,
                        },
                    ],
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
            assert_eq!(rows.len(), 3);
            for r in rows {
                assert_eq!(r[2], Value::Int64(i64::MAX - 9));
                assert_eq!(r[3], Value::Int64(i64::MAX - 9));
            }
        }
    }

    // True frame overflow still returns Error::SqlExec.
    let ovf_batch = ExecBatch::new(
        rows_to_record_batch(
            &in_schema,
            &[
                vec![Value::Int64(1), Value::Int64(i64::MAX)],
                vec![Value::Int64(1), Value::Int64(i64::MAX)],
                vec![Value::Int64(1), Value::Int64(-1)],
            ],
        )
        .unwrap(),
    );
    let out_spool = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "win_sum_i64_true_ovf",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![ovf_batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            Arc::clone(&in_schema),
            Arc::clone(&out_schema),
            vec![],
            vec![SortKeySpec {
                expr: col_k,
                asc: true,
                nulls_first: false,
            }],
            vec![
                VecWindowFunc {
                    func: WindowFuncKind::Sum,
                    args: vec![col_v.clone()],
                    frame: frames[0],
                    output_type: DataType::Int64,
                },
                VecWindowFunc {
                    func: WindowFuncKind::Sum,
                    args: vec![col_v],
                    frame: frames[1],
                    output_type: DataType::Int64,
                },
            ],
            out_spool,
        )),
    );
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::SqlExec(_))));
}

#[test]
fn window_large_rows_frame_bounds_do_not_overflow_or_wrap() {
    let in_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("x", DataType::Int64, false),
    ]);
    let out_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("x", DataType::Int64, false),
        ("suffix_sum", DataType::Int64, true),
        ("prefix_sum", DataType::Int64, true),
        ("empty_sum_foll", DataType::Int64, true),
        ("empty_cnt_foll", DataType::Int64, false),
        ("empty_cnt_star_foll", DataType::Int64, false),
        ("empty_sum_prec", DataType::Int64, true),
    ]);
    let batch = ExecBatch::new(
        rows_to_record_batch(
            &in_schema,
            &[
                vec![Value::Int64(1), Value::Int64(10)],
                vec![Value::Int64(2), Value::Int64(20)],
                vec![Value::Int64(3), Value::Int64(30)],
            ],
        )
        .unwrap(),
    );
    let col_id = VecExpr::Column {
        index: 0,
        name: "id".into(),
        data_type: DataType::Int64,
    };
    let col_x = VecExpr::Column {
        index: 1,
        name: "x".into(),
        data_type: DataType::Int64,
    };

    let frame_suffix = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::CurrentRow,
        end: WindowFrameBoundSpec::Following(i64::MAX as u64),
    };
    let frame_prefix = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::Preceding(u64::MAX),
        end: WindowFrameBoundSpec::CurrentRow,
    };
    let frame_empty_following = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::Following(u64::MAX),
        end: WindowFrameBoundSpec::Following(u64::MAX),
    };
    let frame_empty_preceding = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::Preceding(u64::MAX),
        end: WindowFrameBoundSpec::Preceding(u64::MAX),
    };

    let funcs = vec![
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_x.clone()],
            frame: frame_suffix,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_x.clone()],
            frame: frame_prefix,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_x.clone()],
            frame: frame_empty_following,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Count,
            args: vec![col_x.clone()],
            frame: frame_empty_following,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::CountStar,
            args: vec![],
            frame: frame_empty_following,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_x],
            frame: frame_empty_preceding,
            output_type: DataType::Int64,
        },
    ];

    let out_spool = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "win_large_bounds",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            in_schema,
            out_schema,
            vec![],
            vec![SortKeySpec {
                expr: col_id,
                asc: true,
                nulls_first: false,
            }],
            funcs,
            Arc::clone(&out_spool),
        )),
    );
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&p, &ctx).unwrap();

    let mut rows = Vec::new();
    for b in out_spool.batches() {
        b.append_rows(&mut rows).unwrap();
    }
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Int64(10),
                Value::Int64(60),
                Value::Int64(10),
                Value::Null,
                Value::Int64(0),
                Value::Int64(0),
                Value::Null,
            ],
            vec![
                Value::Int64(2),
                Value::Int64(20),
                Value::Int64(50),
                Value::Int64(30),
                Value::Null,
                Value::Int64(0),
                Value::Int64(0),
                Value::Null,
            ],
            vec![
                Value::Int64(3),
                Value::Int64(30),
                Value::Int64(30),
                Value::Int64(60),
                Value::Null,
                Value::Int64(0),
                Value::Int64(0),
                Value::Null,
            ],
        ]
    );
}

#[test]
fn window_lag_lead_evaluates_fallible_args_lazily() {
    use crate::sql::expr::BinaryOp;

    let in_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("x", DataType::Int64, false),
        ("y", DataType::Int64, false),
        ("z", DataType::Int64, false),
    ]);
    let out_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("x", DataType::Int64, false),
        ("y", DataType::Int64, false),
        ("z", DataType::Int64, false),
        ("lag_def_lazy", DataType::Int64, true),
        ("lag_zero_off", DataType::Int64, true),
        ("lag_null_off", DataType::Int64, true),
        ("lag_val_lazy", DataType::Int64, true),
        ("lead_val_lazy", DataType::Int64, true),
    ]);

    // Row 0: x=10, y=2 (used by LAG default 100/y -> 50), z=0 (never targeted by LEAD(100/z, 1, 0))
    // Row 1: x=0 (never targeted by LAG(100/x, 1, 0)), y=0 (never used by LAG default), z=5
    let batch = ExecBatch::new(
        rows_to_record_batch(
            &in_schema,
            &[
                vec![
                    Value::Int64(1),
                    Value::Int64(10),
                    Value::Int64(2),
                    Value::Int64(0),
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(5),
                ],
            ],
        )
        .unwrap(),
    );

    let col_id = VecExpr::Column {
        index: 0,
        name: "id".into(),
        data_type: DataType::Int64,
    };
    let col_x = VecExpr::Column {
        index: 1,
        name: "x".into(),
        data_type: DataType::Int64,
    };
    let col_y = VecExpr::Column {
        index: 2,
        name: "y".into(),
        data_type: DataType::Int64,
    };
    let col_z = VecExpr::Column {
        index: 3,
        name: "z".into(),
        data_type: DataType::Int64,
    };
    let div_100_by = |denom: VecExpr| VecExpr::Binary {
        left: Box::new(VecExpr::Literal(Value::Int64(100))),
        op: BinaryOp::Div,
        right: Box::new(denom),
    };
    let div_1_by_0 = VecExpr::Binary {
        left: Box::new(VecExpr::Literal(Value::Int64(1))),
        op: BinaryOp::Div,
        right: Box::new(VecExpr::Literal(Value::Int64(0))),
    };
    let default_frame = WindowFrameSpec {
        units: WindowFrameUnits::Range,
        start: WindowFrameBoundSpec::UnboundedPreceding,
        end: WindowFrameBoundSpec::CurrentRow,
    };

    let funcs = vec![
        // LAG(x, 1, 100 / y): row 0 -> 100/2 = 50, row 1 -> x[0] = 10 (skips 100/0!)
        VecWindowFunc {
            func: WindowFuncKind::Lag,
            args: vec![
                col_x.clone(),
                VecExpr::Literal(Value::Int64(1)),
                div_100_by(col_y),
            ],
            frame: default_frame,
            output_type: DataType::Int64,
        },
        // LAG(x, 0, 1 / 0): offset 0 never needs default!
        VecWindowFunc {
            func: WindowFuncKind::Lag,
            args: vec![
                col_x.clone(),
                VecExpr::Literal(Value::Int64(0)),
                div_1_by_0.clone(),
            ],
            frame: default_frame,
            output_type: DataType::Int64,
        },
        // LAG(x, NULL, 1 / 0): NULL offset returns NULL without evaluating default!
        VecWindowFunc {
            func: WindowFuncKind::Lag,
            args: vec![col_x.clone(), VecExpr::Literal(Value::Null), div_1_by_0],
            frame: default_frame,
            output_type: DataType::Int64,
        },
        // LAG(100 / x, 1, 0): last row has x = 0, never targeted!
        VecWindowFunc {
            func: WindowFuncKind::Lag,
            args: vec![
                div_100_by(col_x),
                VecExpr::Literal(Value::Int64(1)),
                VecExpr::Literal(Value::Int64(0)),
            ],
            frame: default_frame,
            output_type: DataType::Int64,
        },
        // LEAD(100 / z, 1, 0): first row has z = 0, never targeted!
        VecWindowFunc {
            func: WindowFuncKind::Lead,
            args: vec![
                div_100_by(col_z),
                VecExpr::Literal(Value::Int64(1)),
                VecExpr::Literal(Value::Int64(0)),
            ],
            frame: default_frame,
            output_type: DataType::Int64,
        },
    ];

    let out_spool = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "win_lag_lead_lazy",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            in_schema,
            out_schema,
            vec![],
            vec![SortKeySpec {
                expr: col_id,
                asc: true,
                nulls_first: false,
            }],
            funcs,
            Arc::clone(&out_spool),
        )),
    );
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&p, &ctx).unwrap();

    let mut rows = Vec::new();
    for b in out_spool.batches() {
        b.append_rows(&mut rows).unwrap();
    }
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Int64(10),
                Value::Int64(2),
                Value::Int64(0),
                Value::Int64(50),
                Value::Int64(10),
                Value::Null,
                Value::Int64(0),
                Value::Int64(20),
            ],
            vec![
                Value::Int64(2),
                Value::Int64(0),
                Value::Int64(0),
                Value::Int64(5),
                Value::Int64(10),
                Value::Int64(0),
                Value::Null,
                Value::Int64(10),
                Value::Int64(0),
            ],
        ]
    );
}

#[test]
fn window_frame_functions_evaluate_fallible_args_lazily() {
    use crate::sql::expr::BinaryOp;

    let in_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("x", DataType::Int64, false),
    ]);
    let out_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("x", DataType::Int64, false),
        ("fv", DataType::Int64, true),
        ("lv", DataType::Int64, true),
        ("s", DataType::Int64, true),
        ("a", DataType::Float64, true),
        ("c", DataType::Int64, false),
        ("mn", DataType::Int64, true),
        ("mx", DataType::Int64, true),
    ]);

    let col_id = VecExpr::Column {
        index: 0,
        name: "id".into(),
        data_type: DataType::Int64,
    };
    let col_x = VecExpr::Column {
        index: 1,
        name: "x".into(),
        data_type: DataType::Int64,
    };
    let div_100_by_x = VecExpr::Binary {
        left: Box::new(VecExpr::Literal(Value::Int64(100))),
        op: BinaryOp::Div,
        right: Box::new(col_x),
    };

    let make_funcs = |frame: WindowFrameSpec| {
        vec![
            VecWindowFunc {
                func: WindowFuncKind::FirstValue,
                args: vec![div_100_by_x.clone()],
                frame,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::LastValue,
                args: vec![div_100_by_x.clone()],
                frame,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![div_100_by_x.clone()],
                frame,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Avg,
                args: vec![div_100_by_x.clone()],
                frame,
                output_type: DataType::Float64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Count,
                args: vec![div_100_by_x.clone()],
                frame,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Min,
                args: vec![div_100_by_x.clone()],
                frame,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Max,
                args: vec![div_100_by_x.clone()],
                frame,
                output_type: DataType::Int64,
            },
        ]
    };

    let run_case = |input_rows: &[Vec<Value>], frame: WindowFrameSpec| -> Vec<Vec<Value>> {
        let batch = ExecBatch::new(rows_to_record_batch(&in_schema, input_rows).unwrap());
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win_frame_lazy",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                Arc::clone(&in_schema),
                Arc::clone(&out_schema),
                vec![],
                vec![SortKeySpec {
                    expr: col_id.clone(),
                    asc: true,
                    nulls_first: false,
                }],
                make_funcs(frame),
                Arc::clone(&out_spool),
            )),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();
        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        rows
    };

    // Case 1: Empty frames on all rows (`ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING`) with x = 0.
    let empty_frame = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::Following(2),
        end: WindowFrameBoundSpec::Following(3),
    };
    let empty_rows = run_case(
        &[
            vec![Value::Int64(1), Value::Int64(0)],
            vec![Value::Int64(2), Value::Int64(0)],
        ],
        empty_frame,
    );
    assert_eq!(
        empty_rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Int64(0),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Int64(0),
                Value::Null,
                Value::Null,
            ],
            vec![
                Value::Int64(2),
                Value::Int64(0),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Int64(0),
                Value::Null,
                Value::Null,
            ],
        ]
    );

    // Case 2: `ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING` excludes row 0 (where x = 0).
    let next_only_frame = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::Following(1),
        end: WindowFrameBoundSpec::Following(1),
    };
    let next_rows = run_case(
        &[
            vec![Value::Int64(1), Value::Int64(0)],
            vec![Value::Int64(2), Value::Int64(5)],
        ],
        next_only_frame,
    );
    assert_eq!(
        next_rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(20),
                Value::Int64(20),
                Value::Int64(20),
                Value::Float64(20.0),
                Value::Int64(1),
                Value::Int64(20),
                Value::Int64(20),
            ],
            vec![
                Value::Int64(2),
                Value::Int64(5),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Int64(0),
                Value::Null,
                Value::Null,
            ],
        ]
    );

    // Case 3: `FIRST_VALUE(100 / x)` over `UNBOUNDED PRECEDING AND CURRENT ROW` only ever
    // reads row 0 (x = 5), so row 1 (x = 0) is never evaluated.
    let fv_out_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("x", DataType::Int64, false),
        ("fv", DataType::Int64, true),
    ]);
    let fv_batch = ExecBatch::new(
        rows_to_record_batch(
            &in_schema,
            &[
                vec![Value::Int64(1), Value::Int64(5)],
                vec![Value::Int64(2), Value::Int64(0)],
            ],
        )
        .unwrap(),
    );
    let fv_spool = Arc::new(SpoolBuffer::new());
    let fv_p = Pipeline::new(
        "win_fv_lazy",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![fv_batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            in_schema,
            fv_out_schema,
            vec![],
            vec![SortKeySpec {
                expr: col_id,
                asc: true,
                nulls_first: false,
            }],
            vec![VecWindowFunc {
                func: WindowFuncKind::FirstValue,
                args: vec![div_100_by_x],
                frame: WindowFrameSpec {
                    units: WindowFrameUnits::Rows,
                    start: WindowFrameBoundSpec::UnboundedPreceding,
                    end: WindowFrameBoundSpec::CurrentRow,
                },
                output_type: DataType::Int64,
            }],
            Arc::clone(&fv_spool),
        )),
    );
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&fv_p, &ctx).unwrap();
    let mut fv_rows = Vec::new();
    for b in fv_spool.batches() {
        b.append_rows(&mut fv_rows).unwrap();
    }
    assert_eq!(
        fv_rows,
        vec![
            vec![Value::Int64(1), Value::Int64(5), Value::Int64(20)],
            vec![Value::Int64(2), Value::Int64(0), Value::Int64(20)],
        ]
    );
}

#[test]
fn window_sink_respects_cancellation() {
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

    let in_schema = arrow_schema_from_types(&[("id", DataType::Int64, false)]);
    let out_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("rn", DataType::Int64, false),
    ]);
    let col_id = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "id".into(),
        data_type: DataType::Int64,
    });
    let order_by = vec![SortKeySpec {
        expr: col_id,
        asc: true,
        nulls_first: false,
    }];
    let funcs = vec![VecWindowFunc {
        func: WindowFuncKind::RowNumber,
        args: vec![],
        frame: WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        },
        output_type: DataType::Int64,
    }];
    let batch = ExecBatch::new(
        rows_to_record_batch(&in_schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]]).unwrap(),
    );

    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let live_flag = AtomicBool::new(false);
    let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
    let cancel_flag = AtomicBool::new(true);
    let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

    let out = Arc::new(SpoolBuffer::new());
    let sink = WindowSink::new(
        Arc::clone(&in_schema),
        Arc::clone(&out_schema),
        vec![],
        order_by.clone(),
        funcs.clone(),
        Arc::clone(&out),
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
        "window_mid_cancel",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
            batch.clone(),
            batch,
        ])),
        vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
            fired: AtomicBool::new(false),
        })],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            in_schema,
            out_schema,
            vec![],
            order_by,
            funcs,
            Arc::clone(&mid_out),
        )),
    );
    assert!(matches!(
        execute_pipeline(&p, &mid_ctx),
        Err(Error::Cancelled)
    ));
    assert!(mid_out.batches().is_empty());
}

fn replay_window_test(
    batches: &[ExecBatch],
    funcs: Vec<VecWindowFunc>,
    order_by: Vec<SortKeySpec>,
    memory_limit_bytes: usize,
    spilled: bool,
) -> Result<Vec<(Vec<Value>, i64)>> {
    let input = batches[0].batch.schema();
    let mut fields = input.fields().to_vec();
    fields.extend(funcs.iter().enumerate().map(|(i, wf)| {
        Arc::new(arrow_schema::Field::new(
            format!("window_{i}"),
            wf.output_type.to_arrow_type(),
            true,
        ))
    }));
    let output = Arc::new(SpoolBuffer::new());
    let sink = WindowSink::new(
        input,
        Arc::new(arrow_schema::Schema::new(fields)),
        vec![],
        order_by,
        funcs,
        Arc::clone(&output),
    );
    let cfg = ExecutionConfig {
        memory_limit_bytes,
        target_batch_size: 128,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    if spilled {
        output.spill_output();
        let mut runs = Vec::new();
        for batch in batches.chunks(4) {
            let mut run = SequentialSpillRuns::default();
            for block in batch {
                run.append(block, "test_window_run", &ctx)?;
            }
            runs.extend(run.finish(&ctx)?);
        }
        assert!(runs.len() > 1);
        assert!(runs[0].block_count() > 1);
        sink.eval_and_emit_spilled_partition(&runs, &ctx)?;
    } else {
        let (batch, memory) = sink.prepare_ram_window(batches, true, &ctx)?;
        sink.emit_ram_window(batch, memory, &ctx)?;
    }
    output.seal_checked(&ctx)?;
    let source = SpoolSource::new_ordered(output);
    let mut local = source.init_local(&ctx)?;
    let mut out = Vec::new();
    while let Some(batch) = source.next_batch(&mut local, &ctx)? {
        let mut rows = Vec::new();
        batch.append_rows(&mut rows)?;
        out.extend(
            rows.into_iter()
                .zip(batch.weights_slice().unwrap().iter().copied()),
        );
    }
    Ok(out)
}

fn replay_window_batches(
    row_count: usize,
    defs: &[(&str, DataType, bool)],
    row: impl Fn(usize) -> Vec<Value>,
) -> Vec<ExecBatch> {
    let schema = arrow_schema_from_types(defs);
    (0..row_count)
        .collect::<Vec<_>>()
        .chunks(128)
        .map(|indices| {
            let rows = indices.iter().copied().map(&row).collect::<Vec<_>>();
            ExecBatch::with_weights(
                rows_to_record_batch(&schema, &rows).unwrap(),
                Int64Array::from_iter_values(
                    indices.iter().map(|&i| if i % 2 == 0 { -2 } else { 3 }),
                ),
            )
            .unwrap()
        })
        .collect()
}

fn window_col(index: usize, data_type: DataType) -> VecExpr {
    VecExpr::Column {
        index,
        name: format!("column_{index}"),
        data_type,
    }
}

fn window_rows_frame(start: WindowFrameBoundSpec, end: WindowFrameBoundSpec) -> WindowFrameSpec {
    WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start,
        end,
    }
}

#[test]
fn spilled_window_replays_one_peer_larger_than_memory_limit() {
    use WindowFrameBoundSpec::{CurrentRow, UnboundedPreceding};
    use WindowFuncKind::*;

    let batches = replay_window_batches(
        1025,
        &[
            ("ord", DataType::Int64, false),
            ("payload", DataType::VarChar, false),
        ],
        |i| {
            vec![
                Value::Int64(1),
                Value::VarChar(format!("{i:04}{}", "x".repeat(600))),
            ]
        },
    );
    let funcs = vec![
        VecWindowFunc {
            func: CountStar,
            args: vec![],
            frame: WindowFrameSpec {
                units: WindowFrameUnits::Range,
                start: UnboundedPreceding,
                end: CurrentRow,
            },
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: RowNumber,
            args: vec![],
            frame: window_rows_frame(UnboundedPreceding, CurrentRow),
            output_type: DataType::Int64,
        },
    ];
    let order = vec![SortKeySpec {
        expr: window_col(0, DataType::Int64),
        asc: true,
        nulls_first: false,
    }];
    assert!(crate::exec::pipeline::sort::batch_bytes(&batches) > 256 * 1024);
    let actual =
        replay_window_test(&batches, funcs.clone(), order.clone(), 256 * 1024, true).unwrap();
    let expected = replay_window_test(&batches, funcs, order, 16 * 1024 * 1024, false).unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn spilled_window_bounded_frames_and_large_offsets_match_ram() {
    use WindowFrameBoundSpec::{CurrentRow, Following, Preceding};
    use WindowFuncKind::*;

    let batches = replay_window_batches(5_003, &[("x", DataType::Float64, true)], |i| {
        vec![match i % 5 {
            0 => Value::Float64(1.0e16),
            1 => Value::Float64(-1.0e16),
            2 => Value::Float64(-0.0),
            3 => Value::Float64(1.0),
            _ => Value::Null,
        }]
    });
    let arg = window_col(0, DataType::Float64);
    let frame = window_rows_frame(Preceding(2), Following(3));
    let mut funcs = vec![
        VecWindowFunc {
            func: CountStar,
            args: vec![],
            frame,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: Count,
            args: vec![arg.clone()],
            frame: window_rows_frame(Following(2), Following(4)),
            output_type: DataType::Int64,
        },
    ];
    funcs.extend(
        [Sum, Avg, Min, Max, FirstValue, LastValue].map(|func| VecWindowFunc {
            func,
            args: vec![arg.clone()],
            frame,
            output_type: DataType::Float64,
        }),
    );
    funcs.extend([Lag, Lead].map(|func| VecWindowFunc {
        func,
        args: vec![arg.clone(), VecExpr::Literal(Value::Int64(4_201))],
        frame: window_rows_frame(CurrentRow, CurrentRow),
        output_type: DataType::Float64,
    }));
    let ram = replay_window_test(&batches, funcs.clone(), vec![], 4 * 1024 * 1024, false).unwrap();
    let spill = replay_window_test(&batches, funcs, vec![], 256 * 1024, true).unwrap();
    assert_eq!(spill, ram);
    for ((left, _), (right, _)) in spill.iter().zip(&ram) {
        for (left, right) in left.iter().zip(right) {
            if let (Value::Float64(left), Value::Float64(right)) = (left, right) {
                assert_eq!(left.to_bits(), right.to_bits());
            }
        }
    }
}

#[test]
fn spilled_window_evaluates_only_selected_operands_and_preserves_peers() {
    use crate::sql::expr::BinaryOp;
    use WindowFrameBoundSpec::{CurrentRow, Following, UnboundedFollowing, UnboundedPreceding};
    use WindowFuncKind::*;

    const N: usize = 1_027;
    let batches = replay_window_batches(
        N,
        &[
            ("peer", DataType::Int64, false),
            ("first", DataType::Int64, false),
            ("last", DataType::Int64, false),
            ("lag", DataType::Int64, false),
            ("default", DataType::Int64, false),
            ("offset", DataType::Int64, true),
        ],
        |i| {
            vec![
                Value::Int64((i / 133) as i64),
                Value::Int64(if i == 0 { 4 } else { 0 }),
                Value::Int64(if (i + 1) % 133 == 0 || i + 1 == N {
                    5
                } else {
                    0
                }),
                Value::Int64(if i + 1 == N { 0 } else { 2 }),
                Value::Int64(if i == 0 { 10 } else { 0 }),
                if i % 2 == 0 && i > 0 {
                    Value::Null
                } else {
                    Value::Int64(1)
                },
            ]
        },
    );
    let div = |i| VecExpr::Binary {
        left: Box::new(VecExpr::Literal(Value::Int64(100))),
        op: BinaryOp::Div,
        right: Box::new(window_col(i, DataType::Int64)),
    };
    let rows = window_rows_frame(UnboundedPreceding, CurrentRow);
    let range = WindowFrameSpec {
        units: WindowFrameUnits::Range,
        ..rows
    };
    let whole = window_rows_frame(UnboundedPreceding, UnboundedFollowing);
    let wf = |func, args, frame| VecWindowFunc {
        func,
        args,
        frame,
        output_type: DataType::Int64,
    };
    let order_by = vec![SortKeySpec {
        expr: window_col(0, DataType::Int64),
        asc: true,
        nulls_first: false,
    }];
    for (funcs, order_by) in [
        (vec![wf(FirstValue, vec![div(1)], range)], order_by.clone()),
        (
            vec![
                wf(FirstValue, vec![div(1)], rows),
                wf(FirstValue, vec![div(1)], whole),
                wf(LastValue, vec![div(2)], whole),
                wf(LastValue, vec![div(2)], range),
                wf(Rank, vec![], range),
                wf(DenseRank, vec![], range),
                wf(
                    Lag,
                    vec![div(3), window_col(5, DataType::Int64), div(4)],
                    rows,
                ),
                wf(
                    Lead,
                    vec![div(4), VecExpr::Literal(Value::Null), div(4)],
                    rows,
                ),
                wf(
                    Lag,
                    vec![div(3), VecExpr::Literal(Value::Int64(1)), div(4)],
                    rows,
                ),
            ],
            order_by,
        ),
        (
            vec![wf(Rank, vec![], rows), wf(DenseRank, vec![], rows)],
            vec![],
        ),
    ] {
        let ram = replay_window_test(
            &batches,
            funcs.clone(),
            order_by.clone(),
            1024 * 1024,
            false,
        )
        .unwrap();
        let spill = replay_window_test(&batches, funcs, order_by, 256 * 1024, true).unwrap();
        assert_eq!(spill, ram);
    }
    // A selected divide still raises the execution error.
    let funcs = vec![wf(
        FirstValue,
        vec![div(4)],
        window_rows_frame(Following(1), Following(1)),
    )];
    for spilled in [false, true] {
        assert!(matches!(
            replay_window_test(&batches, funcs.clone(), vec![], 256 * 1024, spilled),
            Err(Error::SqlExec(_))
        ));
    }
}

#[test]
fn spilled_window_rejects_an_active_frame_that_exceeds_the_budget() {
    use WindowFrameBoundSpec::{Following, Preceding};
    let batches = replay_window_batches(3_001, &[("x", DataType::Int64, false)], |i| {
        vec![Value::Int64(i as i64)]
    });
    let sum = |bound| VecWindowFunc {
        func: WindowFuncKind::Sum,
        args: vec![window_col(0, DataType::Int64)],
        frame: window_rows_frame(Preceding(bound), Following(bound)),
        output_type: DataType::Int64,
    };
    let ordered = vec![];
    assert!(replay_window_test(&batches, vec![sum(2)], ordered.clone(), 64 * 1024, true).is_ok());
    assert!(matches!(
        replay_window_test(&batches, vec![sum(3_000)], ordered, 64 * 1024, true),
        Err(Error::MemoryLimitExceeded { .. })
    ));
}

#[test]
fn oversized_raw_window_preserves_weights_across_spill_runs() {
    const BATCH_ROWS: i64 = 2_500;
    const BATCH_COUNT: i64 = 4;
    let input_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("value", DataType::Int64, true),
    ]);
    let output_schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("value", DataType::Int64, true),
        ("row_number", DataType::Int64, false),
        ("count", DataType::Int64, false),
    ]);
    let frame = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::UnboundedPreceding,
        end: WindowFrameBoundSpec::UnboundedFollowing,
    };
    let funcs: Vec<_> = [WindowFuncKind::RowNumber, WindowFuncKind::CountStar]
        .into_iter()
        .map(|func| VecWindowFunc {
            func,
            args: vec![],
            frame,
            output_type: DataType::Int64,
        })
        .collect();
    let cfg = ExecutionConfig {
        memory_limit_bytes: 512 * 1024,
        spill_trigger_ratio: 0.05,
        worker_threads: 1,
        target_batch_size: 512,
        ..ExecutionConfig::default()
    };

    for starts_weighted in [Some(false), Some(true), None] {
        let weight = |id: i64| {
            let even_batch = (id / BATCH_ROWS) % 2 == 0;
            starts_weighted
                .filter(|&first| first == even_batch)
                .map(|_| if id % 2 == 0 { -3 } else { 2 })
        };
        let value = |id: i64| {
            if (id / BATCH_ROWS) % 2 == 1 && id % 3 == 0 {
                Value::Null
            } else {
                Value::Int64(-id)
            }
        };
        let batches = (0..BATCH_COUNT)
            .map(|i| {
                let schema = arrow_schema_from_types(&[
                    ("id", DataType::Int64, false),
                    ("value", DataType::Int64, i % 2 == 1),
                ]);
                let ids = (i * BATCH_ROWS)..((i + 1) * BATCH_ROWS);
                let rows: Vec<_> = ids
                    .clone()
                    .map(|id| vec![Value::Int64(id), value(id)])
                    .collect();
                let batch = rows_to_record_batch(&schema, &rows).unwrap();
                if weight(ids.start).is_some() {
                    let weights = Int64Array::from_iter_values(ids.map(|id| weight(id).unwrap()));
                    ExecBatch::with_weights(batch, weights).unwrap()
                } else {
                    ExecBatch::new(batch)
                }
            })
            .collect();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let out = Arc::new(SpoolBuffer::new());
        let pipeline = Pipeline::new(
            "window_oversized_raw",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                Arc::clone(&input_schema),
                Arc::clone(&output_schema),
                vec![],
                vec![],
                funcs.clone(),
                Arc::clone(&out),
            )),
        );
        execute_pipeline(&pipeline, &ctx).unwrap();
        assert!(out.is_spilled());
        // Each input batch makes one run. The oversized partition and output spill too.
        assert!(stats.snapshot().spill_files_created >= BATCH_COUNT as u64 + 2);

        let source = SpoolSource::new_ordered(Arc::clone(&out));
        let mut local = source.init_local(&ctx).unwrap();
        let mut id = 0;
        let total = BATCH_ROWS * BATCH_COUNT;
        while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
            let mut rows = Vec::new();
            batch.append_rows(&mut rows).unwrap();
            for (idx, row) in rows.into_iter().enumerate() {
                assert_eq!(
                    row,
                    vec![
                        Value::Int64(id),
                        value(id),
                        Value::Int64(id + 1),
                        Value::Int64(total)
                    ],
                );
                assert_eq!(
                    batch.weights_slice().map(|weights| weights[idx]),
                    weight(id)
                );
                id += 1;
            }
        }
        assert_eq!(id, total);
        drop(source);
        drop(pipeline);
        drop(out);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}

#[test]
fn window_sink_preserves_zset_weights_lockstep_across_reorder_and_chunks() {
    let in_schema = arrow_schema_from_types(&[
        ("grp", DataType::Int64, false),
        ("k", DataType::Int64, false),
    ]);
    let out_schema = arrow_schema_from_types(&[
        ("grp", DataType::Int64, false),
        ("k", DataType::Int64, false),
        ("rn", DataType::Int64, false),
    ]);
    let col_grp = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "grp".into(),
        data_type: DataType::Int64,
    });
    let col_k = VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 1,
        name: "k".into(),
        data_type: DataType::Int64,
    });

    // Unsorted across partitions and keys so `reorder_batch` actually permutes rows,
    // mixing a weighted batch (negative and multiplicity weights) with an unweighted batch (+1).
    let b_weighted = ExecBatch::with_weights(
        rows_to_record_batch(
            &in_schema,
            &[
                vec![Value::Int64(2), Value::Int64(20)],
                vec![Value::Int64(1), Value::Int64(30)],
                vec![Value::Int64(2), Value::Int64(10)],
                vec![Value::Int64(1), Value::Int64(10)],
            ],
        )
        .unwrap(),
        Int64Array::from(vec![-2i64, 4, 3, -5]),
    )
    .unwrap();
    let b_unweighted = ExecBatch::new(
        rows_to_record_batch(&in_schema, &[vec![Value::Int64(1), Value::Int64(20)]]).unwrap(),
    );

    let funcs = vec![VecWindowFunc {
        func: WindowFuncKind::RowNumber,
        args: vec![],
        frame: WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        },
        output_type: DataType::Int64,
    }];
    let order_by = vec![SortKeySpec {
        expr: col_k,
        asc: true,
        nulls_first: false,
    }];

    let cfg = ExecutionConfig {
        worker_threads: 1,
        target_batch_size: 2,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let out = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "window_weighted",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
            b_weighted,
            b_unweighted.clone(),
        ])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            Arc::clone(&in_schema),
            Arc::clone(&out_schema),
            vec![col_grp.clone()],
            order_by.clone(),
            funcs.clone(),
            Arc::clone(&out),
        )),
    );
    execute_pipeline(&p, &ctx).unwrap();

    assert!(out.batches().len() >= 3, "output should be chunked");
    let mut got = Vec::new();
    for b in out.batches() {
        let ws = b.weights_slice().expect("WindowSink must preserve weights");
        let mut rows = Vec::new();
        b.append_rows(&mut rows).unwrap();
        assert_eq!(rows.len(), ws.len());
        for (row, &w) in rows.into_iter().zip(ws.iter()) {
            let Value::Int64(grp) = row[0] else {
                unreachable!()
            };
            let Value::Int64(k) = row[1] else {
                unreachable!()
            };
            let Value::Int64(rn) = row[2] else {
                unreachable!()
            };
            got.push((grp, k, rn, w));
        }
    }
    assert_eq!(
        got,
        vec![
            (1, 10, 1, -5),
            (1, 20, 2, 1),
            (1, 30, 3, 4),
            (2, 10, 1, 3),
            (2, 20, 2, -2),
        ]
    );

    // Unweighted inputs keep `weights: None` (zero overhead fast path).
    let unw_out = Arc::new(SpoolBuffer::new());
    let p_unw = Pipeline::new(
        "window_unweighted",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b_unweighted])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            in_schema,
            out_schema,
            vec![col_grp],
            order_by,
            funcs,
            Arc::clone(&unw_out),
        )),
    );
    execute_pipeline(&p_unw, &ctx).unwrap();
    for b in unw_out.batches() {
        assert!(b.weights.is_none());
    }
}

#[test]
fn window_sink_handles_zero_column_zero_func_batch_without_panicking() {
    let empty_schema = arrow_schema_from_types(&[]);
    let batch = ExecBatch::new(zero_col_record_batch(Arc::clone(&empty_schema), 5).unwrap());
    let out_spool = Arc::new(SpoolBuffer::new());
    let p = Pipeline::new(
        "win_zero_col_zero_func",
        crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
        vec![],
        crate::exec::pipeline::BoxedSink::new(WindowSink::new(
            Arc::clone(&empty_schema),
            Arc::clone(&empty_schema),
            vec![],
            vec![],
            vec![],
            Arc::clone(&out_spool),
        )),
    );
    let cfg = ExecutionConfig {
        target_batch_size: 2,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    execute_pipeline(&p, &ctx).unwrap();

    let total_rows: usize = out_spool.batches().iter().map(ExecBatch::num_rows).sum();
    assert_eq!(total_rows, 5);
    assert_eq!(out_spool.batches().len(), 3);
}

#[test]
fn window_sink_validates_frame_arity_and_output_type_invariants() {
    let in_schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
    let out_schema =
        arrow_schema_from_types(&[("x", DataType::Int64, false), ("w", DataType::Int64, true)]);
    let col_x = VecExpr::Column {
        index: 0,
        name: "x".into(),
        data_type: DataType::Int64,
    };
    let batch = ExecBatch::new(rows_to_record_batch(&in_schema, &[vec![Value::Int64(1)]]).unwrap());
    let default_frame = WindowFrameSpec {
        units: WindowFrameUnits::Range,
        start: WindowFrameBoundSpec::UnboundedPreceding,
        end: WindowFrameBoundSpec::CurrentRow,
    };

    let run = |wf: VecWindowFunc, out_s: SchemaRef| -> Result<()> {
        let p = Pipeline::new(
            "win_invalid",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch.clone()])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                Arc::clone(&in_schema),
                out_s,
                vec![],
                vec![],
                vec![wf],
                Arc::new(SpoolBuffer::new()),
            )),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx)
    };

    // 1. Offset RANGE requires exactly one ORDER BY expression.
    assert!(matches!(
        run(
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_x.clone()],
                frame: WindowFrameSpec {
                    units: WindowFrameUnits::Range,
                    start: WindowFrameBoundSpec::Preceding(1),
                    end: WindowFrameBoundSpec::CurrentRow,
                },
                output_type: DataType::Int64,
            },
            Arc::clone(&out_schema),
        ),
        Err(Error::SqlPlan(_))
    ));

    // 2. Empty args for SUM / LAG rejected as InvalidSchema (no panic).
    assert!(matches!(
        run(
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![],
                frame: default_frame,
                output_type: DataType::Int64,
            },
            Arc::clone(&out_schema),
        ),
        Err(Error::InvalidSchema(_))
    ));
    assert!(matches!(
        run(
            VecWindowFunc {
                func: WindowFuncKind::Lag,
                args: vec![],
                frame: default_frame,
                output_type: DataType::Int64,
            },
            Arc::clone(&out_schema),
        ),
        Err(Error::InvalidSchema(_))
    ));

    // 3. Mismatched output_type (Int32 / Float32 for SUM) rejected as InvalidSchema.
    assert!(matches!(
        run(
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_x.clone()],
                frame: default_frame,
                output_type: DataType::Int32,
            },
            Arc::clone(&out_schema),
        ),
        Err(Error::InvalidSchema(_))
    ));
    assert!(matches!(
        run(
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_x],
                frame: default_frame,
                output_type: DataType::Float32,
            },
            out_schema,
        ),
        Err(Error::InvalidSchema(_))
    ));
}

#[test]
fn window_unsorted_multi_partition_all_13_funcs_range_rows_empty_and_parallel_parity() {
    let in_schema = arrow_schema_from_types(&[
        ("part", DataType::VarChar, true),
        ("ord", DataType::Int64, false),
        ("vi", DataType::Int64, true),
        ("vu", DataType::UInt64, true),
        ("vf", DataType::Float64, true),
    ]);
    let out_schema = arrow_schema_from_types(&[
        ("part", DataType::VarChar, true),
        ("ord", DataType::Int64, false),
        ("vi", DataType::Int64, true),
        ("vu", DataType::UInt64, true),
        ("vf", DataType::Float64, true),
        ("rn", DataType::Int64, false),
        ("rk", DataType::Int64, false),
        ("drk", DataType::Int64, false),
        ("lag_no_def", DataType::Int64, true),
        ("lag_with_def", DataType::Int64, true),
        ("lead_no_def", DataType::Int64, true),
        ("lead_with_def", DataType::Int64, true),
        ("fv_slide", DataType::Int64, true),
        ("lv_range", DataType::Int64, true),
        ("cnt_star_range", DataType::Int64, false),
        ("cnt_star_empty", DataType::Int64, false),
        ("cnt_vi_slide", DataType::Int64, false),
        ("cnt_vi_empty", DataType::Int64, false),
        ("sum_i64_range", DataType::Int64, true),
        ("sum_i64_empty", DataType::Int64, true),
        ("sum_u64_rows", DataType::UInt64, true),
        ("sum_f64_slide", DataType::Float64, true),
        ("avg_vi_range", DataType::Float64, true),
        ("avg_vi_empty", DataType::Float64, true),
        ("min_vi_slide", DataType::Int64, true),
        ("max_vi_range", DataType::Int64, true),
        ("min_vi_empty", DataType::Int64, true),
        ("max_vi_empty", DataType::Int64, true),
    ]);

    // Unsorted across 4 morsels & 3 partitions (NULL, "a", "b") so `reorder_batch` takes
    // the non-identity `take` path and parallel workers pull distinct morsels.
    // Peer-tied rows in partition "a" (ord=10) share identical payloads so parallel morsel
    // order is 100% deterministic.
    let morsels = vec![
        ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::VarChar("b".into()),
                        Value::Int64(20),
                        Value::Int64(40),
                        Value::UInt64(400),
                        Value::Float64(4.0),
                    ],
                    vec![
                        Value::VarChar("a".into()),
                        Value::Int64(30),
                        Value::Int64(30),
                        Value::UInt64(300),
                        Value::Float64(3.0),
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
                        Value::Null,
                        Value::Int64(20),
                        Value::Null,
                        Value::Null,
                        Value::Null,
                    ],
                    vec![
                        Value::VarChar("a".into()),
                        Value::Int64(10),
                        Value::Int64(10),
                        Value::UInt64(100),
                        Value::Float64(1.5),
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
                        Value::Null,
                        Value::Null,
                        Value::Null,
                    ],
                    vec![
                        Value::VarChar("b".into()),
                        Value::Int64(10),
                        Value::Int64(20),
                        Value::UInt64(200),
                        Value::Float64(2.0),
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
                        Value::Null,
                        Value::Int64(10),
                        Value::Int64(5),
                        Value::UInt64(50),
                        Value::Float64(0.5),
                    ],
                    vec![
                        Value::VarChar("a".into()),
                        Value::Int64(10),
                        Value::Int64(10),
                        Value::UInt64(100),
                        Value::Float64(1.5),
                    ],
                ],
            )
            .unwrap(),
        ),
    ];

    let col_part = VecExpr::Column {
        index: 0,
        name: "part".into(),
        data_type: DataType::VarChar,
    };
    let col_ord = VecExpr::Column {
        index: 1,
        name: "ord".into(),
        data_type: DataType::Int64,
    };
    let col_vi = VecExpr::Column {
        index: 2,
        name: "vi".into(),
        data_type: DataType::Int64,
    };
    let col_vu = VecExpr::Column {
        index: 3,
        name: "vu".into(),
        data_type: DataType::UInt64,
    };
    let col_vf = VecExpr::Column {
        index: 4,
        name: "vf".into(),
        data_type: DataType::Float64,
    };

    let range_unb_cur = WindowFrameSpec {
        units: WindowFrameUnits::Range,
        start: WindowFrameBoundSpec::UnboundedPreceding,
        end: WindowFrameBoundSpec::CurrentRow,
    };
    let rows_unb_cur = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::UnboundedPreceding,
        end: WindowFrameBoundSpec::CurrentRow,
    };
    let rows_slide = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::Preceding(1),
        end: WindowFrameBoundSpec::Following(1),
    };
    let rows_empty = WindowFrameSpec {
        units: WindowFrameUnits::Rows,
        start: WindowFrameBoundSpec::Following(2),
        end: WindowFrameBoundSpec::Following(3),
    };

    let funcs = vec![
        VecWindowFunc {
            func: WindowFuncKind::RowNumber,
            args: vec![],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Rank,
            args: vec![],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::DenseRank,
            args: vec![],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Lag,
            args: vec![col_vi.clone(), VecExpr::Literal(Value::Int64(1))],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Lag,
            args: vec![
                col_vi.clone(),
                VecExpr::Literal(Value::Int64(1)),
                VecExpr::Literal(Value::Int64(-99)),
            ],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Lead,
            args: vec![col_vi.clone(), VecExpr::Literal(Value::Int64(1))],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Lead,
            args: vec![
                col_vi.clone(),
                VecExpr::Literal(Value::Int64(1)),
                VecExpr::Literal(Value::Int64(999)),
            ],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::FirstValue,
            args: vec![col_vi.clone()],
            frame: rows_slide,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::LastValue,
            args: vec![col_vi.clone()],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::CountStar,
            args: vec![],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::CountStar,
            args: vec![],
            frame: rows_empty,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Count,
            args: vec![col_vi.clone()],
            frame: rows_slide,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Count,
            args: vec![col_vi.clone()],
            frame: rows_empty,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_vi.clone()],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_vi.clone()],
            frame: rows_empty,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_vu],
            frame: rows_unb_cur,
            output_type: DataType::UInt64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![col_vf],
            frame: rows_slide,
            output_type: DataType::Float64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Avg,
            args: vec![col_vi.clone()],
            frame: range_unb_cur,
            output_type: DataType::Float64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Avg,
            args: vec![col_vi.clone()],
            frame: rows_empty,
            output_type: DataType::Float64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Min,
            args: vec![col_vi.clone()],
            frame: rows_slide,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Max,
            args: vec![col_vi.clone()],
            frame: range_unb_cur,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Min,
            args: vec![col_vi.clone()],
            frame: rows_empty,
            output_type: DataType::Int64,
        },
        VecWindowFunc {
            func: WindowFuncKind::Max,
            args: vec![col_vi],
            frame: rows_empty,
            output_type: DataType::Int64,
        },
    ];

    let expected = vec![
        // Partition NULL, pos 0
        vec![
            Value::Null,
            Value::Int64(10),
            Value::Int64(5),
            Value::UInt64(50),
            Value::Float64(0.5),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Null,
            Value::Int64(-99),
            Value::Null,
            Value::Null,
            Value::Int64(5),
            Value::Int64(5),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(5),
            Value::Null,
            Value::UInt64(50),
            Value::Float64(0.5),
            Value::Float64(5.0),
            Value::Null,
            Value::Int64(5),
            Value::Int64(5),
            Value::Null,
            Value::Null,
        ],
        // Partition NULL, pos 1
        vec![
            Value::Null,
            Value::Int64(20),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(5),
            Value::Int64(5),
            Value::Null,
            Value::Int64(999),
            Value::Int64(5),
            Value::Null,
            Value::Int64(2),
            Value::Int64(0),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(5),
            Value::Null,
            Value::UInt64(50),
            Value::Float64(0.5),
            Value::Float64(5.0),
            Value::Null,
            Value::Int64(5),
            Value::Int64(5),
            Value::Null,
            Value::Null,
        ],
        // Partition "a", pos 0 (peer group 0..=1)
        vec![
            Value::VarChar("a".into()),
            Value::Int64(10),
            Value::Int64(10),
            Value::UInt64(100),
            Value::Float64(1.5),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Null,
            Value::Int64(-99),
            Value::Int64(10),
            Value::Int64(10),
            Value::Int64(10),
            Value::Int64(10),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(20),
            Value::Int64(30),
            Value::UInt64(100),
            Value::Float64(3.0),
            Value::Float64(10.0),
            Value::Float64(30.0),
            Value::Int64(10),
            Value::Int64(10),
            Value::Int64(30),
            Value::Int64(30),
        ],
        // Partition "a", pos 1 (peer group 0..=1)
        vec![
            Value::VarChar("a".into()),
            Value::Int64(10),
            Value::Int64(10),
            Value::UInt64(100),
            Value::Float64(1.5),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(10),
            Value::Int64(10),
            Value::Null,
            Value::Null,
            Value::Int64(10),
            Value::Int64(10),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(20),
            Value::Int64(30),
            Value::UInt64(200),
            Value::Float64(3.0),
            Value::Float64(10.0),
            Value::Float64(30.0),
            Value::Int64(10),
            Value::Int64(10),
            Value::Int64(30),
            Value::Int64(30),
        ],
        // Partition "a", pos 2
        vec![
            Value::VarChar("a".into()),
            Value::Int64(20),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Int64(3),
            Value::Int64(3),
            Value::Int64(2),
            Value::Int64(10),
            Value::Int64(10),
            Value::Int64(30),
            Value::Int64(30),
            Value::Int64(10),
            Value::Null,
            Value::Int64(3),
            Value::Int64(0),
            Value::Int64(2),
            Value::Int64(0),
            Value::Int64(20),
            Value::Null,
            Value::UInt64(200),
            Value::Float64(4.5),
            Value::Float64(10.0),
            Value::Null,
            Value::Int64(10),
            Value::Int64(10),
            Value::Null,
            Value::Null,
        ],
        // Partition "a", pos 3
        vec![
            Value::VarChar("a".into()),
            Value::Int64(30),
            Value::Int64(30),
            Value::UInt64(300),
            Value::Float64(3.0),
            Value::Int64(4),
            Value::Int64(4),
            Value::Int64(3),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Int64(999),
            Value::Null,
            Value::Int64(30),
            Value::Int64(4),
            Value::Int64(0),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(50),
            Value::Null,
            Value::UInt64(500),
            Value::Float64(3.0),
            Value::Float64(50.0 / 3.0),
            Value::Null,
            Value::Int64(30),
            Value::Int64(30),
            Value::Null,
            Value::Null,
        ],
        // Partition "b", pos 0
        vec![
            Value::VarChar("b".into()),
            Value::Int64(10),
            Value::Int64(20),
            Value::UInt64(200),
            Value::Float64(2.0),
            Value::Int64(1),
            Value::Int64(1),
            Value::Int64(1),
            Value::Null,
            Value::Int64(-99),
            Value::Int64(40),
            Value::Int64(40),
            Value::Int64(20),
            Value::Int64(20),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(2),
            Value::Int64(0),
            Value::Int64(20),
            Value::Null,
            Value::UInt64(200),
            Value::Float64(6.0),
            Value::Float64(20.0),
            Value::Null,
            Value::Int64(20),
            Value::Int64(20),
            Value::Null,
            Value::Null,
        ],
        // Partition "b", pos 1
        vec![
            Value::VarChar("b".into()),
            Value::Int64(20),
            Value::Int64(40),
            Value::UInt64(400),
            Value::Float64(4.0),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(20),
            Value::Int64(20),
            Value::Null,
            Value::Int64(999),
            Value::Int64(20),
            Value::Int64(40),
            Value::Int64(2),
            Value::Int64(0),
            Value::Int64(2),
            Value::Int64(0),
            Value::Int64(60),
            Value::Null,
            Value::UInt64(600),
            Value::Float64(6.0),
            Value::Float64(30.0),
            Value::Null,
            Value::Int64(20),
            Value::Int64(40),
            Value::Null,
            Value::Null,
        ],
    ];

    let run_with_workers = |workers: usize| -> Vec<Vec<Value>> {
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win_all_13_funcs",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(morsels.clone())),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                Arc::clone(&in_schema),
                Arc::clone(&out_schema),
                vec![col_part.clone()],
                vec![SortKeySpec {
                    expr: col_ord.clone(),
                    asc: true,
                    nulls_first: false,
                }],
                funcs.clone(),
                Arc::clone(&out_spool),
            )),
        );
        let cfg = ExecutionConfig {
            worker_threads: workers,
            target_batch_size: 3,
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
        rows
    };

    let single_rows = run_with_workers(1);
    let parallel_rows = run_with_workers(4);
    assert_eq!(single_rows, expected);
    assert_eq!(parallel_rows, single_rows);
}

/// Several threads, partitions of very different sizes, equal order keys, and little memory.
#[test]
fn a_window_that_keeps_first_rows_numbers_them_as_one_that_keeps_all() {
    use WindowFuncKind::{DenseRank, Rank, RowNumber};

    let input = arrow_schema_from_types(&[
        ("part", DataType::VarChar, true),
        ("ord", DataType::Float64, true),
        ("id", DataType::Int64, false),
    ]);
    let output = arrow_schema_from_types(&[
        ("part", DataType::VarChar, true),
        ("ord", DataType::Float64, true),
        ("id", DataType::Int64, false),
        ("number", DataType::Int64, false),
        ("rank", DataType::Int64, false),
        ("dense", DataType::Int64, false),
    ]);
    // `unique` decides whether only the last column makes the order unique.
    let run = |partitions: i64, most: Option<usize>, unique: bool, memory: usize| {
        let out = Arc::new(SpoolBuffer::new());
        let funcs = [RowNumber, Rank, DenseRank].map(|func| VecWindowFunc {
            func,
            args: vec![],
            frame: window_rows_frame(
                WindowFrameBoundSpec::UnboundedPreceding,
                WindowFrameBoundSpec::CurrentRow,
            ),
            output_type: DataType::Int64,
        });
        let key = |index, data_type, asc| SortKeySpec {
            expr: window_col(index, data_type),
            asc,
            nulls_first: !asc,
        };
        let mut order = vec![key(1, DataType::Float64, false)];
        if unique {
            order.push(key(2, DataType::Int64, true));
        }
        let sink = WindowSink::new(
            Arc::clone(&input),
            Arc::clone(&output),
            vec![window_col(0, DataType::VarChar)],
            order,
            funcs.to_vec(),
            Arc::clone(&out),
        )
        .with_most_rows(most);
        let cfg = ExecutionConfig {
            memory_limit_bytes: memory,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let mut locals: Vec<_> = (0..3).map(|_| sink.init_local(&ctx).unwrap()).collect();
        let rows: Vec<i64> = (0..30_000).collect();
        for (number, ids) in rows.chunks(1000).enumerate() {
            let row = |&id: &i64| {
                let mixed = id.wrapping_mul(7919) % 30_011;
                // The first partition has half of the rows.
                let part = match mixed % 2 {
                    0 => 0,
                    _ => mixed % partitions,
                };
                vec![
                    match part {
                        1 => Value::Null,
                        part => Value::VarChar(format!("partition {part}")),
                    },
                    match mixed % 97 {
                        0 => Value::Null,
                        1 => Value::Float64(f64::NAN),
                        // Later rows come first.
                        rest => Value::Float64((id / 100 + rest % 5) as f64),
                    },
                    Value::Int64(id),
                ]
            };
            let rows: Vec<_> = ids.iter().map(row).collect();
            let batch = ExecBatch::new(rows_to_record_batch(&input, &rows).unwrap());
            assert!(sink.consume(batch, &mut locals[number % 3], &ctx).unwrap());
        }
        // One of the threads has to give back its memory.
        if memory < 8 << 20 {
            sink.relieve_pressure(&mut locals[1], &ctx).unwrap();
        }
        for local in locals {
            sink.combine(local, &ctx).unwrap();
        }
        sink.finalize(&ctx).unwrap();
        let source = SpoolSource::new_ordered(out);
        let mut local = source.init_local(&ctx).unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
            batch.append_rows(&mut rows).unwrap();
        }
        rows
    };
    let first = |rows: Vec<Vec<Value>>, most: usize, columns: &[usize]| {
        let is_first =
            |row: &Vec<Value>| matches!(row[3], Value::Int64(number) if number <= most as i64);
        let mut rows: Vec<String> = (rows.into_iter().filter(is_first))
            .map(|row| format!("{:?}", columns.iter().map(|&c| &row[c]).collect::<Vec<_>>()))
            .collect();
        rows.sort();
        rows
    };
    for (partitions, most, memory) in [
        (40, 1, 64 << 20),
        (40, 3, 64 << 20),
        (40, 32, 64 << 20),
        (9000, 1, 64 << 20),
        (9000, 2, 64 << 20),
        (40, 3, 1 << 20),
        (9000, 2, 1 << 20),
    ] {
        for unique in [true, false] {
            let case = format!("{partitions} partitions, {most} rows, {memory} bytes, {unique}");
            let all = run(partitions, None, unique, 64 << 20);
            assert_eq!(all.len(), 30_000);
            let some = run(partitions, Some(most), unique, memory);
            if memory > 8 << 20 {
                let needed = first(all.clone(), most, &[3]).len();
                assert_eq!(some.len(), needed, "{case}");
            }
            // Which one of several equal rows comes first is not specified.
            let columns: &[usize] = match unique {
                true => &[0, 1, 2, 3, 4, 5],
                false => &[0, 1, 3, 4, 5],
            };
            assert!(
                first(some, most, columns) == first(all, most, columns),
                "{case}"
            );
        }
    }
    // Too many rows for it: all of them stay.
    assert_eq!(run(40, Some(33), true, 64 << 20).len(), 30_000);
}
