use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::Int64Array;
use arrow_select::concat;

use super::*;
use crate::exec::batch::arrow_schema_from_types;
use crate::exec::pipeline::spool::{ResultBuffer, ResultSink, SpoolSource};
use crate::exec::pipeline::{Pipeline, execute_pipelines};
use crate::exec::{AtomicExecutionStats, ExecutionConfig};
use crate::sql::expr::{BinaryOp, BoundExpr};
use crate::types::RowId;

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

#[test]
fn single_and_left_index_join_preserve_nullable_output_schema_for_non_nullable_right() {
    use crate::{ColumnDef, Database, DbConfig};

    let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, false)]);
    let r_schema_non_null = arrow_schema_from_types(&[("rk", DataType::Int64, false)]);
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
    let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
        index: 0,
        name: "lk".into(),
        data_type: DataType::Int64,
    })];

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
fn index_join_rejects_weighted_zset_batches() {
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
fn index_join_validates_its_invariants() {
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

    // IndexNestedLoopJoinOp rejects JoinKind::Mark { is_in: true } with Unsupported.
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

    // IndexNestedLoopJoinOp rejects empty key_col_types with InvalidSchema.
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

    // IndexNestedLoopJoinOp rejects mismatched key_col_types / probe_exprs with InvalidSchema.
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

    // IndexNestedLoopJoinOp rejects mismatched right_widen_exprs / right_output_types with InvalidSchema.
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

/// With a `LIMIT` above the join, it looks up few rows at first. All kinds return the same rows, and
/// no more are read than needed.
#[test]
fn an_index_join_hands_over_the_first_rows_early_for_a_limit() {
    use crate::exec::pipeline::{BoxedOp, BoxedSink, BoxedSource, LimitOffsetOp};
    use crate::{ColumnDef, Database, DbConfig};

    let dir = temp_db_dir("inlj_first_rows");
    let config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let columns = ["rk", "val"].map(|name| ColumnDef::new(name, DataType::Int64, false));
    let tid = db.create_table("r", columns.to_vec()).unwrap();
    let iid = db.create_index("idx_rk", tid, vec![0], false).unwrap();
    let mut w = db.begin_txn();
    // The keys 0 to 99 have 0 to 3 rows each, and key 100 has 5,000.
    for key in 0..=100 {
        for val in 0..if key == 100 { 5_000 } else { key % 4 } {
            let row = vec![Value::Int64(key), Value::Int64(val)];
            w.insert(tid, row).unwrap();
        }
    }
    w.commit().unwrap();

    let schema = |names: &[(&str, bool)]| {
        let columns: Vec<_> = (names.iter())
            .map(|&(name, nullable)| (name, DataType::Int64, nullable))
            .collect();
        arrow_schema_from_types(&columns)
    };
    let l_schema = schema(&[("lk", false)]);
    let r_schema = schema(&[("rk", false), ("val", false)]);
    let combined = schema(&[("lk", false), ("rk", false), ("val", false)]);
    let nullable = schema(&[("lk", false), ("rk", true), ("val", true)]);
    let marked = arrow_schema_from_types(&[
        ("lk", DataType::Int64, false),
        ("found", DataType::Bool, false),
    ]);
    let column = |index: usize, name: &str| BoundExpr::ColumnRef {
        index,
        name: name.into(),
        data_type: DataType::Int64,
    };
    let only = |val: i64| {
        VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(column(1, "val")),
            op: BinaryOp::Eq,
            right: Box::new(BoundExpr::Literal(Value::Int64(val))),
        })
    };
    let txn = db.begin_owned_txn();
    let cfg = ExecutionConfig {
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    // The rows of a join, sorted, and how many rows of the index it has read.
    let run = |keys: &[i64],
               kind: JoinKind,
               filter: Option<VecExpr>,
               first: Option<usize>,
               limit: Option<usize>| {
        let rows: Vec<_> = keys.iter().map(|&key| vec![Value::Int64(key)]).collect();
        let left = ExecBatch::new(rows_to_record_batch(&l_schema, &rows).unwrap());
        let output = match kind {
            JoinKind::Inner => &combined,
            JoinKind::Left | JoinKind::Single => &nullable,
            JoinKind::Mark { .. } => &marked,
            _ => &l_schema,
        };
        let join = IndexNestedLoopJoinOp::new(
            kind,
            tid,
            iid,
            vec![DataType::Int64],
            vec![VecExpr::from_bound(&column(0, "lk"))],
            vec![0, 1],
            false,
            Arc::clone(&r_schema),
            vec![
                VecExpr::from_bound(&column(0, "rk")),
                VecExpr::from_bound(&column(1, "val")),
            ],
            vec![DataType::Int64; 2],
            Arc::clone(&r_schema),
            filter.into_iter().collect(),
            None,
            Arc::clone(&combined),
            Arc::clone(output),
        );
        let mut ops = vec![BoxedOp::new(join.with_first_rows(first))];
        if limit.is_some() {
            ops.push(BoxedOp::new(LimitOffsetOp::new(limit, 0)));
        }
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
        let out = Arc::new(ResultBuffer::new());
        let source = BoxedSource::new(SpoolSource::from_batches(vec![left]));
        let sink = BoxedSink::new(ResultSink::new(Arc::clone(&out)));
        execute_pipelines(&[Pipeline::new("first_rows", source, ops, sink)], &ctx).unwrap();
        let mut rows = Vec::new();
        for batch in out.take_batches() {
            batch.append_rows(&mut rows).unwrap();
        }
        let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
        rows.sort();
        (rows, stats.snapshot().rows_scanned)
    };

    let keys: Vec<i64> = (0..300).map(|i| i % 102).collect();
    let mark = JoinKind::Mark { is_in: false };
    for (kind, filter, expected) in [
        (JoinKind::Inner, None, None),
        (JoinKind::Inner, Some(2), Some(76)),
        (JoinKind::Left, None, None),
        (JoinKind::Left, Some(2), Some(300)),
        (JoinKind::Semi, None, None),
        (JoinKind::Semi, Some(2), Some(76)),
        (JoinKind::Anti, None, None),
        (JoinKind::Anti, Some(2), Some(300 - 76)),
        (JoinKind::Single, Some(2), Some(300)),
        (mark, None, Some(300)),
        (mark, Some(2), Some(300)),
    ] {
        let filter = || filter.map(only);
        let (rows, _) = run(&keys, kind, filter(), None, None);
        if let Some(expected) = expected {
            assert_eq!(rows.len(), expected, "{kind:?}");
        }
        for first in [1, 3, 64, 100_000] {
            let (early, _) = run(&keys, kind, filter(), Some(first), None);
            assert!(early == rows, "{kind:?} from {first} rows on");
        }
    }

    // 1, 2 and 3 have 1, 2 and 3 rows. All matches of the other 97 keys would be 147 more.
    let keys: Vec<i64> = (1..100).collect();
    for (kind, limit, most) in [
        (JoinKind::Inner, 3, 3),
        (JoinKind::Left, 3, 3),
        (JoinKind::Semi, 3, 3),
        // The keys 4, 8 and 12 have none. The parts have 3, 6 and 12 keys.
        (JoinKind::Anti, 3, 21),
    ] {
        let (rows, scanned) = run(&keys, kind, None, Some(limit), Some(limit));
        assert_eq!(rows.len(), limit, "{kind:?}");
        assert!(scanned <= most, "{kind:?}: {scanned}");
        let (_, all) = run(&keys, kind, None, None, Some(limit));
        assert!(all > 70, "{kind:?}: {all}");
    }
    // One left row can have more matches than needed.
    let (rows, scanned) = run(&[100], JoinKind::Inner, None, Some(3), Some(3));
    assert_eq!((rows.len(), scanned), (3, 3));
    // The parts grow if a filter leaves few rows. Every fourth key has a third row.
    let (rows, scanned) = run(&keys, JoinKind::Inner, Some(only(2)), Some(3), Some(3));
    assert_eq!(rows.len(), 3);
    assert!((18..50).contains(&scanned), "{scanned}");

    txn.finish_readonly().unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Changes the rows of the next keys in other transactions, each time it gets a batch of a join.
struct Meddler {
    db: Arc<crate::Database>,
    table: TableId,
    /// The keys that the join looks up, in this order.
    keys: Vec<i64>,
    /// Rows by key that the transaction of the join has not changed itself.
    rows: HashMap<i64, Vec<RowId>>,
    steps: Arc<AtomicUsize>,
}

impl VectorizedOp for Meddler {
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
        let step = self.steps.fetch_add(1, Ordering::Relaxed);
        let column = batch.batch.column(0).as_any();
        let keys = column.downcast_ref::<Int64Array>().unwrap();
        let last = keys.value(keys.len() - 1);
        let at = self.keys.iter().rposition(|&key| key == last).unwrap();
        for (n, key) in self.keys[at + 1..].iter().take(8).enumerate() {
            let mut other = self.db.begin_txn();
            for &row_id in self.rows.get(key).into_iter().flatten() {
                // `false` if an earlier step has deleted it.
                let _ = match (step + n) % 4 {
                    0 => other.delete(self.table, row_id)?,
                    1 => other.update(self.table, row_id, &[(0, Value::Int64(key + 1))])?,
                    _ => other.update(self.table, row_id, &[(1, Value::Int64(-1))])?,
                };
            }
            // Enough to split the leaves of the index.
            for _ in 0..if n == 0 { 12 } else { 1 } {
                other.insert(self.table, lookup_row(*key, -2))?;
            }
            if n % 4 == 3 {
                other.abort()?;
            } else {
                other.commit()?;
            }
        }
        match step % 16 {
            5 => drop(self.db.vacuum(self.table)?),
            11 => drop(self.db.checkpoint()?),
            _ => {}
        }
        emit(batch)
    }
}

fn lookup_row(key: i64, val: i64) -> Vec<Value> {
    let pad = Value::VarChar("x".repeat(40));
    vec![Value::Int64(key), Value::Int64(val), pad]
}

/// A table with an index on `rk`, both with many small leaves below one inner page.
fn lookup_table(db: &crate::Database) -> (TableId, IndexId) {
    use crate::ColumnDef;
    let columns = vec![
        ColumnDef::new("rk", DataType::Int64, false),
        ColumnDef::new("val", DataType::Int64, false),
        ColumnDef::new("pad", DataType::VarChar, false),
    ];
    let table = db.create_table("r", columns).unwrap();
    let index = db.create_index("idx_rk", table, vec![0], false).unwrap();
    (table, index)
}

fn small_pages() -> crate::DbConfig {
    crate::DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..crate::DbConfig::default()
    }
}

#[test]
fn a_join_keeps_to_its_snapshot_if_rows_change_between_its_lookups() {
    use crate::exec::pipeline::{BoxedOp, BoxedSink, BoxedSource};

    const KEYS: i64 = 800;
    let dir = temp_db_dir("inlj_meddler");
    let db = Arc::new(crate::Database::open(&dir, small_pages()).unwrap());
    let (tid, iid) = lookup_table(&db);
    // What the join has to find, and the rows that were not changed by its own transaction.
    let mut live: BTreeMap<RowId, (i64, i64)> = BTreeMap::new();
    let mut w = db.begin_txn();
    for key in (0..KEYS).filter(|key| key % 7 != 3) {
        for val in 0..if key % 50 == 0 { 3 } else { 1 } {
            let row_id = w.insert(tid, lookup_row(key, val)).unwrap();
            live.insert(row_id, (key, val));
        }
    }
    // These are in several leaves of the index.
    for val in 0..600 {
        let row_id = w.insert(tid, lookup_row(5_000, val)).unwrap();
        live.insert(row_id, (5_000, val));
    }
    w.commit().unwrap();

    // Changes before the snapshot leave old versions and entries behind.
    let rows: Vec<_> = live.keys().copied().collect();
    let mut w = db.begin_txn();
    let mut aborted = db.begin_txn();
    for &row_id in &rows {
        let (key, val) = live[&row_id];
        if key % 11 == 5 {
            assert!(
                w.update(tid, row_id, &[(0, Value::Int64(key + 2))])
                    .unwrap()
            );
            live.insert(row_id, (key + 2, val));
        } else if key % 13 == 1 {
            assert!(w.delete(tid, row_id).unwrap());
            live.remove(&row_id);
        } else if key % 17 == 4 {
            assert!(aborted.delete(tid, row_id).unwrap());
            aborted.insert(tid, lookup_row(key, -3)).unwrap();
        }
    }
    w.commit().unwrap();
    aborted.abort().unwrap();

    // The transaction of the join has its own changes, and another one is still open.
    let mut txn = db.begin_owned_txn();
    let mut open = db.begin_txn();
    let mut free = live.clone();
    for &row_id in &rows {
        let Some(&(key, val)) = live.get(&row_id) else {
            continue;
        };
        match key % 19 {
            0 => {
                assert!(
                    txn.update(tid, row_id, &[(1, Value::Int64(val + 10))])
                        .unwrap()
                );
                live.insert(row_id, (key, val + 10));
            }
            6 => {
                assert!(
                    txn.update(tid, row_id, &[(0, Value::Int64(key + 1))])
                        .unwrap()
                );
                live.insert(row_id, (key + 1, val));
            }
            9 => {
                assert!(txn.delete(tid, row_id).unwrap());
                live.remove(&row_id);
            }
            12 => {
                let new = txn.insert(tid, lookup_row(key, 20)).unwrap();
                live.insert(new, (key, 20));
                continue;
            }
            14 => {
                assert!(open.delete(tid, row_id).unwrap());
                open.insert(tid, lookup_row(key, -4)).unwrap();
            }
            _ => continue,
        }
        free.remove(&row_id);
    }
    let mut expected: HashMap<i64, Vec<i64>> = HashMap::new();
    for &(key, val) in live.values() {
        expected.entry(key).or_default().push(val);
    }
    let mut by_key: HashMap<i64, Vec<RowId>> = HashMap::new();
    for (&row_id, &(key, _)) in &free {
        by_key.entry(key).or_default().push(row_id);
    }

    let schema = |names: &[(&str, bool)]| {
        let columns: Vec<_> = (names.iter())
            .map(|&(name, nullable)| (name, DataType::Int64, nullable))
            .collect();
        arrow_schema_from_types(&columns)
    };
    let l_schema = schema(&[("lk", false)]);
    let r_schema = schema(&[("rk", false), ("val", false)]);
    let combined = schema(&[("lk", false), ("rk", false), ("val", false)]);
    let nullable = schema(&[("lk", false), ("rk", true), ("val", true)]);
    let column = |index: usize, name: &str| BoundExpr::ColumnRef {
        index,
        name: name.into(),
        data_type: DataType::Int64,
    };
    let same_key = VecExpr::from_bound(&BoundExpr::Binary {
        left: Box::new(column(0, "lk")),
        op: BinaryOp::Eq,
        right: Box::new(column(1, "rk")),
    });
    // Small batches, so that other transactions come in often.
    let cfg = ExecutionConfig {
        worker_threads: 1,
        target_batch_size: 16,
        ..ExecutionConfig::default()
    };
    let run = |keys: &[i64], kind: JoinKind, meddler: Option<BoxedOp>| {
        let rows: Vec<_> = keys.iter().map(|&key| vec![Value::Int64(key)]).collect();
        let left = ExecBatch::new(rows_to_record_batch(&l_schema, &rows).unwrap());
        let output = match kind {
            JoinKind::Inner => &combined,
            JoinKind::Left => &nullable,
            _ => &l_schema,
        };
        let join = IndexNestedLoopJoinOp::new(
            kind,
            tid,
            iid,
            vec![DataType::Int64],
            vec![VecExpr::from_bound(&column(0, "lk"))],
            vec![0, 1],
            false,
            Arc::clone(&r_schema),
            vec![
                VecExpr::from_bound(&column(0, "rk")),
                VecExpr::from_bound(&column(1, "val")),
            ],
            vec![DataType::Int64; 2],
            Arc::clone(&r_schema),
            Vec::new(),
            Some(same_key.clone()),
            Arc::clone(&combined),
            Arc::clone(output),
        );
        let ops = std::iter::once(BoxedOp::new(join)).chain(meddler).collect();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
        let out = Arc::new(ResultBuffer::new());
        let source = BoxedSource::new(SpoolSource::from_batches(vec![left]));
        let sink = BoxedSink::new(ResultSink::new(Arc::clone(&out)));
        execute_pipelines(&[Pipeline::new("meddler", source, ops, sink)], &ctx).unwrap();
        let mut rows = Vec::new();
        for batch in out.take_batches() {
            batch.append_rows(&mut rows).unwrap();
        }
        let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
        rows.sort();
        rows
    };
    let model = |keys: &[i64], kind: JoinKind| {
        let mut rows = Vec::new();
        for key in keys {
            let found = expected.get(key).map_or(&[][..], Vec::as_slice);
            let key = Value::Int64(*key);
            match kind {
                JoinKind::Semi if !found.is_empty() => rows.push(vec![key]),
                JoinKind::Anti if found.is_empty() => rows.push(vec![key]),
                JoinKind::Left if found.is_empty() => {
                    rows.push(vec![key, Value::Null, Value::Null]);
                }
                JoinKind::Inner | JoinKind::Left => {
                    let found = found.iter().map(|&val| Value::Int64(val));
                    rows.extend(found.map(|val| vec![key.clone(), key.clone(), val]));
                }
                _ => {}
            }
        }
        let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
        rows.sort();
        rows
    };

    let rising: Vec<i64> = (0..KEYS + 10).chain([5_000, 5_001]).collect();
    let falling: Vec<i64> = rising.iter().rev().copied().collect();
    let scattered: Vec<i64> = (0..400).map(|i| i * 997 % KEYS).collect();
    let in_turns: Vec<i64> = (0..400).flat_map(|i| [i, 400 + i]).collect();
    let repeated: Vec<i64> = (0..600).map(|i| i / 3 * 2).collect();
    for (n, (keys, kind)) in [
        (rising, JoinKind::Inner),
        (falling, JoinKind::Left),
        (repeated, JoinKind::Semi),
        (in_turns, JoinKind::Anti),
        (scattered, JoinKind::Inner),
    ]
    .iter()
    .enumerate()
    {
        let expected = model(keys, *kind);
        assert!(!expected.is_empty());
        let steps = Arc::new(AtomicUsize::new(n));
        let meddler = Meddler {
            db: Arc::clone(&db),
            table: tid,
            keys: keys.clone(),
            rows: by_key.clone(),
            steps: Arc::clone(&steps),
        };
        let found = run(keys, *kind, Some(BoxedOp::new(meddler)));
        assert!(found == expected, "{kind:?}, order {n}, while rows change");
        let steps = steps.load(Ordering::Relaxed) - n;
        assert!(steps > 15, "{kind:?}, order {n}: only {steps} changes");
        let found = run(keys, *kind, None);
        assert!(found == expected, "{kind:?}, order {n}, afterwards");
    }

    open.abort().unwrap();
    txn.abort().unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn neighbouring_keys_are_looked_up_without_opening_their_pages_again() {
    let dir = temp_db_dir("inlj_pages");
    let db = Arc::new(crate::Database::open(&dir, small_pages()).unwrap());
    let (tid, iid) = lookup_table(&db);
    let mut w = db.begin_txn();
    for key in 0..2_000 {
        w.insert(tid, lookup_row(key, 0)).unwrap();
    }
    w.commit().unwrap();

    let txn = db.begin_owned_txn();
    // How many pages it takes to look up these keys.
    let pages = |keys: &mut dyn Iterator<Item = i64>| {
        let before = db.stats().buffer_pool;
        let mut lookup = txn.index_lookup(tid, iid).unwrap();
        for key in keys {
            let key = Value::Int64(key);
            let (lower, upper) =
                encode_scan_bounds(std::slice::from_ref(&key), None, None).unwrap();
            let mut found = Vec::new();
            let on_row = |row: Row| {
                found.extend(row.values);
                Ok(true)
            };
            lookup
                .rows(&lower, upper.as_deref(), &[0], || false, on_row)
                .unwrap();
            assert_eq!(found, [key]);
        }
        let after = db.stats().buffer_pool;
        after.hits + after.misses - before.hits - before.misses
    };
    // An inner page and a leaf of each tree. The threads of the database can read pages too.
    let single = (0..5).map(|_| pages(&mut std::iter::once(1_000))).min();
    assert_eq!(single, Some(4));
    let scattered = pages(&mut (0..2_000).map(|i| i * 997 % 2_000));
    assert!((7_500..8_500).contains(&scattered), "{scattered}");
    let rising = pages(&mut (0..2_000));
    assert!(rising < 800, "{rising}");
    let falling = pages(&mut (0..2_000).rev());
    assert!(falling < 800, "{falling}");

    txn.finish_readonly().unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
