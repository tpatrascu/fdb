use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

use arrow_array::{BooleanArray, Int64Array, StringViewArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::SchemaRef;

use super::*;
use crate::error::Error;
use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
use crate::exec::pipeline::spool::{
    CteSpoolSink, LimitOffsetOp, ResultBuffer, ResultSink, SpoolBuffer,
};
use crate::exec::pipeline::{PipelineSink, PipelineSource, VectorizedOp};
use crate::exec::{AtomicExecutionStats, ExecutionConfig};
use crate::types::{DataType, Value};

struct VecMorselSource {
    batches: Vec<ExecBatch>,
    next_idx: AtomicUsize,
}

impl VecMorselSource {
    fn new(batches: Vec<ExecBatch>) -> Self {
        Self {
            batches,
            next_idx: AtomicUsize::new(0),
        }
    }
}

impl PipelineSource for VecMorselSource {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn next_batch(&self, _local: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
        Ok(self.batches.get(idx).cloned())
    }

    fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
        self.batches.len().max(1)
    }
}

struct EvenFilterOp;

impl VectorizedOp for EvenFilterOp {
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
        let col = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mask = BooleanArray::new(
            BooleanBuffer::collect_bool(col.len(), |i| col.value(i) % 2 == 0),
            None,
        );
        let filtered = batch.filter(&mask)?;
        if filtered.is_empty() {
            Ok(true)
        } else {
            emit(filtered)
        }
    }
}

struct FailingOp {
    fail_on_value: i64,
}

impl VectorizedOp for FailingOp {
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
        let col = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        if col.values().contains(&self.fail_on_value) {
            return Err(Error::SqlExec("boom".into()));
        }
        emit(batch)
    }
}

struct SumSink {
    total: Arc<Mutex<i64>>,
    finalized: Arc<AtomicBool>,
    stop_after_rows: Option<usize>,
    seen_rows: AtomicUsize,
}

impl PipelineSink for SumSink {
    type LocalState = i64;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<i64> {
        Ok(0)
    }

    fn consume(&self, batch: ExecBatch, local: &mut i64, _ctx: &ExecContext<'_>) -> Result<bool> {
        let col = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for &v in col.values().iter() {
            *local += v;
        }
        let total_seen = self.seen_rows.fetch_add(col.len(), Ordering::Relaxed) + col.len();
        if let Some(lim) = self.stop_after_rows
            && total_seen >= lim
        {
            return Ok(false);
        }
        Ok(true)
    }

    fn combine(&self, local: i64, _ctx: &ExecContext<'_>) -> Result<()> {
        *self.total.lock().unwrap() += local;
        Ok(())
    }

    fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        self.finalized.store(true, Ordering::Relaxed);
        Ok(())
    }
}

fn make_batches(schema: &SchemaRef, num_morsels: usize, rows_per_morsel: usize) -> Vec<ExecBatch> {
    let mut out = Vec::with_capacity(num_morsels);
    let mut cur = 0i64;
    for _ in 0..num_morsels {
        let mut rows = Vec::with_capacity(rows_per_morsel);
        for _ in 0..rows_per_morsel {
            rows.push(vec![Value::Int64(cur)]);
            cur += 1;
        }
        out.push(ExecBatch::new(rows_to_record_batch(schema, &rows).unwrap()));
    }
    out
}

struct SpillTrackingSource {
    input: VecMorselSource,
    _spill: Arc<crate::exec::spill::SpillFile>,
}

impl PipelineSource for SpillTrackingSource {
    type LocalState = crate::exec::MemoryReservation;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        let mut reservation = ctx.reserve_memory("spill tracking source");
        reservation.try_grow(1)?;
        Ok(reservation)
    }

    fn next_batch(
        &self,
        _local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        self.input.next_batch(&mut (), ctx)
    }
}

struct SpillTrackingOp {
    _spill: Arc<crate::exec::spill::SpillFile>,
    stop: bool,
    fail_on_second_batch: bool,
}

impl VectorizedOp for SpillTrackingOp {
    type LocalState = (crate::exec::MemoryReservation, usize);

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        let mut reservation = ctx.reserve_memory("spill tracking operator");
        reservation.try_grow(1)?;
        Ok((reservation, 0))
    }

    fn process(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        local.1 += 1;
        emit(batch.clone())?;
        if self.fail_on_second_batch && local.1 == 2 {
            return Err(Error::SqlExec("test operator failure".into()));
        }
        emit(batch)?;
        Ok(!self.stop)
    }
}

fn spill_tracking_iter(
    ctx: &ExecContext<'_>,
    stop: bool,
    fail_on_second_batch: bool,
) -> (PipelineBatchIter, std::path::PathBuf, std::path::PathBuf) {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let (source_run, source_file) = ctx
        .spill_manager()
        .create_spill_file(ctx.query_id(), ctx.stats)
        .unwrap();
    let (operator_run, operator_file) = ctx
        .spill_manager()
        .create_spill_file(ctx.query_id(), ctx.stats)
        .unwrap();
    drop((source_file, operator_file));
    let source_path = source_run.path().to_owned();
    let operator_path = operator_run.path().to_owned();
    let iter = PipelineBatchIter::new(
        BoxedSource::new(SpillTrackingSource {
            input: VecMorselSource::new(make_batches(&schema, 2, 1)),
            _spill: source_run,
        }),
        vec![BoxedOp::new(SpillTrackingOp {
            _spill: operator_run,
            stop,
            fail_on_second_batch,
        })],
    );
    (iter, source_path, operator_path)
}

#[test]
fn terminal_pull_releases_resources_before_iterator_drop() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let (mut iter, source, op) = spill_tracking_iter(&ctx, false, false);
    for _ in 0..4 {
        assert!(iter.next_batch(&ctx).unwrap().is_some());
    }
    assert_eq!(ctx.memory_manager().used_bytes(), 2);
    assert!(source.is_file() && op.is_file());

    assert!(iter.next_batch(&ctx).unwrap().is_none());
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
    assert!(!source.exists() && !op.exists());
    assert!(iter.next_batch(&ctx).unwrap().is_none());
}

#[test]
fn stopped_pull_releases_resources_and_keeps_queued_output() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let (mut iter, source, op) = spill_tracking_iter(&ctx, true, false);

    drop(iter.next_batch(&ctx).unwrap().unwrap());
    // Only the queued output stays charged; operator and source state are released.
    assert_eq!(iter.buffered_len(), 1);
    assert!(ctx.memory_manager().used_bytes() > 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
    assert!(!source.exists() && !op.exists());
    let queued = iter.next_batch(&ctx).unwrap().unwrap();
    assert!(queued.is_charged_or_pinned());
    drop(queued);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert!(iter.next_batch(&ctx).unwrap().is_none());
}

/// `F-010`: queued stage outputs are charged and byte-capped; overflow goes to disk, comes back
/// in FIFO order, and clearing the queue releases its memory and spill files.
/// The queue head is handed over without a workspace, but a second output is retained only
/// once a protected overflow workspace is funded. A refusal leaves the queue unchanged, and
/// draining the queue releases the workspace.
#[test]
fn stage_output_queue_funds_overflow_before_retaining_beyond_the_head() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        target_batch_bytes: 32 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let make = |start: i64| {
        let ids: Vec<i64> = (start..start + 16).collect();
        ExecBatch::new(
            arrow_array::RecordBatch::try_new(
                Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                vec![Arc::new(Int64Array::from(ids)) as arrow_array::ArrayRef],
            )
            .unwrap(),
        )
    };
    let mem = Arc::clone(ctx.memory_manager());
    let mut queue = StageOutputQueue::default();
    let mut competing = ctx.reserve_memory("test_competing");
    competing.try_grow(mem.available_bytes() - 1024).unwrap();
    queue.push(make(0), &ctx).unwrap();
    let used = mem.used_bytes();
    let err = queue.push(make(16), &ctx).unwrap_err();
    assert!(matches!(err, Error::MemoryLimitExceeded { .. }), "{err:?}");
    assert_eq!(queue.buffered.len(), 1);
    assert!(!queue.overflowing);
    assert_eq!(mem.used_bytes(), used);
    assert_eq!(
        mem.admission_outcome_count(crate::exec::spill::AdmissionOutcome::Terminal),
        1
    );
    drop(competing);
    queue.push(make(16), &ctx).unwrap();
    assert!(queue.overflow.protected_bytes() > 0);
    let mut ids = Vec::new();
    while let Some(out) = queue.pop(&ctx).unwrap() {
        let a = out
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(a.values().iter().copied());
    }
    assert_eq!(ids, (0..32).collect::<Vec<_>>());
    assert_eq!(queue.overflow.protected_bytes(), 0);
    assert_eq!(mem.used_bytes(), 0);
}

#[test]
fn stage_output_queue_spills_overflow_in_order_and_cleans_up() {
    let cfg = ExecutionConfig {
        memory_limit_bytes: 256 * 1024,
        target_batch_bytes: 32 * 1024,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
        arrow_schema::Field::new("pad", arrow_schema::DataType::Utf8View, false),
    ]));
    let pad = "p".repeat(64);
    let make = |start: i64| {
        let ids: Vec<i64> = (start..start + 64).collect();
        let pads: Vec<&str> = ids.iter().map(|_| pad.as_str()).collect();
        ExecBatch::new(
            arrow_array::RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)) as arrow_array::ArrayRef,
                    Arc::new(StringViewArray::from(pads)),
                ],
            )
            .unwrap(),
        )
    };
    let cap = StageOutputQueue::byte_cap(&ctx);
    let mut queue = StageOutputQueue::default();
    let batches: Vec<_> = (0..32).map(|i| make(i * 64)).collect();
    ctx.memory_manager().reset_reservation_ops();
    for batch in batches {
        queue.push(batch, &ctx).unwrap();
    }
    // Queueing costs O(1) reservation operations per batch, buffered or spilled.
    let ops = ctx.memory_manager().reservation_ops();
    assert!(ops <= 32 * 16, "{ops} reservation ops for 32 pushes");
    assert_eq!(queue.len(), queue.buffered.len() + 1);
    assert!(queue.overflowing, "32 batches must overflow");
    assert!(queue.buffered_bytes <= cap + 16 * 1024);
    assert!(ctx.memory_manager().used_bytes() >= queue.buffered_bytes);
    assert!(ctx.spill_manager().active_file_count() > 0);

    let mut next_id = 0i64;
    while let Some(out) = queue.pop(&ctx).unwrap() {
        assert!(out.is_charged_or_pinned());
        let ids = out
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for id in ids.values() {
            assert_eq!(*id, next_id);
            next_id += 1;
        }
    }
    assert_eq!(next_id, 32 * 64);
    assert_eq!(ctx.memory_manager().used_bytes(), 0);

    // Clearing a queue that still holds buffered and spilled outputs releases everything.
    for i in 0..32 {
        queue.push(make(i * 64), &ctx).unwrap();
    }
    assert!(ctx.spill_manager().active_file_count() > 0);
    queue.clear();
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
}

#[test]
fn failed_pull_releases_resources_and_discards_queued_output() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let (mut iter, source, op) = spill_tracking_iter(&ctx, false, true);
    assert!(iter.next_batch(&ctx).unwrap().is_some());
    assert!(iter.next_batch(&ctx).unwrap().is_some());
    assert!(source.is_file() && op.is_file());

    assert!(matches!(
        iter.next_batch(&ctx),
        Err(Error::SqlExec(message)) if message == "test operator failure"
    ));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
    assert!(!source.exists() && !op.exists());
    assert!(iter.next_batch(&ctx).unwrap().is_none());
}

#[test]
fn cancelled_pull_releases_resources_and_discards_queued_output() {
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let (mut iter, source, op) = spill_tracking_iter(&ctx, false, false);
    assert!(iter.next_batch(&ctx).unwrap().is_some());
    assert_eq!(iter.buffered_len(), 1);
    assert!(source.is_file() && op.is_file());

    cancelled.store(true, Ordering::Relaxed);
    assert!(matches!(iter.next_batch(&ctx), Err(Error::Cancelled)));
    assert_eq!(ctx.memory_manager().used_bytes(), 0);
    assert_eq!(ctx.spill_manager().active_file_count(), 0);
    assert!(!source.exists() && !op.exists());
    cancelled.store(false, Ordering::Relaxed);
    assert!(iter.next_batch(&ctx).unwrap().is_none());
}

#[test]
fn scheduler_spools_only_nonzero_rows_and_releases_sparse_view_buffers() {
    let schema = arrow_schema_from_types(&[("text", DataType::VarChar, true)]);
    let rows: Vec<_> = (0..256)
        .map(|i| vec![Value::VarChar(format!("{i}-{}", "x".repeat(256)))])
        .collect();
    let batch = rows_to_record_batch(&schema, &rows).unwrap();
    let mut weights = vec![0; rows.len()];
    weights[3] = 2;
    weights[19] = -1;
    let mixed = ExecBatch::with_weights(batch.clone(), Int64Array::from(weights)).unwrap();
    let zero = ExecBatch::with_weights(batch, Int64Array::from(vec![0; rows.len()])).unwrap();
    for worker_threads in [1, 2] {
        let config = ExecutionConfig {
            worker_threads,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let buffer = Arc::new(SpoolBuffer::new());
        let pipeline = Pipeline::new(
            "weighted_spool",
            BoxedSource::new(VecMorselSource::new(vec![mixed.clone(), zero.clone()])),
            vec![],
            BoxedSink::new(CteSpoolSink::new(Arc::clone(&buffer))),
        );
        assert_eq!(pipeline.effective_workers(&ctx), worker_threads);
        execute_pipeline(&pipeline, &ctx).unwrap();

        let [output] = buffer.batches() else {
            panic!("expected exactly one nonempty output batch");
        };
        assert_eq!(output.weights_slice(), Some(&[2, -1][..]));
        let mut output_rows = Vec::new();
        output.append_rows(&mut output_rows).unwrap();
        assert_eq!(output_rows, [rows[3].clone(), rows[19].clone()]);
        let views = output
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert!(
            views
                .data_buffers()
                .iter()
                .map(|b| b.capacity())
                .sum::<usize>()
                < 2048
        );
    }
}

#[test]
fn single_thread_and_parallel_morsel_scheduler_match_exactly() {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let batches = make_batches(&schema, 16, 25); // 0..400
    let expected_even_sum: i64 = (0..400).filter(|x| x % 2 == 0).sum();

    for workers in [1, 4] {
        let cfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let total = Arc::new(Mutex::new(0i64));
        let finalized = Arc::new(AtomicBool::new(false));
        let p = Pipeline::new(
            "even_sum",
            BoxedSource::new(VecMorselSource::new(batches.clone())),
            vec![BoxedOp::new(EvenFilterOp)],
            BoxedSink::new(SumSink {
                total: Arc::clone(&total),
                finalized: Arc::clone(&finalized),
                stop_after_rows: None,
                seen_rows: AtomicUsize::new(0),
            }),
        );
        assert_eq!(p.effective_workers(&ctx), workers);
        execute_pipeline(&p, &ctx).unwrap();
        assert!(*total.lock().unwrap() == expected_even_sum);
        assert!(finalized.load(Ordering::Relaxed));
        let snap = stats.snapshot();
        assert_eq!(snap.pipelines_executed, 1);
        assert_eq!(snap.batches_processed, 16);
    }
}

#[test]
fn early_stop_is_pipeline_local_and_does_not_cancel_downstream_pipelines() {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);

    // Deterministic single-thread check: p1 must stop after exactly 1 batch (rows 0..10).
    {
        let batches = make_batches(&schema, 20, 10);
        let cfg = ExecutionConfig {
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let total1 = Arc::new(Mutex::new(0i64));
        let fin1 = Arc::new(AtomicBool::new(false));
        let p1 = Pipeline::new(
            "early_stop_p1_st",
            BoxedSource::new(VecMorselSource::new(batches.clone())),
            vec![],
            BoxedSink::new(SumSink {
                total: Arc::clone(&total1),
                finalized: Arc::clone(&fin1),
                stop_after_rows: Some(10),
                seen_rows: AtomicUsize::new(0),
            }),
        );

        let total2 = Arc::new(Mutex::new(0i64));
        let fin2 = Arc::new(AtomicBool::new(false));
        let p2 = Pipeline::new(
            "full_p2_st",
            BoxedSource::new(VecMorselSource::new(batches)),
            vec![],
            BoxedSink::new(SumSink {
                total: Arc::clone(&total2),
                finalized: Arc::clone(&fin2),
                stop_after_rows: None,
                seen_rows: AtomicUsize::new(0),
            }),
        );

        execute_pipelines(&[p1, p2], &ctx).unwrap();
        assert!(fin1.load(Ordering::Relaxed));
        assert!(fin2.load(Ordering::Relaxed));
        assert!(!ctx.is_cancelled());
        assert_eq!(*total1.lock().unwrap(), (0..10i64).sum::<i64>());
        assert_eq!(*total2.lock().unwrap(), (0..200i64).sum::<i64>());
        assert_eq!(stats.snapshot().pipelines_executed, 2);
        // 1 batch for p1 + 20 batches for p2 = 21 total batches processed.
        assert_eq!(stats.snapshot().batches_processed, 21);
    }

    // Parallel 4-worker check over 200 paced batches: must stop well before exhausting all 200.
    {
        struct PacedSource {
            batches: Vec<ExecBatch>,
            next_idx: AtomicUsize,
        }
        impl PipelineSource for PacedSource {
            type LocalState = ();
            fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
                Ok(())
            }
            fn next_batch(
                &self,
                _local: &mut (),
                _ctx: &ExecContext<'_>,
            ) -> Result<Option<ExecBatch>> {
                let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
                if idx >= 4 {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                Ok(self.batches.get(idx).cloned())
            }
            fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
                self.batches.len().max(1)
            }
        }

        let batches = make_batches(&schema, 200, 10);
        let full_sum: i64 = (0..2000i64).sum();
        let cfg = ExecutionConfig {
            worker_threads: 4,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let total1 = Arc::new(Mutex::new(0i64));
        let fin1 = Arc::new(AtomicBool::new(false));
        let p1 = Pipeline::new(
            "early_stop_p1_par",
            BoxedSource::new(PacedSource {
                batches: batches.clone(),
                next_idx: AtomicUsize::new(0),
            }),
            vec![],
            BoxedSink::new(SumSink {
                total: Arc::clone(&total1),
                finalized: Arc::clone(&fin1),
                stop_after_rows: Some(10),
                seen_rows: AtomicUsize::new(0),
            }),
        );
        let total2 = Arc::new(Mutex::new(0i64));
        let fin2 = Arc::new(AtomicBool::new(false));
        let p2 = Pipeline::new(
            "full_p2_par",
            BoxedSource::new(VecMorselSource::new(make_batches(&schema, 10, 10))),
            vec![],
            BoxedSink::new(SumSink {
                total: Arc::clone(&total2),
                finalized: Arc::clone(&fin2),
                stop_after_rows: None,
                seen_rows: AtomicUsize::new(0),
            }),
        );

        execute_pipelines(&[p1, p2], &ctx).unwrap();
        assert!(fin1.load(Ordering::Relaxed));
        assert!(fin2.load(Ordering::Relaxed));
        assert!(!ctx.is_cancelled());
        assert!(*total1.lock().unwrap() > 0);
        assert!(*total1.lock().unwrap() < full_sum);
        assert_eq!(*total2.lock().unwrap(), (0..100i64).sum::<i64>());
        assert!(stats.snapshot().batches_processed < 200);
    }
}

#[test]
fn parallel_worker_error_propagates_without_calling_combine_or_finalize() {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let batches = make_batches(&schema, 8, 10);
    let cfg = ExecutionConfig {
        worker_threads: 4,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let total = Arc::new(Mutex::new(0i64));
    let finalized = Arc::new(AtomicBool::new(false));
    let p = Pipeline::new(
        "failing",
        BoxedSource::new(VecMorselSource::new(batches)),
        vec![BoxedOp::new(FailingOp { fail_on_value: 55 })],
        BoxedSink::new(SumSink {
            total: Arc::clone(&total),
            finalized: Arc::clone(&finalized),
            stop_after_rows: None,
            seen_rows: AtomicUsize::new(0),
        }),
    );
    let err = execute_pipeline(&p, &ctx).unwrap_err();
    assert!(err.to_string().contains("boom"));
    assert!(!finalized.load(Ordering::Relaxed));
    assert_eq!(*total.lock().unwrap(), 0, "combine must not run on error");
}

#[test]
fn pipeline_batch_iter_streams_lazily_on_demand() {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let batches = make_batches(&schema, 10, 4); // 10 batches of 4 rows
    let cfg = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    let mut iter = PipelineBatchIter::new(
        BoxedSource::new(VecMorselSource::new(batches)),
        vec![BoxedOp::new(EvenFilterOp)],
    );

    // Pulling 1 batch must only consume 1 source batch (lazy!)
    let first = iter.next_batch(&ctx).unwrap().unwrap();
    assert_eq!(first.num_rows(), 2);
    assert_eq!(stats.snapshot().batches_processed, 1);

    // Drain the rest
    let mut total_rows = first.num_rows();
    while let Some(b) = iter.next_batch(&ctx).unwrap() {
        total_rows += b.num_rows();
    }
    assert_eq!(total_rows, 20);
    assert_eq!(stats.snapshot().batches_processed, 10);
    // A bare iterator counts no pipeline: `pipelines_executed` is incremented by whoever
    // opens the stage (`open_pipeline_plan_stream`), so that opening a stream and dropping
    // it unpolled reports the same count as executing the same plan materialized.
    assert_eq!(stats.snapshot().pipelines_executed, 0);
    // Post-exhaustion idempotency
    assert!(iter.next_batch(&ctx).unwrap().is_none());
    assert_eq!(stats.snapshot().batches_processed, 10);
}

#[test]
fn cancellation_skips_combine_and_finalize_and_returns_cancelled_error() {
    use crate::exec::pipeline::agg::{HashAggregateSink, VecAggSpec};
    use crate::sql::binder::AggKind;

    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let agg_out_schema = arrow_schema_from_types(&[("cnt", DataType::Int64, false)]);
    let batches = make_batches(&schema, 12, 10);

    // 1. Pre-cancelled execute_pipeline (1 and 4 workers) on ungrouped COUNT(*) must NOT
    //    fabricate COUNT(*) = 0 and must NOT increment pipelines_executed.
    for workers in [1, 4] {
        let cfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(true);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "precancel_agg",
            BoxedSource::new(VecMorselSource::new(batches.clone())),
            vec![],
            BoxedSink::new(HashAggregateSink::new(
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
                Arc::clone(&agg_out_schema),
                Arc::clone(&out_spool),
            )),
        );
        assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::Cancelled)));
        assert!(out_spool.batches().is_empty());
        assert_eq!(stats.snapshot().pipelines_executed, 0);
    }

    // 2. Mid-run cancellation on 1 and 4 workers skips combine & finalize.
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
            if !self.fired.swap(true, Ordering::Relaxed) {
                ctx.cancel();
            }
            emit(batch)
        }
    }

    for workers in [1, 4] {
        let cfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "midcancel_agg",
            BoxedSource::new(VecMorselSource::new(batches.clone())),
            vec![BoxedOp::new(CancelAfterOneOp {
                fired: AtomicBool::new(false),
            })],
            BoxedSink::new(HashAggregateSink::new(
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
                Arc::clone(&agg_out_schema),
                Arc::clone(&out_spool),
            )),
        );
        assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::Cancelled)));
        assert!(out_spool.batches().is_empty());
    }

    // 3. execute_pipelines aborts downstream build pipeline with Err(Cancelled).
    let cfg = ExecutionConfig {
        worker_threads: 2,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let p2_total = Arc::new(Mutex::new(0i64));
    let p2_fin = Arc::new(AtomicBool::new(false));
    let p1 = Pipeline::new(
        "cancelling_stage",
        BoxedSource::new(VecMorselSource::new(batches.clone())),
        vec![BoxedOp::new(CancelAfterOneOp {
            fired: AtomicBool::new(false),
        })],
        BoxedSink::new(SumSink {
            total: Arc::new(Mutex::new(0)),
            finalized: Arc::new(AtomicBool::new(false)),
            stop_after_rows: None,
            seen_rows: AtomicUsize::new(0),
        }),
    );
    let p2 = Pipeline::new(
        "downstream_build",
        BoxedSource::new(VecMorselSource::new(batches)),
        vec![],
        BoxedSink::new(SumSink {
            total: Arc::clone(&p2_total),
            finalized: Arc::clone(&p2_fin),
            stop_after_rows: None,
            seen_rows: AtomicUsize::new(0),
        }),
    );
    assert!(matches!(
        execute_pipelines(&[p1, p2], &ctx),
        Err(Error::Cancelled)
    ));
    assert!(!p2_fin.load(Ordering::Relaxed));
    assert_eq!(*p2_total.lock().unwrap(), 0);
    assert_eq!(stats.snapshot().pipelines_executed, 1);
}

#[test]
fn pipeline_batch_iter_handles_init_and_runtime_errors_without_panicking_or_leaking() {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let batches = make_batches(&schema, 3, 2);
    let cfg = ExecutionConfig::default();

    // 1. source.init_local error -> repoll returns Ok(None), no panic (F-002).
    struct FailInitSource;
    impl PipelineSource for FailInitSource {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Err(Error::SqlExec("src init failed".into()))
        }
        fn next_batch(&self, _l: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
            Ok(None)
        }
    }
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let mut iter = PipelineBatchIter::new(BoxedSource::new(FailInitSource), vec![]);
    assert!(iter.next_batch(&ctx).is_err());
    assert!(iter.next_batch(&ctx).unwrap().is_none());

    // 2. ops[1].init_local error -> repoll returns Ok(None), no panic (F-002).
    struct FailInitOp;
    impl VectorizedOp for FailInitOp {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Err(Error::SqlExec("op init failed".into()))
        }
        fn process(
            &self,
            batch: ExecBatch,
            _l: &mut (),
            _ctx: &ExecContext<'_>,
            emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
        ) -> Result<bool> {
            emit(batch)
        }
    }
    let mut iter = PipelineBatchIter::new(
        BoxedSource::new(VecMorselSource::new(batches.clone())),
        vec![BoxedOp::new(EvenFilterOp), BoxedOp::new(FailInitOp)],
    );
    assert!(iter.next_batch(&ctx).is_err());
    assert!(iter.next_batch(&ctx).unwrap().is_none());

    // 3. Multi-emit op emits B1 then fails on B2 -> repoll must NOT leak B1 or pull batch 2 (F-003).
    struct EmitThenFailOp;
    impl VectorizedOp for EmitThenFailOp {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn process(
            &self,
            batch: ExecBatch,
            _l: &mut (),
            _ctx: &ExecContext<'_>,
            emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
        ) -> Result<bool> {
            emit(batch)?;
            Err(Error::SqlExec("failed on second emit".into()))
        }
    }
    let stats2 = AtomicExecutionStats::default();
    let ctx2 = ExecContext::for_test(&[], &cfg, &stats2, &cancelled);
    let mut iter = PipelineBatchIter::new(
        BoxedSource::new(VecMorselSource::new(batches)),
        vec![BoxedOp::new(EmitThenFailOp)],
    );
    assert!(iter.next_batch(&ctx2).is_err());
    assert!(iter.next_batch(&ctx2).unwrap().is_none());
    assert_eq!(stats2.snapshot().batches_processed, 1);
}

#[test]
fn zero_limit_skips_fallible_source_and_finalizes_empty_sink() {
    use crate::exec::pipeline::spool::LimitOffsetOp;

    struct FailSource;
    impl PipelineSource for FailSource {
        type LocalState = ();

        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Err(Error::SqlExec("unexpected source initialization".into()))
        }

        fn next_batch(&self, _local: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
            Err(Error::SqlExec("unexpected source pull".into()))
        }
    }

    let config = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
    let total = Arc::new(Mutex::new(0));
    let finalized = Arc::new(AtomicBool::new(false));
    let pipeline = Pipeline::new(
        "zero_limit",
        BoxedSource::new(FailSource),
        vec![BoxedOp::new(LimitOffsetOp::new(Some(0), 5))],
        BoxedSink::new(SumSink {
            total: Arc::clone(&total),
            finalized: Arc::clone(&finalized),
            stop_after_rows: None,
            seen_rows: AtomicUsize::new(0),
        }),
    );

    ctx.cancel();
    assert!(matches!(
        execute_pipeline(&pipeline, &ctx),
        Err(Error::Cancelled)
    ));
    assert!(!finalized.load(Ordering::Relaxed));
    cancelled.store(false, Ordering::Relaxed);
    execute_pipeline(&pipeline, &ctx).unwrap();
    assert!(finalized.load(Ordering::Relaxed));
    assert_eq!(*total.lock().unwrap(), 0);

    let mut iter = PipelineBatchIter::new(
        BoxedSource::new(FailSource),
        vec![BoxedOp::new(LimitOffsetOp::new(Some(0), 5))],
    );
    assert!(iter.next_batch(&ctx).unwrap().is_none());
    assert!(iter.next_batch(&ctx).unwrap().is_none());
    assert_eq!(stats.snapshot().batches_processed, 0);
}

#[test]
fn pipeline_batch_iter_buffering_early_stop_cancellation_and_amplification_bound() {
    use crate::exec::pipeline::spool::LimitOffsetOp;

    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let cfg = ExecutionConfig {
        target_batch_size: 64,
        ..ExecutionConfig::default()
    };

    // 1. Multi-emit op producing 3 batches per input: draining buffered does NOT re-pull source,
    //    and ctx.cancel() discards remaining buffered batches (F-008).
    struct TripleEmitOp;
    impl VectorizedOp for TripleEmitOp {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn process(
            &self,
            batch: ExecBatch,
            _l: &mut (),
            _ctx: &ExecContext<'_>,
            emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
        ) -> Result<bool> {
            // Also emit an empty batch that must be skipped.
            let empty = ExecBatch::empty(batch.schema());
            if !emit(empty)? {
                return Ok(false);
            }
            for _ in 0..3 {
                if !emit(batch.clone())? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
    }

    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let mut iter = PipelineBatchIter::new(
        BoxedSource::new(VecMorselSource::new(make_batches(&schema, 2, 2))),
        vec![BoxedOp::new(TripleEmitOp)],
    );
    let b1 = iter.next_batch(&ctx).unwrap().unwrap();
    assert_eq!(b1.num_rows(), 2);
    assert_eq!(stats.snapshot().batches_processed, 1);
    assert_eq!(iter.buffered_len(), 2);

    let b2 = iter.next_batch(&ctx).unwrap().unwrap();
    assert_eq!(b2.num_rows(), 2);
    assert_eq!(stats.snapshot().batches_processed, 1);
    assert_eq!(iter.buffered_len(), 1);

    // Cancel while 1 buffered batch remains -> must discard buffered and fail.
    ctx.cancel();
    assert!(matches!(iter.next_batch(&ctx), Err(Error::Cancelled)));
    assert_eq!(iter.buffered_len(), 0);

    // 2. Pre-cancelled PipelineBatchIter fails with 0 pipelines_executed.
    let pre_stats = AtomicExecutionStats::default();
    let pre_cancel = AtomicBool::new(true);
    let pre_ctx = ExecContext::for_test(&[], &cfg, &pre_stats, &pre_cancel);
    let mut pre_iter = PipelineBatchIter::new(
        BoxedSource::new(VecMorselSource::new(make_batches(&schema, 2, 2))),
        vec![],
    );
    assert!(matches!(
        pre_iter.next_batch(&pre_ctx),
        Err(Error::Cancelled)
    ));
    assert_eq!(pre_stats.snapshot().pipelines_executed, 0);

    // 3. LIMIT 0 terminates before pulling any source batch.
    let lim0_stats = AtomicExecutionStats::default();
    let lim0_cancel = AtomicBool::new(false);
    let lim0_ctx = ExecContext::for_test(&[], &cfg, &lim0_stats, &lim0_cancel);
    let mut lim0_iter = PipelineBatchIter::new(
        BoxedSource::new(VecMorselSource::new(make_batches(&schema, 3, 4))),
        vec![BoxedOp::new(LimitOffsetOp::new(Some(0), 0))],
    );
    assert!(lim0_iter.next_batch(&lim0_ctx).unwrap().is_none());
    assert_eq!(lim0_stats.snapshot().batches_processed, 0);

    // 4. Amplifying op (`can_amplify() == true`) over a 1024-row input batch emitting
    //    16 rows per input row (16,384 total rows): adaptive sub-slicing bounds buffered output (F-009).
    struct Amplify16xOp;
    impl VectorizedOp for Amplify16xOp {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn process(
            &self,
            batch: ExecBatch,
            _l: &mut (),
            ctx: &ExecContext<'_>,
            emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
        ) -> Result<bool> {
            let mut rows = Vec::with_capacity(batch.num_rows() * 16);
            let col = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for &v in col.values() {
                for _ in 0..16 {
                    rows.push(vec![Value::Int64(v)]);
                }
            }
            let target = ctx.target_batch_size();
            for chunk in rows.chunks(target) {
                let rb = rows_to_record_batch(&batch.schema(), chunk)?;
                if !emit(ExecBatch::new(rb))? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        fn can_amplify(&self) -> bool {
            true
        }
    }

    let amp_stats = AtomicExecutionStats::default();
    let amp_cancel = AtomicBool::new(false);
    let amp_ctx = ExecContext::for_test(&[], &cfg, &amp_stats, &amp_cancel);
    let big_batch = make_batches(&schema, 1, 1024);
    let mut amp_iter = PipelineBatchIter::new(
        BoxedSource::new(VecMorselSource::new(big_batch)),
        vec![BoxedOp::new(Amplify16xOp)],
    );
    // Pull 1 batch: initial chunk is 16 rows * 16x = 256 rows = 4 batches (1 returned, 3 buffered)
    // instead of 1024 * 16 / 64 = 256 batches!
    let first = amp_iter.next_batch(&amp_ctx).unwrap().unwrap();
    assert_eq!(first.num_rows(), 64);
    assert!(
        amp_iter.buffered_len() <= 8,
        "expected bounded buffered batches on pull 1, got {}",
        amp_iter.buffered_len()
    );
    // Drain all rows to verify exact completeness (1024 * 16 = 16,384 rows, still 1 source batch).
    let mut total = first.num_rows();
    while let Some(b) = amp_iter.next_batch(&amp_ctx).unwrap() {
        total += b.num_rows();
    }
    assert_eq!(total, 1024 * 16);
    assert_eq!(amp_stats.snapshot().batches_processed, 1);
}

#[test]
fn zero_weight_stripping_precedes_limit_and_works_in_pipeline_batch_iter_and_skips_empty_batches() {
    use crate::exec::pipeline::spool::{LimitOffsetOp, ResultBuffer, ResultSink};

    let schema = arrow_schema_from_types(&[("text", DataType::VarChar, true)]);
    let rows: Vec<_> = (0..128)
        .map(|i| vec![Value::VarChar(format!("{i}-{}", "z".repeat(256)))])
        .collect();
    let rb = rows_to_record_batch(&schema, &rows).unwrap();
    let mut weights = vec![0i64; rows.len()];
    weights[2] = 1;
    weights[4] = 1;
    weights[10] = 3;
    let mixed = ExecBatch::with_weights(rb.clone(), Int64Array::from(weights)).unwrap();
    let all_zero = ExecBatch::with_weights(rb, Int64Array::from(vec![0i64; rows.len()])).unwrap();

    let cfg = ExecutionConfig {
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

    // 1. `[all_zero, mixed]` with a counting sink asserts consume is called ONLY once
    //    and empty source batches (`weights = None` and `weights = Some([])`) are skipped (F-015, F-016).
    let empty_unweighted = ExecBatch::empty(Arc::clone(&schema));
    let empty_weighted = ExecBatch::with_weights(
        arrow_array::RecordBatch::new_empty(Arc::clone(&schema)),
        Int64Array::from(Vec::<i64>::new()),
    )
    .unwrap();

    struct CountingSink {
        consume_calls: Arc<AtomicUsize>,
    }
    impl PipelineSink for CountingSink {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn consume(&self, batch: ExecBatch, _l: &mut (), _ctx: &ExecContext<'_>) -> Result<bool> {
            assert!(!batch.is_empty());
            self.consume_calls.fetch_add(1, Ordering::Relaxed);
            Ok(true)
        }
        fn combine(&self, _l: (), _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let p_count = Pipeline::new(
        "zero_then_mixed",
        BoxedSource::new(VecMorselSource::new(vec![
            all_zero.clone(),
            empty_unweighted,
            empty_weighted,
            mixed.clone(),
        ])),
        vec![],
        BoxedSink::new(CountingSink {
            consume_calls: Arc::clone(&calls),
        }),
    );
    execute_pipeline(&p_count, &ctx).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    // 2. LimitOffsetOp(limit=2) over `[0, 0, 1, 0, 1, ..., 3]` MUST emit the 2 live rows (F-007).
    let out_buf = Arc::new(ResultBuffer::new());
    let p_lim = Pipeline::new(
        "weighted_limit",
        BoxedSource::new(VecMorselSource::new(vec![mixed.clone()])),
        vec![BoxedOp::new(LimitOffsetOp::new(Some(2), 0))],
        BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
    );
    execute_pipeline(&p_lim, &ctx).unwrap();
    let mut lim_rows = Vec::new();
    for b in out_buf.take_batches() {
        b.append_rows(&mut lim_rows).unwrap();
    }
    assert_eq!(lim_rows, vec![rows[2].clone(), rows[4].clone()]);

    // 3. PipelineBatchIter strips zero-weight rows and compacts sparse StringView buffers (F-007).
    let mut iter = PipelineBatchIter::new(
        BoxedSource::new(VecMorselSource::new(vec![all_zero, mixed])),
        vec![],
    );
    let out = iter.next_batch(&ctx).unwrap().unwrap();
    assert_eq!(out.num_rows(), 3);
    assert_eq!(out.weights_slice(), Some(&[1, 1, 3][..]));
    let views = out
        .batch
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert!(
        views
            .data_buffers()
            .iter()
            .map(|b| b.capacity())
            .sum::<usize>()
            < 2048
    );
    assert!(iter.next_batch(&ctx).unwrap().is_none());
}

#[test]
fn effective_workers_matrix_and_real_barrier_concurrency_and_worker_panic_stop() {
    use std::collections::HashSet;
    use std::sync::Barrier;
    use std::thread::ThreadId;

    struct ParSource(usize);
    impl PipelineSource for ParSource {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn next_batch(&self, _l: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
            Ok(None)
        }
        fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
            self.0
        }
    }
    struct SerialOp;
    impl VectorizedOp for SerialOp {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn process(
            &self,
            batch: ExecBatch,
            _l: &mut (),
            _ctx: &ExecContext<'_>,
            emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
        ) -> Result<bool> {
            emit(batch)
        }
        fn supports_parallel(&self) -> bool {
            false
        }
    }
    struct SerialSink;
    impl PipelineSink for SerialSink {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn consume(&self, _b: ExecBatch, _l: &mut (), _ctx: &ExecContext<'_>) -> Result<bool> {
            Ok(true)
        }
        fn combine(&self, _l: (), _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn supports_parallel(&self) -> bool {
            false
        }
    }
    struct ParSink;
    impl PipelineSink for ParSink {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn consume(&self, _b: ExecBatch, _l: &mut (), _ctx: &ExecContext<'_>) -> Result<bool> {
            Ok(true)
        }
        fn combine(&self, _l: (), _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
    }

    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    for (cfg_w, src_p, serial_op, serial_sink, expected) in [
        (0, 8, false, false, 1),
        (1, 8, false, false, 1),
        (4, 0, false, false, 1),
        (4, 3, false, false, 3),
        (4, 8, false, false, 4),
        (8, 8, true, false, 1),
        (8, 8, false, true, 1),
        (999, 500, false, false, crate::exec::MAX_WORKER_THREADS),
    ] {
        let cfg = ExecutionConfig {
            worker_threads: cfg_w,
            ..ExecutionConfig::default()
        };
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let ops = if serial_op {
            vec![BoxedOp::new(SerialOp)]
        } else {
            vec![]
        };
        let sink = if serial_sink {
            BoxedSink::new(SerialSink)
        } else {
            BoxedSink::new(ParSink)
        };
        let p = Pipeline::new("cap_matrix", BoxedSource::new(ParSource(src_p)), ops, sink);
        assert_eq!(p.effective_workers(&ctx), expected);
        assert!(format!("{p:?}").contains("cap_matrix"));
    }

    // Real 4-thread concurrency proof via Barrier::new(4) + coordinator-thread combine before finalize.
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let barrier = Arc::new(Barrier::new(4));
    let worker_threads_seen = Arc::new(Mutex::new(HashSet::<ThreadId>::new()));
    let combine_threads = Arc::new(Mutex::new(Vec::<ThreadId>::new()));
    let finalize_seen_combines = Arc::new(AtomicUsize::new(0));
    let combine_count = Arc::new(AtomicUsize::new(0));
    let coord_tid = std::thread::current().id();

    struct BarrierSource {
        initialized: Arc<Mutex<HashSet<ThreadId>>>,
        barrier: Arc<Barrier>,
        batches: Vec<ExecBatch>,
        next_idx: AtomicUsize,
    }
    impl PipelineSource for BarrierSource {
        type LocalState = bool;
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<bool> {
            Ok(false)
        }
        fn next_batch(
            &self,
            waited: &mut bool,
            _ctx: &ExecContext<'_>,
        ) -> Result<Option<ExecBatch>> {
            if !*waited {
                // Observe before the source barrier. Even the earliest pull must see
                // every sink's startup reservations already acquired.
                let initialized = self.initialized.lock().unwrap().len();
                *waited = true;
                self.barrier.wait();
                assert_eq!(initialized, 4);
            }
            let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
            Ok(self.batches.get(idx).cloned())
        }
        fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
            4
        }
    }
    struct ThreadTrackingSink {
        worker_tids: Arc<Mutex<HashSet<ThreadId>>>,
        combine_tids: Arc<Mutex<Vec<ThreadId>>>,
        combine_count: Arc<AtomicUsize>,
        finalize_seen_combines: Arc<AtomicUsize>,
    }
    impl PipelineSink for ThreadTrackingSink {
        type LocalState = ThreadId;
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<ThreadId> {
            let tid = std::thread::current().id();
            self.worker_tids.lock().unwrap().insert(tid);
            Ok(tid)
        }
        fn consume(
            &self,
            _b: ExecBatch,
            local: &mut ThreadId,
            _ctx: &ExecContext<'_>,
        ) -> Result<bool> {
            assert_eq!(*local, std::thread::current().id());
            Ok(true)
        }
        fn combine(&self, _local: ThreadId, _ctx: &ExecContext<'_>) -> Result<()> {
            self.combine_tids
                .lock()
                .unwrap()
                .push(std::thread::current().id());
            self.combine_count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            self.finalize_seen_combines.store(
                self.combine_count.load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
            Ok(())
        }
    }

    let cfg4 = ExecutionConfig {
        worker_threads: 4,
        ..ExecutionConfig::default()
    };
    let ctx4 = ExecContext::for_test(&[], &cfg4, &stats, &cancelled);
    let p_bar = Pipeline::new(
        "barrier_4",
        BoxedSource::new(BarrierSource {
            initialized: Arc::clone(&worker_threads_seen),
            barrier,
            batches: make_batches(&schema, 8, 2),
            next_idx: AtomicUsize::new(0),
        }),
        vec![],
        BoxedSink::new(ThreadTrackingSink {
            worker_tids: Arc::clone(&worker_threads_seen),
            combine_tids: Arc::clone(&combine_threads),
            combine_count: Arc::clone(&combine_count),
            finalize_seen_combines: Arc::clone(&finalize_seen_combines),
        }),
    );
    execute_pipeline(&p_bar, &ctx4).unwrap();
    assert_eq!(worker_threads_seen.lock().unwrap().len(), 4);
    assert!(worker_threads_seen.lock().unwrap().contains(&coord_tid));
    assert_eq!(combine_threads.lock().unwrap().len(), 4);
    assert!(
        combine_threads
            .lock()
            .unwrap()
            .iter()
            .all(|&tid| tid == coord_tid)
    );
    assert_eq!(finalize_seen_combines.load(Ordering::Relaxed), 4);

    // Deterministic worker-0 error priority + worker panic stopping siblings (F-010, F-016).
    struct DeterministicErrSource {
        barrier: Arc<Barrier>,
        worker_id: AtomicUsize,
    }
    impl PipelineSource for DeterministicErrSource {
        type LocalState = usize;
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<usize> {
            Ok(self.worker_id.fetch_add(1, Ordering::Relaxed))
        }
        fn next_batch(&self, id: &mut usize, _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
            self.barrier.wait();
            // Worker 0 runs inline on the coordinator thread.
            let is_coord = std::thread::current()
                .name()
                .is_none_or(|n| !n.starts_with("fdb-pipe-"));
            if is_coord {
                Err(Error::SqlExec("worker_0_error".into()))
            } else {
                Err(Error::SqlExec(format!("helper_{}_error", *id)))
            }
        }
        fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
            2
        }
    }
    let cfg2 = ExecutionConfig {
        worker_threads: 2,
        ..ExecutionConfig::default()
    };
    let ctx2 = ExecContext::for_test(&[], &cfg2, &stats, &cancelled);
    let p_det = Pipeline::new(
        "det_err",
        BoxedSource::new(DeterministicErrSource {
            barrier: Arc::new(Barrier::new(2)),
            worker_id: AtomicUsize::new(0),
        }),
        vec![],
        BoxedSink::new(ParSink),
    );
    let err = execute_pipeline(&p_det, &ctx2).unwrap_err();
    assert!(err.to_string().contains("worker_0_error"));

    // Worker panic stops siblings before scanning 100 paced batches, and reports pipeline name.
    struct PanicOnFirstSource {
        batches: Vec<ExecBatch>,
        next_idx: AtomicUsize,
    }
    impl PipelineSource for PanicOnFirstSource {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn next_batch(&self, _l: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
            let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
            if idx == 0 {
                panic!("synthetic worker boom");
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
            Ok(self.batches.get(idx).cloned())
        }
        fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
            4
        }
    }
    let panic_stats = AtomicExecutionStats::default();
    let panic_ctx = ExecContext::for_test(&[], &cfg4, &panic_stats, &cancelled);
    let p_panic = Pipeline::new(
        "panic_stage_xyz",
        BoxedSource::new(PanicOnFirstSource {
            batches: make_batches(&schema, 100, 1),
            next_idx: AtomicUsize::new(0),
        }),
        vec![],
        BoxedSink::new(ParSink),
    );
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = execute_pipeline(&p_panic, &panic_ctx);
    }));
    let payload = caught.expect_err("expected pipeline worker panic");
    let msg = panic_payload_message(payload.as_ref());
    assert!(
        msg.contains("panic_stage_xyz") && msg.contains("synthetic worker boom"),
        "unexpected panic message: {msg}"
    );
    assert!(
        panic_stats.snapshot().batches_processed < 50,
        "siblings must stop on worker panic; processed {}",
        panic_stats.snapshot().batches_processed
    );
}

#[test]
fn lifecycle_error_matrix_and_misbehaving_multi_emit_early_stop() {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let batches = make_batches(&schema, 4, 2);

    // 1. Misbehaving multi-emit op that keeps calling emit even after Ok(false) must not
    //    push further batches into downstream sink.
    struct MisbehavingEmitOp;
    impl VectorizedOp for MisbehavingEmitOp {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn process(
            &self,
            batch: ExecBatch,
            _l: &mut (),
            _ctx: &ExecContext<'_>,
            emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
        ) -> Result<bool> {
            let _ = emit(batch.clone())?; // returns Ok(false)
            let _ = emit(batch.clone())?; // ignored by push_through_ops!
            let _ = emit(batch)?;
            Ok(true)
        }
    }
    struct StopOnFirstSink {
        consumed: Arc<AtomicUsize>,
    }
    impl PipelineSink for StopOnFirstSink {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn consume(&self, _b: ExecBatch, _l: &mut (), _ctx: &ExecContext<'_>) -> Result<bool> {
            self.consumed.fetch_add(1, Ordering::Relaxed);
            Ok(false)
        }
        fn combine(&self, _l: (), _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
        fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }
    }
    let cfg1 = ExecutionConfig {
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx1 = ExecContext::for_test(&[], &cfg1, &stats, &cancelled);
    let consumed = Arc::new(AtomicUsize::new(0));
    let p_mis = Pipeline::new(
        "misbehaving_emit",
        BoxedSource::new(VecMorselSource::new(batches.clone())),
        vec![BoxedOp::new(MisbehavingEmitOp)],
        BoxedSink::new(StopOnFirstSink {
            consumed: Arc::clone(&consumed),
        }),
    );
    execute_pipeline(&p_mis, &ctx1).unwrap();
    assert_eq!(consumed.load(Ordering::Relaxed), 1);

    // 2. Full error lifecycle matrix across single-thread and parallel:
    //    combine_calls == 0 & finalize_calls == 0 on init/next/consume errors;
    //    combine error skips finalize; finalize error propagates; execute_pipelines aborts.
    #[derive(Clone, Copy)]
    enum FailAt {
        SrcInit,
        SrcNext,
        SinkInit,
        SinkConsume,
        SinkCombine,
        SinkFinalize,
    }
    struct MatrixSource {
        batches: Vec<ExecBatch>,
        next_idx: AtomicUsize,
        fail: FailAt,
    }
    impl PipelineSource for MatrixSource {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            if matches!(self.fail, FailAt::SrcInit) {
                return Err(Error::SqlExec("src_init_err".into()));
            }
            Ok(())
        }
        fn next_batch(&self, _l: &mut (), _ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
            if matches!(self.fail, FailAt::SrcNext) {
                return Err(Error::SqlExec("src_next_err".into()));
            }
            let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
            Ok(self.batches.get(idx).cloned())
        }
        fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
            self.batches.len().max(1)
        }
    }
    struct MatrixSink {
        fail: FailAt,
        combines: Arc<AtomicUsize>,
        finalizes: Arc<AtomicUsize>,
    }
    impl PipelineSink for MatrixSink {
        type LocalState = ();
        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            if matches!(self.fail, FailAt::SinkInit) {
                return Err(Error::SqlExec("sink_init_err".into()));
            }
            Ok(())
        }
        fn consume(&self, _b: ExecBatch, _l: &mut (), _ctx: &ExecContext<'_>) -> Result<bool> {
            if matches!(self.fail, FailAt::SinkConsume) {
                return Err(Error::SqlExec("sink_consume_err".into()));
            }
            Ok(true)
        }
        fn combine(&self, _l: (), _ctx: &ExecContext<'_>) -> Result<()> {
            self.combines.fetch_add(1, Ordering::Relaxed);
            if matches!(self.fail, FailAt::SinkCombine) {
                return Err(Error::SqlExec("sink_combine_err".into()));
            }
            Ok(())
        }
        fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            self.finalizes.fetch_add(1, Ordering::Relaxed);
            if matches!(self.fail, FailAt::SinkFinalize) {
                return Err(Error::SqlExec("sink_finalize_err".into()));
            }
            Ok(())
        }
    }

    for workers in [1, 2] {
        let cfg = ExecutionConfig {
            worker_threads: workers,
            ..ExecutionConfig::default()
        };
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        for (fail, expected_msg, expect_combines, expect_finalizes) in [
            (FailAt::SrcInit, "src_init_err", false, false),
            (FailAt::SrcNext, "src_next_err", false, false),
            (FailAt::SinkInit, "sink_init_err", false, false),
            (FailAt::SinkConsume, "sink_consume_err", false, false),
            (FailAt::SinkCombine, "sink_combine_err", true, false),
            (FailAt::SinkFinalize, "sink_finalize_err", true, true),
        ] {
            let combines = Arc::new(AtomicUsize::new(0));
            let finalizes = Arc::new(AtomicUsize::new(0));
            let p = Pipeline::new(
                "matrix",
                BoxedSource::new(MatrixSource {
                    batches: batches.clone(),
                    next_idx: AtomicUsize::new(0),
                    fail,
                }),
                vec![],
                BoxedSink::new(MatrixSink {
                    fail,
                    combines: Arc::clone(&combines),
                    finalizes: Arc::clone(&finalizes),
                }),
            );
            let err = execute_pipeline(&p, &ctx).unwrap_err();
            assert!(err.to_string().contains(expected_msg));
            assert_eq!(combines.load(Ordering::Relaxed) > 0, expect_combines);
            assert_eq!(finalizes.load(Ordering::Relaxed) > 0, expect_finalizes);
        }
    }

    // execute_pipelines aborts remaining pipelines on error.
    let p2_fin = Arc::new(AtomicBool::new(false));
    let p_err = Pipeline::new(
        "p_err",
        BoxedSource::new(MatrixSource {
            batches: batches.clone(),
            next_idx: AtomicUsize::new(0),
            fail: FailAt::SrcNext,
        }),
        vec![],
        BoxedSink::new(MatrixSink {
            fail: FailAt::SrcNext,
            combines: Arc::new(AtomicUsize::new(0)),
            finalizes: Arc::new(AtomicUsize::new(0)),
        }),
    );
    let p_after = Pipeline::new(
        "p_after",
        BoxedSource::new(VecMorselSource::new(batches)),
        vec![],
        BoxedSink::new(SumSink {
            total: Arc::new(Mutex::new(0)),
            finalized: Arc::clone(&p2_fin),
            stop_after_rows: None,
            seen_rows: AtomicUsize::new(0),
        }),
    );
    assert!(execute_pipelines(&[p_err, p_after], &ctx1).is_err());
    assert!(!p2_fin.load(Ordering::Relaxed));
}

/// Operator that buffers all input batches during `process` and emits them one batch per
/// `flush_next` call (modeling Grace `HashJoinProbeOp` EOF flushing).
struct BufferingFlushOp {
    tag_offset: i64,
    stop_status: FlushStatus,
    cancel_on_second_flush: Option<Arc<AtomicUsize>>,
}

#[derive(Default)]
struct BufferedFlushState {
    batches: VecDeque<ExecBatch>,
    stopped: bool,
}

impl VectorizedOp for BufferingFlushOp {
    type LocalState = BufferedFlushState;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(BufferedFlushState::default())
    }

    fn process(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
        _emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let col = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let shifted: Vec<i64> = col.values().iter().map(|&v| v + self.tag_offset).collect();
        let rb = arrow_array::RecordBatch::try_new(
            batch.schema(),
            vec![Arc::new(Int64Array::from(shifted))],
        )?;
        local.batches.push_back(ExecBatch::new(rb));
        Ok(true)
    }

    fn flush_next(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        assert!(!local.stopped, "scheduler resumed a stopped flusher");
        let Some(next) = local.batches.pop_front() else {
            return Ok(FlushStatus::Done);
        };
        let accepted = emit(next)?;
        if let Some(calls) = &self.cancel_on_second_flush
            && calls.fetch_add(1, Ordering::Relaxed) == 1
        {
            ctx.cancel();
        }
        if !accepted {
            local.stopped = true;
            return Ok(self.stop_status);
        }
        Ok(if local.batches.is_empty() {
            FlushStatus::Done
        } else {
            FlushStatus::More
        })
    }

    fn has_flush_output(&self, local: &Self::LocalState) -> bool {
        !local.stopped && !local.batches.is_empty()
    }
}

fn assert_chained_flush_output(pull: bool, limit_idx: Option<usize>, stop_status: FlushStatus) {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let cfg = ExecutionConfig {
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let source = BoxedSource::new(VecMorselSource::new(make_batches(&schema, 3, 2)));
    let mut ops = [10, 100]
        .into_iter()
        .map(|tag_offset| {
            BoxedOp::new(BufferingFlushOp {
                tag_offset,
                stop_status,
                cancel_on_second_flush: None,
            })
        })
        .collect::<Vec<_>>();
    if let Some(idx) = limit_idx {
        ops.insert(idx, BoxedOp::new(LimitOffsetOp::new(Some(3), 0)));
    }
    let mut rows = Vec::new();
    if pull {
        let mut iter = PipelineBatchIter::new(source, ops);
        while let Some(batch) = iter.next_batch(&ctx).unwrap() {
            batch.append_rows(&mut rows).unwrap();
        }
        assert!(iter.next_batch(&ctx).unwrap().is_none());
    } else {
        let output = Arc::new(ResultBuffer::new());
        let pipeline = Pipeline::new(
            "chained_flush",
            source,
            ops,
            BoxedSink::new(ResultSink::new(Arc::clone(&output))),
        );
        execute_pipeline(&pipeline, &ctx).unwrap();
        for batch in output.take_batches() {
            batch.append_rows(&mut rows).unwrap();
        }
    }
    let expected = (0..if limit_idx.is_some() { 3 } else { 6 })
        .map(|v| vec![Value::Int64(110 + v)])
        .collect::<Vec<_>>();
    assert_eq!(rows, expected, "pull={pull}, LIMIT position {limit_idx:?}");
    assert!(!ctx.is_cancelled());
    assert_eq!(
        stats.snapshot().batches_processed,
        if limit_idx == Some(0) { 2 } else { 3 }
    );
}

#[test]
fn chained_eof_flush_and_terminal_limit_work_in_push_and_pull() {
    for pull in [false, true] {
        assert_chained_flush_output(pull, None, FlushStatus::Stopped);
        assert_chained_flush_output(pull, Some(2), FlushStatus::Stopped);
    }
}

#[test]
fn limit_before_chained_eof_flushers_preserves_the_accepted_prefix() {
    for pull in [false, true] {
        assert_chained_flush_output(pull, Some(0), FlushStatus::Stopped);
    }
}

#[test]
fn limit_during_eof_flush_preserves_rows_buffered_downstream() {
    for pull in [false, true] {
        for status in [FlushStatus::Stopped, FlushStatus::Done, FlushStatus::More] {
            assert_chained_flush_output(pull, Some(1), status);
        }
    }
}

#[test]
fn cancellation_inside_flush_stops_push_and_discards_queued_pull_output() {
    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let cfg = ExecutionConfig {
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    for pull in [false, true] {
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let source = BoxedSource::new(VecMorselSource::new(make_batches(&schema, 3, 1)));
        let flush_calls = Arc::new(AtomicUsize::new(0));
        let ops = vec![BoxedOp::new(BufferingFlushOp {
            tag_offset: 10,
            stop_status: FlushStatus::Stopped,
            cancel_on_second_flush: Some(Arc::clone(&flush_calls)),
        })];

        if pull {
            let mut iter = PipelineBatchIter::new(source, ops);
            let first = iter.next_batch(&ctx).unwrap().unwrap();
            let mut rows = Vec::new();
            first.append_rows(&mut rows).unwrap();
            assert_eq!(rows, [vec![Value::Int64(10)]]);
            assert_eq!(flush_calls.load(Ordering::Relaxed), 1);
            assert!(!ctx.is_cancelled());
            assert!(matches!(iter.next_batch(&ctx), Err(Error::Cancelled)));
            assert_eq!(iter.buffered_len(), 0);
            assert!(iter.ops.is_empty());
            assert!(ctx.is_cancelled());
            cancelled.store(false, Ordering::Relaxed);
            assert!(iter.next_batch(&ctx).unwrap().is_none());
        } else {
            let total = Arc::new(Mutex::new(0));
            let finalized = Arc::new(AtomicBool::new(false));
            let pipeline = Pipeline::new(
                "cancel_during_flush",
                source,
                ops,
                BoxedSink::new(SumSink {
                    total: Arc::clone(&total),
                    finalized: Arc::clone(&finalized),
                    stop_after_rows: None,
                    seen_rows: AtomicUsize::new(0),
                }),
            );
            assert!(matches!(
                execute_pipeline(&pipeline, &ctx),
                Err(Error::Cancelled)
            ));
            assert_eq!(*total.lock().unwrap(), 0);
            assert!(!finalized.load(Ordering::Relaxed));
        }
        assert_eq!(flush_calls.load(Ordering::Relaxed), 2);
        assert_eq!(stats.snapshot().batches_processed, 3);
    }
}

#[test]
fn parallel_limit_flushes_accepted_rows_from_each_worker() {
    struct ParallelTestSource {
        source: VecMorselSource,
        first_batches: Mutex<usize>,
        first_batches_ready: std::sync::Condvar,
    }

    impl PipelineSource for ParallelTestSource {
        type LocalState = bool;

        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<bool> {
            Ok(false)
        }

        fn next_batch(
            &self,
            issued_first_batch: &mut bool,
            ctx: &ExecContext<'_>,
        ) -> Result<Option<ExecBatch>> {
            let batch = self.source.next_batch(&mut (), ctx)?;
            if !*issued_first_batch {
                *issued_first_batch = true;
                let mut first_batches = self.first_batches.lock().unwrap();
                *first_batches += 1;
                self.first_batches_ready.notify_all();
                let timeout = std::time::Duration::from_secs(10);
                let (first_batches, _) = self
                    .first_batches_ready
                    .wait_timeout_while(first_batches, timeout, |n| *n < 2)
                    .unwrap();
                if *first_batches < 2 {
                    return Err(Error::SqlExec("expected two test workers".into()));
                }
            }
            Ok(batch)
        }

        fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
            2
        }
    }

    let schema = arrow_schema_from_types(&[("v", DataType::Int64, false)]);
    let cfg = ExecutionConfig {
        worker_threads: 2,
        target_batch_size: 1,
        ..ExecutionConfig::default()
    };
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
    let output = Arc::new(ResultBuffer::new());
    let pipeline = Pipeline::new(
        "parallel_limit_flush",
        BoxedSource::new(ParallelTestSource {
            source: VecMorselSource::new(make_batches(&schema, 2, 2)),
            first_batches: Mutex::new(0),
            first_batches_ready: std::sync::Condvar::new(),
        }),
        vec![
            BoxedOp::new(LimitOffsetOp::resolved(Some(3), 0, &ctx)),
            BoxedOp::new(BufferingFlushOp {
                tag_offset: 10,
                stop_status: FlushStatus::Stopped,
                cancel_on_second_flush: None,
            }),
        ],
        BoxedSink::new(ResultSink::new(Arc::clone(&output))),
    );
    assert_eq!(pipeline.effective_workers(&ctx), 2);
    execute_pipeline(&pipeline, &ctx).unwrap();
    let mut batch_sizes: Vec<_> = output
        .take_batches()
        .iter()
        .map(ExecBatch::num_rows)
        .collect();
    batch_sizes.sort_unstable();
    assert_eq!(batch_sizes, [1, 2]);
}

/// The blocking consumer where a worker owning relievable state answers a relief request.
#[derive(Clone, Copy, Debug)]
enum Consumer {
    BetweenBatches,
    StageQueue,
    Spool,
}

/// A1.3.1 sweep: the requester, the owner of the relievable bytes and two bystanders take
/// every position among four workers, under trigger ratios 0.75 and 1.0. The owner answers
/// at each consumer where a worker blocks: between batches, the stage queue and a
/// `SpoolBuffer` consumer. One bystander is parked at the sort gate's independent-release
/// wait and the other exits; both are asked before they answer, so each must acknowledge
/// with zero. The owner answers last, inside the consumer call, and returns its consumer's
/// exact batch. When the owner's hook releases nothing, the requester fails with
/// `NoRelief` after all three acknowledgements.
#[test]
fn relief_ownership_and_trigger_ratio_sweep_across_queue_consumers() {
    use std::sync::Barrier;

    use crate::exec::pipeline::pressure::{
        request_relief, wait_for_independent_release, with_relief, with_worker,
    };
    use crate::exec::pipeline::spool::SpoolSource;
    use crate::exec::spill::{AdmissionOutcome, RefusalCause};

    const HOARD: usize = 64 * 1024;
    let schema = arrow_schema_from_types(&[("id", DataType::Int64, false)]);
    let rows: Vec<Vec<Value>> = (0..16).map(|id| vec![Value::Int64(id)]).collect();
    let mut runs = 0;
    for ratio in [0.75, 1.0] {
        for consumer in [
            Consumer::BetweenBatches,
            Consumer::StageQueue,
            Consumer::Spool,
        ] {
            for release in [true, false] {
                for requester in 0..4 {
                    for owner in (0..4).filter(|&owner| owner != requester) {
                        let others: Vec<usize> = (0..4)
                            .filter(|&worker| worker != requester && worker != owner)
                            .collect();
                        for (gate, exits) in [(others[0], others[1]), (others[1], others[0])] {
                            let context = format!(
                                "ratio={ratio} {consumer:?} release={release} \
                                 requester={requester} owner={owner} gate={gate}"
                            );
                            let config = ExecutionConfig {
                                memory_limit_bytes: 256 * 1024,
                                spill_trigger_ratio: ratio,
                                worker_threads: 4,
                                ..ExecutionConfig::default()
                            };
                            let stats = AtomicExecutionStats::default();
                            let cancelled = AtomicBool::new(false);
                            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
                            let manager = Arc::clone(ctx.memory_manager());
                            let batch =
                                || ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());

                            // The consumer's queued batch, charged before the competitor.
                            let mut queue = StageOutputQueue::default();
                            let spool = Arc::new(SpoolBuffer::new());
                            match consumer {
                                Consumer::BetweenBatches => {}
                                Consumer::StageQueue => queue.push(batch(), &ctx).unwrap(),
                                Consumer::Spool => {
                                    spool.push_batch_checked(batch(), &ctx).unwrap();
                                    spool.seal_checked(&ctx).unwrap();
                                }
                            }
                            let source = SpoolSource::new(Arc::clone(&spool));
                            let mut hoard = ctx.reserve_memory("test_hoard");
                            hoard.try_grow(HOARD).unwrap();
                            let mut competitor = ctx.reserve_memory("test_competitor");
                            competitor.try_grow(manager.available_bytes()).unwrap();
                            assert!(competitor.try_grow(1).is_err(), "{context}");

                            let registry = ctx.relief_registry();
                            let ready = Barrier::new(4);
                            let exited = Barrier::new(2);
                            let done = AtomicBool::new(false);
                            let releases = AtomicUsize::new(0);
                            let (admitted, consumed) = std::thread::scope(|scope| {
                                let (ctx, ready, exited, done, releases) =
                                    (&ctx, &ready, &exited, &done, &releases);
                                let source = &source;
                                let owner_thread = scope.spawn(move || {
                                    let worker = registry.register(owner);
                                    worker.publish(HOARD);
                                    let hoard = std::cell::RefCell::new(hoard);
                                    let relief = || {
                                        if !release {
                                            return Ok(0);
                                        }
                                        let mut hoard = hoard.borrow_mut();
                                        let released = hoard.reserved();
                                        hoard.shrink(released);
                                        releases.fetch_add(1, Ordering::Relaxed);
                                        worker.publish(0);
                                        Ok(released)
                                    };
                                    ready.wait();
                                    registry.wait_for_posted_request();
                                    exited.wait();
                                    registry.wait_for_waiting_worker(gate);
                                    assert_eq!(releases.load(Ordering::Relaxed), 0);
                                    let consumed = with_worker(Some(&worker), || {
                                        with_relief(&relief, || match consumer {
                                            Consumer::BetweenBatches => {
                                                worker.acknowledge(ctx).map(|()| None)
                                            }
                                            Consumer::StageQueue => queue.pop(ctx),
                                            Consumer::Spool => {
                                                let mut local = source.init_local(ctx)?;
                                                source.next_batch(&mut local, ctx)
                                            }
                                        })
                                    })
                                    .unwrap();
                                    // The release happened inside the consumer call.
                                    assert_eq!(
                                        releases.load(Ordering::Relaxed),
                                        usize::from(release)
                                    );
                                    // An unreleased hoard stays charged until the requester
                                    // has its answer.
                                    (consumed, hoard.into_inner())
                                });
                                scope.spawn(move || {
                                    let worker = registry.register(gate);
                                    worker.publish(1);
                                    ready.wait();
                                    registry.wait_for_posted_request();
                                    with_worker(Some(&worker), || {
                                        wait_for_independent_release(ctx, || {
                                            !done.load(Ordering::Acquire)
                                        })
                                    })
                                    .unwrap();
                                });
                                scope.spawn(move || {
                                    let worker = registry.register(exits);
                                    worker.publish(1);
                                    ready.wait();
                                    registry.wait_for_posted_request();
                                    drop(worker);
                                    exited.wait();
                                });
                                let worker = registry.register(requester);
                                ready.wait();
                                let mut wanted = ctx.reserve_memory("test_requester");
                                let nothing = || Ok(0);
                                let admitted = with_worker(Some(&worker), || {
                                    with_relief(&nothing, || {
                                        request_relief(&mut wanted, HOARD / 2, ctx)
                                    })
                                })
                                .map(|()| wanted.reserved());
                                done.store(true, Ordering::Release);
                                registry.wake();
                                let (consumed, hoard) = owner_thread.join().unwrap();
                                assert_eq!(hoard.reserved(), if release { 0 } else { HOARD });
                                drop(worker);
                                (admitted, consumed)
                            });

                            let trace = manager.admission_trace();
                            let answer = trace
                                .iter()
                                .rev()
                                .find(|event| event.label == "test_requester")
                                .unwrap_or_else(|| panic!("{context}: no relief event"));
                            assert_eq!(answer.relief_acknowledged, 3, "{context}: {admitted:?}");
                            if release {
                                assert_eq!(admitted.unwrap(), HOARD / 2, "{context}");
                                assert_eq!(
                                    answer.outcome,
                                    AdmissionOutcome::FallbackSucceeded,
                                    "{context}"
                                );
                            } else {
                                assert!(
                                    matches!(admitted, Err(Error::MemoryLimitExceeded { .. })),
                                    "{context}: {admitted:?}"
                                );
                                assert_eq!(answer.outcome, AdmissionOutcome::Terminal);
                                assert_eq!(answer.cause, RefusalCause::NoRelief, "{context}");
                            }
                            let mut got = Vec::new();
                            if let Some(batch) = &consumed {
                                batch.append_rows(&mut got).unwrap();
                            }
                            match consumer {
                                Consumer::BetweenBatches => assert!(got.is_empty()),
                                _ => assert_eq!(got, rows, "{context}"),
                            }
                            drop(consumed);
                            drop(competitor);
                            drop(source);
                            drop(spool);
                            assert_eq!(manager.used_bytes(), 0, "{context}");
                            assert_eq!(ctx.spill_manager().active_file_count(), 0);
                            runs += 1;
                        }
                    }
                }
            }
        }
    }
    assert_eq!(runs, 2 * 3 * 2 * 12 * 2);
}

/// The spilled block reads of a pipeline source, a sealed `SpoolBuffer` and the stage output
/// queue's overflow, ask for relief when refused. A competitor holds every free byte, and a
/// sibling worker holds a hoard that it releases on request; the read then returns its
/// exact batch. When the sibling releases nothing the read fails with `NoRelief`. Without
/// relief at these reads, the seeded EXCEPT stress failed on a `spool_read_block` refusal
/// while the other worker held relievable DISTINCT state.
#[test]
fn spilled_source_block_reads_ask_a_sibling_for_relief() {
    use crate::exec::pipeline::pressure::{with_relief, with_worker};
    use crate::exec::pipeline::spool::SpoolSource;
    use crate::exec::spill::{AdmissionOutcome, RefusalCause};

    const HOARD: usize = 96 * 1024;
    let schema = arrow_schema_from_types(&[
        ("id", DataType::Int64, false),
        ("pad", DataType::VarChar, false),
    ]);
    let pad = "s".repeat(512);
    let rows = |first: i64| -> Vec<Vec<Value>> {
        (first..first + 16)
            .map(|id| vec![Value::Int64(id), Value::VarChar(format!("{id}{pad}"))])
            .collect()
    };
    for spool_reader in [true, false] {
        for release in [true, false] {
            let label = if spool_reader {
                "spool_read_block"
            } else {
                "stage_stepper_overflow_block"
            };
            let context = format!("{label} release={release}");
            let config = ExecutionConfig {
                memory_limit_bytes: 512 * 1024,
                spill_trigger_ratio: 0.75,
                worker_threads: 2,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let manager = Arc::clone(ctx.memory_manager());
            let batch =
                |first: i64| ExecBatch::new(rows_to_record_batch(&schema, &rows(first)).unwrap());

            // A spilled source whose next read comes from disk.
            let spool = Arc::new(SpoolBuffer::new());
            let source = SpoolSource::new(Arc::clone(&spool));
            let mut source_local = None;
            let mut queue = StageOutputQueue::default();
            let expected: Vec<Vec<Value>>;
            if spool_reader {
                spool.spill_output();
                for first in [0, 16, 32] {
                    spool.push_batch_checked(batch(first), &ctx).unwrap();
                }
                spool.seal_checked(&ctx).unwrap();
                assert!(spool.is_spilled(), "{context}");
                source_local = Some(source.init_local(&ctx).unwrap());
                expected = rows(0);
            } else {
                let mut first = 0;
                while !queue.overflowing {
                    queue.push(batch(first), &ctx).unwrap();
                    first += 16;
                }
                for _ in 0..2 {
                    queue.push(batch(first), &ctx).unwrap();
                    first += 16;
                }
                // Drain RAM and the first overflow block: finishing the overflow writer
                // releases its write workspace, so only a later block read meets the
                // competitor.
                let mut next = 0;
                while !queue.buffered.is_empty() || queue.overflowing {
                    let out = queue.pop(&ctx).unwrap().unwrap();
                    let mut got = Vec::new();
                    out.append_rows(&mut got).unwrap();
                    assert_eq!(got, rows(next), "{context}");
                    next += 16;
                }
                expected = rows(next);
            }
            let mut hoard = ctx.reserve_memory("test_hoard");
            hoard.try_grow(HOARD).unwrap();
            let mut competitor = ctx.reserve_memory("test_competitor");
            competitor.try_grow(manager.available_bytes()).unwrap();
            assert!(competitor.try_grow(1).is_err(), "{context}");

            let registry = ctx.relief_registry();
            let (reader_worker, owner) = (registry.register(0), registry.register(1));
            owner.publish(HOARD);
            let done = AtomicBool::new(false);
            let (read, hoard) = std::thread::scope(|scope| {
                let (ctx, done) = (&ctx, &done);
                let owner_thread = scope.spawn(move || {
                    let hoard = std::cell::RefCell::new(hoard);
                    let relief = || {
                        if !release {
                            return Ok(0);
                        }
                        let mut hoard = hoard.borrow_mut();
                        let released = hoard.reserved();
                        hoard.shrink(released);
                        owner.publish(0);
                        Ok(released)
                    };
                    // The sibling answers between batches, as `drive_worker` does.
                    with_worker(Some(&owner), || {
                        with_relief(&relief, || {
                            while !done.load(Ordering::Acquire) {
                                owner.acknowledge(ctx).unwrap();
                                std::thread::yield_now();
                            }
                        })
                    });
                    drop(owner);
                    hoard.into_inner()
                });
                let nothing = || Ok(0);
                let read = with_worker(Some(&reader_worker), || {
                    with_relief(&nothing, || {
                        if spool_reader {
                            source.next_batch(source_local.as_mut().unwrap(), ctx)
                        } else {
                            queue.pop(ctx)
                        }
                    })
                });
                done.store(true, Ordering::Release);
                (read, owner_thread.join().unwrap())
            });
            drop(reader_worker);
            let trace = manager.admission_trace();
            let answer = trace
                .iter()
                .rev()
                .find(|event| event.label == label && event.outcome != AdmissionOutcome::Refused)
                .unwrap_or_else(|| panic!("{context}: no relief outcome"));
            assert_eq!(answer.relief_acknowledged, 1, "{context}");
            if release {
                let read = read.unwrap().unwrap();
                assert!(read.is_charged_or_pinned(), "{context}");
                let mut got = Vec::new();
                read.append_rows(&mut got).unwrap();
                assert_eq!(got, expected, "{context}");
                assert_eq!(answer.outcome, AdmissionOutcome::FallbackSucceeded);
                assert_eq!(hoard.reserved(), 0);
            } else {
                assert!(
                    matches!(read, Err(Error::MemoryLimitExceeded { .. })),
                    "{context}: {read:?}"
                );
                assert_eq!(answer.outcome, AdmissionOutcome::Terminal, "{context}");
                assert_eq!(answer.cause, RefusalCause::NoRelief, "{context}");
                assert_eq!(hoard.reserved(), HOARD);
            }
            drop(hoard);
            drop(competitor);
            queue.clear();
            drop(source_local);
            drop(source);
            drop(spool);
            assert_eq!(manager.used_bytes(), 0, "{context}");
            assert_eq!(ctx.spill_manager().active_file_count(), 0, "{context}");
        }
    }
}
