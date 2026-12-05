//! Synchronous single-thread and `std::thread::scope` morsel-driven pipeline scheduler,
//! plus lazy streaming iteration (`PipelineBatchIter`).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::Result;
use crate::exec::batch::ExecBatch;
use crate::exec::pipeline::{BoxedOp, BoxedSink, BoxedSource, ExecContext, LocalStateBox};

/// A single executable push pipeline (`source -> ops[0] -> ... -> ops[k-1] -> sink`).
pub struct Pipeline {
    pub name: String,
    pub source: BoxedSource,
    pub ops: Vec<BoxedOp>,
    pub sink: BoxedSink,
}

impl Pipeline {
    pub fn new(
        name: impl Into<String>,
        source: BoxedSource,
        ops: Vec<BoxedOp>,
        sink: BoxedSink,
    ) -> Self {
        Self {
            name: name.into(),
            source,
            ops,
            sink,
        }
    }

    /// Compute the effective worker count for this pipeline under `ctx`.
    pub fn effective_workers(&self, ctx: &ExecContext<'_>) -> usize {
        let configured = ctx.worker_threads();
        if configured <= 1
            || !self.sink.supports_parallel_dyn()
            || self.ops.iter().any(|op| !op.supports_parallel_dyn())
        {
            return 1;
        }
        let src_par = self.source.max_parallelism_dyn(ctx).max(1);
        configured.min(src_par)
    }
}

/// Push `batch` recursively through `ops[op_idx..]` and into `sink_fn`.
/// Returns `Ok(false)` if any operator or sink requested early stop.
fn push_through_ops(
    batch: ExecBatch,
    ops: &[BoxedOp],
    op_locals: &mut [LocalStateBox],
    op_idx: usize,
    ctx: &ExecContext<'_>,
    sink_fn: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    if op_idx >= ops.len() {
        return sink_fn(batch);
    }
    let (head_local, tail_locals) = op_locals.split_first_mut().unwrap();
    let mut keep_going = true;
    let op_keep = ops[op_idx].process_dyn(batch, head_local, ctx, &mut |out_batch| {
        if !keep_going {
            return Ok(false);
        }
        let downstream = push_through_ops(out_batch, ops, tail_locals, op_idx + 1, ctx, sink_fn)?;
        if !downstream {
            keep_going = false;
        }
        Ok(keep_going)
    })?;
    Ok(keep_going && op_keep)
}

/// Run one worker's pull-push loop until source exhaustion, pipeline early-stop, or query cancel.
fn run_worker(
    pipeline: &Pipeline,
    ctx: &ExecContext<'_>,
    pipeline_stop: &AtomicBool,
) -> Result<LocalStateBox> {
    let mut src_local = pipeline.source.init_local_dyn(ctx)?;
    let mut op_locals: Vec<LocalStateBox> = Vec::with_capacity(pipeline.ops.len());
    for op in &pipeline.ops {
        op_locals.push(op.init_local_dyn(ctx)?);
    }
    let mut sink_local = pipeline.sink.init_local_dyn(ctx)?;

    while !pipeline_stop.load(Ordering::Relaxed) && !ctx.is_cancelled() {
        let Some(batch) = pipeline.source.next_batch_dyn(&mut src_local, ctx)? else {
            break;
        };
        ctx.stats.add_batches_processed(1);
        let keep_going =
            push_through_ops(batch, &pipeline.ops, &mut op_locals, 0, ctx, &mut |out| {
                if pipeline_stop.load(Ordering::Relaxed) || ctx.is_cancelled() {
                    return Ok(false);
                }
                let out = if out
                    .weights_slice()
                    .is_some_and(|weights| weights.contains(&0))
                {
                    let nonzero = out.drop_zero_weights()?;
                    if nonzero.is_empty() {
                        return Ok(true);
                    }
                    nonzero
                } else {
                    out
                };
                pipeline.sink.consume_dyn(out, &mut sink_local, ctx)
            })?;
        if !keep_going {
            pipeline_stop.store(true, Ordering::Relaxed);
            break;
        }
    }

    Ok(sink_local)
}

/// Execute a single `Pipeline` to completion using inline single-thread execution when
/// `effective_workers == 1` or `std::thread::scope` morsel workers when `effective_workers > 1`.
pub fn execute_pipeline(pipeline: &Pipeline, ctx: &ExecContext<'_>) -> Result<()> {
    ctx.stats.inc_pipelines_executed();
    let workers = pipeline.effective_workers(ctx);
    let pipeline_stop = AtomicBool::new(false);

    if workers <= 1 {
        let sink_local = run_worker(pipeline, ctx, &pipeline_stop)?;
        pipeline.sink.combine_dyn(sink_local, ctx)?;
        pipeline.sink.finalize_dyn(ctx)?;
        return Ok(());
    }

    let results: Vec<Result<LocalStateBox>> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            handles.push(scope.spawn(|| {
                let res = run_worker(pipeline, ctx, &pipeline_stop);
                if res.is_err() {
                    pipeline_stop.store(true, Ordering::Relaxed);
                }
                res
            }));
        }
        handles
            .into_iter()
            .map(|h| h.join().expect("pipeline worker thread panicked"))
            .collect()
    });

    // Propagate the first worker error deterministically before combining.
    let mut locals = Vec::with_capacity(workers);
    for res in results {
        locals.push(res?);
    }
    for local in locals {
        pipeline.sink.combine_dyn(local, ctx)?;
    }
    pipeline.sink.finalize_dyn(ctx)?;
    Ok(())
}

/// Execute a topologically ordered list of dependent pipelines sequentially.
pub fn execute_pipelines(pipelines: &[Pipeline], ctx: &ExecContext<'_>) -> Result<()> {
    for p in pipelines {
        if ctx.is_cancelled() {
            break;
        }
        execute_pipeline(p, ctx)?;
    }
    Ok(())
}

/// Lazy single-threaded pull iterator over a streaming pipeline (`source -> ops*`),
/// backing `SqlSession::execute_stream` without materializing full result sets.
pub struct PipelineBatchIter {
    source: BoxedSource,
    ops: Vec<BoxedOp>,
    src_local: Option<LocalStateBox>,
    op_locals: Vec<LocalStateBox>,
    buffered: VecDeque<ExecBatch>,
    initialized: bool,
    done: bool,
}

impl PipelineBatchIter {
    pub fn new(source: BoxedSource, ops: Vec<BoxedOp>) -> Self {
        Self {
            source,
            ops,
            src_local: None,
            op_locals: Vec::new(),
            buffered: VecDeque::new(),
            initialized: false,
            done: false,
        }
    }

    /// Pull the next output `ExecBatch`, lazily advancing the underlying source and operators.
    pub fn next_batch(&mut self, ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        if let Some(batch) = self.buffered.pop_front() {
            return Ok(Some(batch));
        }
        if self.done || ctx.is_cancelled() {
            self.done = true;
            return Ok(None);
        }
        if !self.initialized {
            self.initialized = true;
            ctx.stats.inc_pipelines_executed();
            self.src_local = Some(self.source.init_local_dyn(ctx)?);
            self.op_locals.clear();
            self.op_locals.reserve(self.ops.len());
            for op in &self.ops {
                self.op_locals.push(op.init_local_dyn(ctx)?);
            }
        }

        let src_local = self.src_local.as_mut().unwrap();
        loop {
            if self.done || ctx.is_cancelled() {
                self.done = true;
                return Ok(None);
            }
            let Some(batch) = self.source.next_batch_dyn(src_local, ctx)? else {
                self.done = true;
                return Ok(None);
            };
            ctx.stats.add_batches_processed(1);
            let buffered = &mut self.buffered;
            let keep_going =
                push_through_ops(batch, &self.ops, &mut self.op_locals, 0, ctx, &mut |out| {
                    if !out.is_empty() {
                        buffered.push_back(out);
                    }
                    Ok(true)
                })?;
            if !keep_going {
                self.done = true;
            }
            if let Some(out) = self.buffered.pop_front() {
                return Ok(Some(out));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Arc, Mutex};

    use arrow_array::{BooleanArray, Int64Array, StringViewArray};
    use arrow_buffer::BooleanBuffer;
    use arrow_schema::SchemaRef;

    use super::*;
    use crate::error::Error;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::exec::pipeline::spool::{CteSpoolSink, SpoolBuffer};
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

        fn consume(
            &self,
            batch: ExecBatch,
            local: &mut i64,
            _ctx: &ExecContext<'_>,
        ) -> Result<bool> {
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

    fn make_batches(
        schema: &SchemaRef,
        num_morsels: usize,
        rows_per_morsel: usize,
    ) -> Vec<ExecBatch> {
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
                Box::new(VecMorselSource::new(vec![mixed.clone(), zero.clone()])),
                vec![],
                Box::new(CteSpoolSink::new(Arc::clone(&buffer))),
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
                Box::new(VecMorselSource::new(batches.clone())),
                vec![Box::new(EvenFilterOp)],
                Box::new(SumSink {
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
        let batches = make_batches(&schema, 20, 10);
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
            "early_stop_p1",
            Box::new(VecMorselSource::new(batches.clone())),
            vec![],
            Box::new(SumSink {
                total: Arc::clone(&total1),
                finalized: Arc::clone(&fin1),
                stop_after_rows: Some(10),
                seen_rows: AtomicUsize::new(0),
            }),
        );

        let total2 = Arc::new(Mutex::new(0i64));
        let fin2 = Arc::new(AtomicBool::new(false));
        let p2 = Pipeline::new(
            "full_p2",
            Box::new(VecMorselSource::new(batches)),
            vec![],
            Box::new(SumSink {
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
        assert_eq!(*total2.lock().unwrap(), (0..200i64).sum::<i64>());
        assert_eq!(stats.snapshot().pipelines_executed, 2);
    }

    #[test]
    fn parallel_worker_error_propagates_without_calling_finalize() {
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
            Box::new(VecMorselSource::new(batches)),
            vec![Box::new(FailingOp { fail_on_value: 55 })],
            Box::new(SumSink {
                total,
                finalized: Arc::clone(&finalized),
                stop_after_rows: None,
                seen_rows: AtomicUsize::new(0),
            }),
        );
        let err = execute_pipeline(&p, &ctx).unwrap_err();
        assert!(err.to_string().contains("boom"));
        assert!(!finalized.load(Ordering::Relaxed));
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
            Box::new(VecMorselSource::new(batches)),
            vec![Box::new(EvenFilterOp)],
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
        assert_eq!(stats.snapshot().pipelines_executed, 1);
    }
}
