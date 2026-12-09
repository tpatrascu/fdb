//! Synchronous single-thread and `std::thread::scope` morsel-driven pipeline scheduler,
//! plus lazy streaming iteration (`PipelineBatchIter`).

use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::pipeline::{
    BoxedOp, BoxedSink, BoxedSource, DynPipelineSource, ExecContext, FlushStatus, LocalStateBox,
};

/// Initial input slice size for streaming pipelines containing an amplifying operator
/// (e.g., join probes) to keep buffered memory bounded on the first pull (`F-009`).
const INITIAL_AMPLIFYING_CHUNK_ROWS: usize = 16;

/// A single executable push pipeline (`source -> ops[0] -> ... -> ops[k-1] -> sink`).
pub struct Pipeline {
    name: String,
    source: BoxedSource,
    ops: Vec<BoxedOp>,
    sink: BoxedSink,
    /// When `true`, this pipeline always runs on exactly one worker so that the sink observes
    /// batches in source order (see [`Pipeline::with_serial`]).
    serial: bool,
}

impl fmt::Debug for Pipeline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pipeline")
            .field("name", &self.name)
            .field("ops_len", &self.ops.len())
            .finish()
    }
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
            serial: false,
        }
    }

    /// Force (`serial == true`) or allow (`serial == false`) single-worker execution.
    ///
    /// Serial pipelines emit rows in exactly source (morsel / `RowId`) order, which plans whose
    /// row order is semantically load-bearing require (`PipelinePlan::serial`).
    pub fn with_serial(mut self, serial: bool) -> Self {
        self.serial = serial;
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Compute the effective worker count for this pipeline under `ctx`.
    pub fn effective_workers(&self, ctx: &ExecContext<'_>) -> usize {
        if self.serial {
            return 1;
        }
        let configured = ctx.worker_threads();
        if configured <= 1
            || !self.sink.0.supports_parallel_dyn()
            || self.ops.iter().any(|op| !op.0.supports_parallel_dyn())
        {
            return 1;
        }
        let src_par = self.source.0.max_parallelism_dyn(ctx).max(1);
        configured.min(src_par)
    }
}

fn ops_require_input(ops: &[BoxedOp]) -> bool {
    ops.iter().all(|op| op.0.requires_input_dyn())
}

/// Push `batch` recursively through `ops[op_idx..]` and into `sink_fn`.
/// Returns `Ok(false)` if any operator or sink requested early stop.
pub(crate) fn push_through_ops(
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
    let Some((head_local, tail_locals)) = op_locals.split_first_mut() else {
        return Err(Error::SqlExec(
            "pipeline operator local state length mismatch".into(),
        ));
    };
    let mut keep_going = true;
    let op_keep = ops[op_idx]
        .0
        .process_dyn(batch, head_local, ctx, &mut |out_batch| {
            if !keep_going {
                return Ok(false);
            }
            let downstream =
                push_through_ops(out_batch, ops, tail_locals, op_idx + 1, ctx, sink_fn)?;
            if !downstream {
                keep_going = false;
            }
            Ok(keep_going)
        })?;
    Ok(keep_going && op_keep)
}

/// RAII guard setting `pipeline_stop` on worker error or panic unwind so sibling workers
/// terminate immediately rather than scanning to source exhaustion.
struct StopOnDrop<'a> {
    stop: &'a AtomicBool,
    armed: bool,
}

impl<'a> StopOnDrop<'a> {
    fn new(stop: &'a AtomicBool) -> Self {
        Self { stop, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.stop.store(true, Ordering::Relaxed);
        }
    }
}

fn panic_payload_message(payload: &(dyn Any + Send)) -> &str {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "unknown panic payload"
    }
}

/// Run one worker's pull-push loop until source exhaustion, pipeline early-stop, or query cancel.
/// Returns `Ok(None)` if the pipeline was already stopped or cancelled before local state init.
fn run_worker(
    pipeline: &Pipeline,
    ctx: &ExecContext<'_>,
    pipeline_stop: &AtomicBool,
) -> Result<Option<LocalStateBox>> {
    if pipeline_stop.load(Ordering::Relaxed) || ctx.is_cancelled() {
        return Ok(None);
    }
    let mut src_local = pipeline.source.0.init_local_dyn(ctx)?;
    let mut op_locals: Vec<LocalStateBox> = Vec::with_capacity(pipeline.ops.len());
    for op in &pipeline.ops {
        op_locals.push(op.0.init_local_dyn(ctx)?);
    }
    let mut sink_local = pipeline.sink.0.init_local_dyn(ctx)?;

    while !pipeline_stop.load(Ordering::Relaxed) && !ctx.is_cancelled() {
        let Some(raw_batch) = pipeline.source.0.next_batch_dyn(&mut src_local, ctx)? else {
            break;
        };
        if pipeline_stop.load(Ordering::Relaxed) || ctx.is_cancelled() {
            break;
        }
        ctx.stats.add_batches_processed(1);
        let Some(batch) = raw_batch.into_nonzero_weights()? else {
            continue;
        };
        let keep_going =
            push_through_ops(batch, &pipeline.ops, &mut op_locals, 0, ctx, &mut |out| {
                if pipeline_stop.load(Ordering::Relaxed) || ctx.is_cancelled() {
                    return Ok(false);
                }
                let Some(out) = out.into_nonzero_weights()? else {
                    return Ok(true);
                };
                let keep = pipeline.sink.0.consume_dyn(out, &mut sink_local, ctx)?;
                if !keep {
                    pipeline_stop.store(true, Ordering::Relaxed);
                }
                Ok(keep)
            })?;
        if !keep_going {
            pipeline_stop.store(true, Ordering::Relaxed);
            break;
        }
    }

    // EOF flush phase: allow operators with buffered/spilled state (e.g., Grace HashJoinProbeOp)
    // to drain incrementally into downstream operators and the sink in upstream-to-downstream order.
    for op_idx in 0..pipeline.ops.len() {
        if pipeline_stop.load(Ordering::Relaxed) || ctx.is_cancelled() {
            break;
        }
        let (head, tail) = op_locals.split_at_mut(op_idx + 1);
        let cur_local = &mut head[op_idx];
        loop {
            if pipeline_stop.load(Ordering::Relaxed) || ctx.is_cancelled() {
                break;
            }
            let mut keep_going = true;
            let status = pipeline.ops[op_idx].0.flush_next_dyn(cur_local, ctx, &mut |out| {
                if !keep_going || pipeline_stop.load(Ordering::Relaxed) || ctx.is_cancelled() {
                    return Ok(false);
                }
                let Some(out) = out.into_nonzero_weights()? else {
                    return Ok(true);
                };
                let downstream = push_through_ops(
                    out,
                    &pipeline.ops,
                    tail,
                    op_idx + 1,
                    ctx,
                    &mut |final_out| {
                        if pipeline_stop.load(Ordering::Relaxed) || ctx.is_cancelled() {
                            return Ok(false);
                        }
                        let Some(final_out) = final_out.into_nonzero_weights()? else {
                            return Ok(true);
                        };
                        let keep =
                            pipeline.sink.0.consume_dyn(final_out, &mut sink_local, ctx)?;
                        if !keep {
                            pipeline_stop.store(true, Ordering::Relaxed);
                        }
                        Ok(keep)
                    },
                )?;
                if !downstream {
                    keep_going = false;
                    pipeline_stop.store(true, Ordering::Relaxed);
                }
                Ok(keep_going)
            })?;
            match status {
                FlushStatus::More => {
                    if !keep_going {
                        pipeline_stop.store(true, Ordering::Relaxed);
                        break;
                    }
                }
                FlushStatus::Done => break,
                FlushStatus::Stopped => {
                    pipeline_stop.store(true, Ordering::Relaxed);
                    break;
                }
            }
        }
    }

    Ok(Some(sink_local))
}

/// Execute a single `Pipeline` to completion using inline single-thread execution when
/// `effective_workers == 1` or `std::thread::scope` morsel workers when `effective_workers > 1`.
///
/// Query-wide cancellation (`ctx.is_cancelled()`) aborts the pipeline with `Err(Error::Cancelled)`
/// without calling `combine` or `finalize`, whereas pipeline-local early stop (`Ok(false)` from an
/// operator or sink) cleanly combines and finalizes the pipeline.
pub fn execute_pipeline(pipeline: &Pipeline, ctx: &ExecContext<'_>) -> Result<()> {
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    ctx.stats.inc_pipelines_executed();
    let needs_input = ops_require_input(&pipeline.ops);
    let workers = if needs_input {
        pipeline.effective_workers(ctx)
    } else {
        1
    };
    let pipeline_stop = AtomicBool::new(false);

    if workers <= 1 {
        let sink_local = if needs_input {
            run_worker(pipeline, ctx, &pipeline_stop)?
        } else {
            Some(pipeline.sink.0.init_local_dyn(ctx)?)
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if let Some(local) = sink_local {
            pipeline.sink.0.combine_dyn(local, ctx)?;
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        pipeline.sink.0.finalize_dyn(ctx)?;
        return Ok(());
    }

    // Spawn up to `workers - 1` helper threads (degrading gracefully if OS thread spawn fails)
    // and execute worker 0 inline on the calling thread.
    type WorkerOutcome = Result<Option<LocalStateBox>>;
    type PanicPayload = Box<dyn Any + Send>;
    let (results, panicked): (Vec<WorkerOutcome>, Option<PanicPayload>) =
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(workers - 1);
            for idx in 1..workers {
                let builder = std::thread::Builder::new().name(format!("fdb-pipe-{idx}"));
                match builder.spawn_scoped(scope, || {
                    let mut guard = StopOnDrop::new(&pipeline_stop);
                    let res = run_worker(pipeline, ctx, &pipeline_stop);
                    if res.is_ok() {
                        guard.disarm();
                    }
                    res
                }) {
                    Ok(handle) => handles.push(handle),
                    Err(_) => break,
                }
            }

            let inline_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut guard = StopOnDrop::new(&pipeline_stop);
                let res = run_worker(pipeline, ctx, &pipeline_stop);
                if res.is_ok() {
                    guard.disarm();
                }
                res
            }));

            let mut panicked: Option<Box<dyn Any + Send>> = None;
            let mut all_results = Vec::with_capacity(handles.len() + 1);
            match inline_res {
                Ok(res) => all_results.push(res),
                Err(payload) => {
                    pipeline_stop.store(true, Ordering::Relaxed);
                    panicked = Some(payload);
                }
            }

            for handle in handles {
                match handle.join() {
                    Ok(res) => all_results.push(res),
                    Err(payload) => {
                        pipeline_stop.store(true, Ordering::Relaxed);
                        if panicked.is_none() {
                            panicked = Some(payload);
                        }
                    }
                }
            }

            (all_results, panicked)
        });

    if let Some(payload) = panicked {
        let msg = panic_payload_message(payload.as_ref());
        panic!("pipeline '{}' worker thread panicked: {msg}", pipeline.name);
    }

    // Propagate the first worker error deterministically (worker 0, then 1..workers)
    // before combining.
    let mut locals = Vec::with_capacity(results.len());
    for res in results {
        if let Some(local) = res? {
            locals.push(local);
        }
    }
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    for local in locals {
        pipeline.sink.0.combine_dyn(local, ctx)?;
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
    }
    pipeline.sink.0.finalize_dyn(ctx)?;
    Ok(())
}

/// Execute a topologically ordered list of dependent pipelines sequentially.
/// Aborts immediately with `Err(Error::Cancelled)` if `ctx` is cancelled.
pub fn execute_pipelines(pipelines: &[Pipeline], ctx: &ExecContext<'_>) -> Result<()> {
    for p in pipelines {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        execute_pipeline(p, ctx)?;
    }
    Ok(())
}

/// Shared pull-based execution state for stepping a streaming `source -> ops*` stage.
///
/// Used by both [`PipelineBatchIter`] (final streaming stage) and `StageAsSource`
/// (branches inside `ConcatSource`), providing atomic init, poison-on-error semantics,
/// zero-weight row elimination, cancellation checks, and adaptive input sub-slicing
/// for amplifying operators.
pub(crate) struct StageStepperState {
    src_local: Option<LocalStateBox>,
    op_locals: Vec<LocalStateBox>,
    buffered: VecDeque<ExecBatch>,
    pending_input: Option<(ExecBatch, usize)>,
    input_chunk_rows: usize,
    /// When `Some(idx)`, the source has reached EOF and operators `idx..ops.len()` are being
    /// flushed incrementally via `VectorizedOp::flush_next`.
    flush_op_idx: Option<usize>,
    initialized: bool,
    done: bool,
}

impl StageStepperState {
    pub(crate) fn new() -> Self {
        Self {
            src_local: None,
            op_locals: Vec::new(),
            buffered: VecDeque::new(),
            pending_input: None,
            input_chunk_rows: usize::MAX,
            flush_op_idx: None,
            initialized: false,
            done: false,
        }
    }

    pub(crate) fn init_eager(
        source: &dyn DynPipelineSource,
        ops: &[BoxedOp],
        ctx: &ExecContext<'_>,
    ) -> Result<Self> {
        if !ops_require_input(ops) {
            return Ok(Self {
                done: true,
                ..Self::new()
            });
        }
        let (src_local, op_locals) = Self::init_locals(source, ops, ctx)?;
        let input_chunk_rows = if ops.iter().any(|op| op.0.can_amplify_dyn()) {
            INITIAL_AMPLIFYING_CHUNK_ROWS
        } else {
            usize::MAX
        };
        Ok(Self {
            src_local: Some(src_local),
            op_locals,
            buffered: VecDeque::new(),
            pending_input: None,
            input_chunk_rows,
            flush_op_idx: None,
            initialized: true,
            done: false,
        })
    }

    fn init_locals(
        source: &dyn DynPipelineSource,
        ops: &[BoxedOp],
        ctx: &ExecContext<'_>,
    ) -> Result<(LocalStateBox, Vec<LocalStateBox>)> {
        let src_local = source.init_local_dyn(ctx)?;
        let mut op_locals = Vec::with_capacity(ops.len());
        for op in ops {
            op_locals.push(op.0.init_local_dyn(ctx)?);
        }
        Ok((src_local, op_locals))
    }

    fn fail_or_cancel(&mut self) {
        self.buffered.clear();
        self.pending_input = None;
        self.flush_op_idx = None;
        self.done = true;
    }

    /// Batches this stage is holding between polls — the adapter's internal buffering depth.
    ///
    /// Adaptive sub-slicing (`input_chunk_rows`) is what keeps this bounded when an operator
    /// amplifies its input; tests assert the bound through here.
    #[cfg(test)]
    pub(crate) fn buffered_len(&self) -> usize {
        self.buffered.len()
    }

    pub(crate) fn next_batch(
        &mut self,
        source: &dyn DynPipelineSource,
        ops: &[BoxedOp],
        ctx: &ExecContext<'_>,
        count_batches: bool,
    ) -> Result<Option<ExecBatch>> {
        if ctx.is_cancelled() {
            self.fail_or_cancel();
            return Ok(None);
        }
        if let Some(batch) = self.buffered.pop_front() {
            return Ok(Some(batch));
        }
        if self.done {
            return Ok(None);
        }
        if !self.initialized {
            // `pipelines_executed` is counted by whoever opens the stage (`execute_pipeline`
            // for scheduled pipelines, `open_pipeline_plan_stream` for the streaming final
            // stage), not lazily here: counting on first poll would make a stream that is
            // opened and dropped unpolled report one pipeline fewer than the identical
            // materialized execution of the same plan.
            match Self::init_eager(source, ops, ctx) {
                Ok(state) => *self = state,
                Err(e) => {
                    self.fail_or_cancel();
                    return Err(e);
                }
            }
            if self.done {
                return Ok(None);
            }
        }

        let Some(src_local) = self.src_local.as_mut() else {
            self.fail_or_cancel();
            return Err(Error::SqlExec(
                "pipeline source local state not initialized".into(),
            ));
        };

        loop {
            if ctx.is_cancelled() {
                self.fail_or_cancel();
                return Ok(None);
            }
            if self.done {
                return Ok(None);
            }

            // EOF flush phase: step operators `flush_op_idx..ops.len()` one flush unit at a time.
            if let Some(op_idx) = self.flush_op_idx {
                if op_idx >= ops.len() {
                    self.flush_op_idx = None;
                    self.done = true;
                    return Ok(None);
                }
                let (head, tail) = self.op_locals.split_at_mut(op_idx + 1);
                let cur_local = &mut head[op_idx];
                let buffered = &mut self.buffered;
                let mut keep_going = true;
                let flush_res = ops[op_idx].0.flush_next_dyn(cur_local, ctx, &mut |out| {
                    if !keep_going || ctx.is_cancelled() {
                        return Ok(false);
                    }
                    let Some(out) = out.into_nonzero_weights()? else {
                        return Ok(true);
                    };
                    let downstream =
                        push_through_ops(out, ops, tail, op_idx + 1, ctx, &mut |final_out| {
                            if ctx.is_cancelled() {
                                return Ok(false);
                            }
                            let Some(final_out) = final_out.into_nonzero_weights()? else {
                                return Ok(true);
                            };
                            buffered.push_back(final_out);
                            Ok(true)
                        })?;
                    if !downstream {
                        keep_going = false;
                    }
                    Ok(keep_going)
                });
                let status = match flush_res {
                    Ok(st) => st,
                    Err(e) => {
                        self.fail_or_cancel();
                        return Err(e);
                    }
                };
                if ctx.is_cancelled() {
                    self.fail_or_cancel();
                    return Ok(None);
                }
                match status {
                    FlushStatus::More => {
                        if !keep_going {
                            self.flush_op_idx = None;
                            self.done = true;
                        }
                    }
                    FlushStatus::Done => {
                        self.flush_op_idx = Some(op_idx + 1);
                    }
                    FlushStatus::Stopped => {
                        self.flush_op_idx = None;
                        self.done = true;
                    }
                }
                if let Some(out) = self.buffered.pop_front() {
                    return Ok(Some(out));
                }
                continue;
            }

            let chunk = if let Some((pending_batch, offset)) = self.pending_input.take() {
                let remaining = pending_batch.num_rows() - offset;
                let take = remaining.min(self.input_chunk_rows.max(1));
                if offset == 0 && take == pending_batch.num_rows() {
                    pending_batch
                } else {
                    let slice = pending_batch.slice(offset, take);
                    if offset + take < pending_batch.num_rows() {
                        self.pending_input = Some((pending_batch, offset + take));
                    }
                    slice
                }
            } else {
                let pulled = match source.next_batch_dyn(src_local, ctx) {
                    Ok(opt) => opt,
                    Err(e) => {
                        self.fail_or_cancel();
                        return Err(e);
                    }
                };
                let Some(raw_batch) = pulled else {
                    if ops.is_empty() {
                        self.done = true;
                        return Ok(None);
                    }
                    self.flush_op_idx = Some(0);
                    continue;
                };
                if ctx.is_cancelled() {
                    self.fail_or_cancel();
                    return Ok(None);
                }
                if count_batches {
                    ctx.stats.add_batches_processed(1);
                }
                let Some(batch) = (match raw_batch.into_nonzero_weights() {
                    Ok(opt) => opt,
                    Err(e) => {
                        self.fail_or_cancel();
                        return Err(e);
                    }
                }) else {
                    continue;
                };
                let total = batch.num_rows();
                if self.input_chunk_rows < total {
                    let take = self.input_chunk_rows.max(1);
                    let slice = batch.slice(0, take);
                    self.pending_input = Some((batch, take));
                    slice
                } else {
                    batch
                }
            };

            let chunk_rows = chunk.num_rows();
            let mut emitted_batches = 0usize;
            let mut emitted_rows = 0usize;
            let buffered = &mut self.buffered;
            let push_res = push_through_ops(chunk, ops, &mut self.op_locals, 0, ctx, &mut |out| {
                if ctx.is_cancelled() {
                    return Ok(false);
                }
                let Some(out) = out.into_nonzero_weights()? else {
                    return Ok(true);
                };
                emitted_batches += 1;
                emitted_rows += out.num_rows();
                buffered.push_back(out);
                Ok(true)
            });
            let keep_going = match push_res {
                Ok(keep) => keep,
                Err(e) => {
                    self.fail_or_cancel();
                    return Err(e);
                }
            };
            if ctx.is_cancelled() {
                self.fail_or_cancel();
                return Ok(None);
            }
            if !keep_going {
                self.done = true;
                self.pending_input = None;
            }

            let target_batch = ctx.target_batch_size();
            if emitted_batches > 2 || emitted_rows > target_batch.saturating_mul(2) {
                let scaled = chunk_rows
                    .saturating_mul(target_batch)
                    .checked_div(emitted_rows.max(1))
                    .unwrap_or(1)
                    .max(1);
                self.input_chunk_rows = scaled.min(chunk_rows.max(1));
            } else if self.input_chunk_rows < target_batch
                && emitted_batches <= 1
                && emitted_rows < target_batch
            {
                self.input_chunk_rows = self.input_chunk_rows.saturating_mul(2).min(target_batch);
            }

            if let Some(out) = self.buffered.pop_front() {
                return Ok(Some(out));
            }
        }
    }
}

/// Lazy single-threaded pull iterator over a streaming pipeline (`source -> ops*`),
/// backing `SqlSession::execute_stream` without materializing full result sets.
pub struct PipelineBatchIter {
    source: BoxedSource,
    ops: Vec<BoxedOp>,
    state: StageStepperState,
}

impl PipelineBatchIter {
    pub fn new(source: BoxedSource, ops: Vec<BoxedOp>) -> Self {
        Self {
            source,
            ops,
            state: StageStepperState::new(),
        }
    }

    /// Pull the next output `ExecBatch`, lazily advancing the underlying source and operators.
    pub fn next_batch(&mut self, ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        self.state
            .next_batch(self.source.0.as_ref(), &self.ops, ctx, true)
    }

    #[cfg(test)]
    pub(crate) fn buffered_len(&self) -> usize {
        self.state.buffered_len()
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
                        arg: None,
                        distinct: false,
                        output_type: DataType::Int64,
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
                        arg: None,
                        distinct: false,
                        output_type: DataType::Int64,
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

            fn next_batch(
                &self,
                _local: &mut (),
                _ctx: &ExecContext<'_>,
            ) -> Result<Option<ExecBatch>> {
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

        // Cancel while 1 buffered batch remains -> must discard buffered and return Ok(None).
        ctx.cancel();
        assert!(iter.next_batch(&ctx).unwrap().is_none());
        assert_eq!(iter.buffered_len(), 0);

        // 2. Pre-cancelled PipelineBatchIter returns Ok(None) with 0 pipelines_executed.
        let pre_stats = AtomicExecutionStats::default();
        let pre_cancel = AtomicBool::new(true);
        let pre_ctx = ExecContext::for_test(&[], &cfg, &pre_stats, &pre_cancel);
        let mut pre_iter = PipelineBatchIter::new(
            BoxedSource::new(VecMorselSource::new(make_batches(&schema, 2, 2))),
            vec![],
        );
        assert!(pre_iter.next_batch(&pre_ctx).unwrap().is_none());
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
    fn zero_weight_stripping_precedes_limit_and_works_in_pipeline_batch_iter_and_skips_empty_batches()
     {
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
        let all_zero =
            ExecBatch::with_weights(rb, Int64Array::from(vec![0i64; rows.len()])).unwrap();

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
            fn consume(
                &self,
                batch: ExecBatch,
                _l: &mut (),
                _ctx: &ExecContext<'_>,
            ) -> Result<bool> {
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
                    *waited = true;
                    self.barrier.wait();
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
            fn next_batch(
                &self,
                id: &mut usize,
                _ctx: &ExecContext<'_>,
            ) -> Result<Option<ExecBatch>> {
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
    }

    impl VectorizedOp for BufferingFlushOp {
        type LocalState = VecDeque<ExecBatch>;

        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
            Ok(VecDeque::new())
        }

        fn supports_parallel(&self) -> bool {
            false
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
            local.push_back(ExecBatch::new(rb));
            Ok(true)
        }

        fn flush_next(
            &self,
            local: &mut Self::LocalState,
            _ctx: &ExecContext<'_>,
            emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
        ) -> Result<FlushStatus> {
            let Some(next) = local.pop_front() else {
                return Ok(FlushStatus::Done);
            };
            if !emit(next)? {
                local.clear();
                return Ok(FlushStatus::Stopped);
            }
            Ok(if local.is_empty() {
                FlushStatus::Done
            } else {
                FlushStatus::More
            })
        }
    }

    #[test]
    fn chained_eof_flush_ops_work_in_both_push_pipeline_and_batch_iter_with_early_stop() {
        let schema = arrow_schema_from_types(&[("v", crate::types::DataType::Int64, false)]);
        let b1 = ExecBatch::new(
            rows_to_record_batch(&schema, &[vec![crate::types::Value::Int64(1)], vec![crate::types::Value::Int64(2)]]).unwrap(),
        );
        let b2 = ExecBatch::new(
            rows_to_record_batch(&schema, &[vec![crate::types::Value::Int64(3)], vec![crate::types::Value::Int64(4)]]).unwrap(),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. Push pipeline with TWO chained buffering flush ops (+10 then +100).
        let out_buf = Arc::new(crate::exec::pipeline::spool::ResultBuffer::new());
        let p = Pipeline::new(
            "chained_flush",
            BoxedSource::new(VecMorselSource::new(vec![b1.clone(), b2.clone()])),
            vec![
                BoxedOp::new(BufferingFlushOp { tag_offset: 10 }),
                BoxedOp::new(BufferingFlushOp { tag_offset: 100 }),
            ],
            BoxedSink::new(crate::exec::pipeline::spool::ResultSink::new(Arc::clone(
                &out_buf,
            ))),
        );
        execute_pipeline(&p, &ctx).unwrap();
        let mut got_push = Vec::new();
        for b in out_buf.take_batches() {
            let col = b.batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            got_push.extend(col.values().iter().copied());
        }
        assert_eq!(got_push, vec![111, 112, 113, 114]);

        // 2. Lazy pull iterator with TWO chained flush ops + LIMIT 3 early stop.
        let mut iter = PipelineBatchIter::new(
            BoxedSource::new(VecMorselSource::new(vec![b1, b2])),
            vec![
                BoxedOp::new(BufferingFlushOp { tag_offset: 10 }),
                BoxedOp::new(BufferingFlushOp { tag_offset: 100 }),
                BoxedOp::new(crate::exec::pipeline::spool::LimitOffsetOp::new(Some(3), 0)),
            ],
        );
        let mut got_pull = Vec::new();
        while let Some(b) = iter.next_batch(&ctx).unwrap() {
            let col = b.batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            got_pull.extend(col.values().iter().copied());
        }
        assert_eq!(got_pull, vec![111, 112, 113]);
    }
}
