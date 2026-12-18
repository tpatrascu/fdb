//! Synchronous single-thread and pooled multi-thread morsel-driven pipeline scheduler,
//! plus lazy streaming iteration (`PipelineBatchIter`).

use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::error::{Error, Result};
use crate::exec::batch::{BatchRowSizer, ExecBatch, PrepareStage, StagedBatch};
use crate::exec::pipeline::join::HashJoinState;
use crate::exec::pipeline::{
    BoxedOp, BoxedSink, BoxedSource, DynPipelineSource, ExecContext, FlushStatus, LocalStateBox,
};
use crate::exec::pipeline::{pressure, spool::SequentialSpillRuns};
use crate::exec::spill::memory::{MemoryPressure, MemoryReservation};
use crate::exec::spill::run_file::RunFileReader;
use std::sync::Arc;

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

#[derive(Clone, Copy)]
enum StopPosition {
    Operator(usize),
    Terminal,
}

impl StopPosition {
    fn first_flush_op(self, num_ops: usize) -> usize {
        match self {
            Self::Operator(idx) => idx + 1,
            Self::Terminal => num_ops,
        }
    }
}

#[derive(Default)]
struct PipelineStop {
    /// All initialized workers must drain locals downstream of the furthest stop.
    first_flush_op: AtomicUsize,
    /// Sink stop, worker error, or panic prevents any further flushing.
    aborted: AtomicBool,
}

impl PipelineStop {
    fn record(&self, stop: StopPosition) {
        match stop {
            StopPosition::Operator(idx) => {
                self.first_flush_op.fetch_max(idx + 1, Ordering::Relaxed);
            }
            StopPosition::Terminal => self.abort(),
        }
    }

    fn abort(&self) {
        self.aborted.store(true, Ordering::Relaxed);
    }

    fn stop_before(&self, op_idx: usize) -> Option<StopPosition> {
        if self.aborted.load(Ordering::Relaxed) {
            return Some(StopPosition::Terminal);
        }
        let first = self.first_flush_op.load(Ordering::Relaxed);
        (op_idx < first).then(|| StopPosition::Operator(first - 1))
    }
}

fn stop_before(
    op_idx: usize,
    ctx: &ExecContext<'_>,
    pipeline_stop: Option<&PipelineStop>,
) -> Option<StopPosition> {
    if ctx.is_cancelled() {
        return Some(StopPosition::Terminal);
    }
    pipeline_stop.and_then(|stop| stop.stop_before(op_idx))
}

/// Push one batch through the remaining operators. A downstream stop takes priority
/// over the current operator returning `false` in response to its rejected emission.
fn push_through_ops(
    batch: ExecBatch,
    ops: &[BoxedOp],
    op_locals: &mut [LocalStateBox],
    op_idx: usize,
    ctx: &ExecContext<'_>,
    pipeline_stop: Option<&PipelineStop>,
    sink_fn: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<Option<StopPosition>> {
    if let Some(stop) = stop_before(op_idx, ctx, pipeline_stop) {
        return Ok(Some(stop));
    }
    if op_idx >= ops.len() {
        return Ok((!sink_fn(batch)?).then_some(StopPosition::Terminal));
    }
    let Some((head_local, tail_locals)) = op_locals.split_first_mut() else {
        return Err(Error::SqlExec(
            "pipeline operator local state length mismatch".into(),
        ));
    };
    let mut downstream_stop = None;
    let op_keep = ops[op_idx]
        .0
        .process_dyn(batch, head_local, ctx, &mut |out_batch| {
            if downstream_stop.is_some() {
                return Ok(false);
            }
            downstream_stop = push_through_ops(
                out_batch,
                ops,
                tail_locals,
                op_idx + 1,
                ctx,
                pipeline_stop,
                sink_fn,
            )?;
            Ok(downstream_stop.is_none())
        })?;
    Ok(downstream_stop.or((!op_keep).then_some(StopPosition::Operator(op_idx))))
}

enum FlushStep {
    More,
    Done,
    Stopped(StopPosition),
}

fn flush_op(
    ops: &[BoxedOp],
    op_locals: &mut [LocalStateBox],
    op_idx: usize,
    ctx: &ExecContext<'_>,
    pipeline_stop: Option<&PipelineStop>,
    sink_fn: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<FlushStep> {
    if let Some(stop) = stop_before(op_idx, ctx, pipeline_stop) {
        return Ok(FlushStep::Stopped(stop));
    }
    let (head, tail) = op_locals.split_at_mut(op_idx + 1);
    let mut downstream_stop = None;
    let status = ops[op_idx]
        .0
        .flush_next_dyn(&mut head[op_idx], ctx, &mut |out| {
            downstream_stop = downstream_stop.or_else(|| stop_before(op_idx, ctx, pipeline_stop));
            if downstream_stop.is_some() {
                return Ok(false);
            }
            let Some(out) = out.into_nonzero_weights()? else {
                return Ok(true);
            };
            downstream_stop =
                push_through_ops(out, ops, tail, op_idx + 1, ctx, pipeline_stop, sink_fn)?;
            Ok(downstream_stop.is_none())
        })?;
    // The emit callback knows where the stop originated, regardless of the flusher's status.
    Ok(match (downstream_stop, status) {
        (Some(stop), _) => FlushStep::Stopped(stop),
        (None, FlushStatus::More) => FlushStep::More,
        (None, FlushStatus::Done) => FlushStep::Done,
        (None, FlushStatus::Stopped) => FlushStep::Stopped(StopPosition::Terminal),
    })
}

/// Abort sibling workers when a worker fails or panics.
struct StopOnDrop<'a> {
    stop: &'a PipelineStop,
    armed: bool,
}

impl<'a> StopOnDrop<'a> {
    fn new(stop: &'a PipelineStop) -> Self {
        Self { stop, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.stop.abort();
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

/// No worker may fill the query budget until every sink has funded its
/// minimum drain workspace. Each planned worker owns one ticket. Dropping
/// unstarted tickets also counts down on spawn failure, cancellation or panic.
struct StartupTicket<'a>(&'a (std::sync::Mutex<usize>, std::sync::Condvar));

impl StartupTicket<'_> {
    fn ready(self) {
        let (remaining, ready) = self.0;
        drop(self);
        drop(
            ready
                .wait_while(remaining.lock().unwrap(), |n| *n != 0)
                .unwrap(),
        );
    }
}

impl Drop for StartupTicket<'_> {
    fn drop(&mut self) {
        let (remaining, ready) = self.0;
        let mut count = remaining.lock().unwrap();
        *count -= 1;
        if *count == 0 {
            ready.notify_all();
        }
    }
}

/// Run one worker's pull-push loop until source exhaustion, pipeline early-stop, or query cancel.
/// Returns `Ok(None)` if the pipeline was already stopped or cancelled before local state init.
fn run_worker(
    pipeline: &Pipeline,
    ctx: &ExecContext<'_>,
    pipeline_stop: &PipelineStop,
    startup: Option<(usize, StartupTicket<'_>)>,
) -> Result<Option<LocalStateBox>> {
    let shared_stop = Some(pipeline_stop);
    if stop_before(0, ctx, shared_stop).is_some() {
        return Ok(None);
    }
    let mut src_local = pipeline.source.0.init_local_dyn(ctx)?;
    let mut op_locals: Vec<LocalStateBox> = Vec::with_capacity(pipeline.ops.len());
    for op in &pipeline.ops {
        op_locals.push(op.0.init_local_dyn(ctx)?);
    }
    let worker = startup
        .as_ref()
        .map(|(index, _)| ctx.relief_registry().register(*index));
    let sink_local = std::cell::RefCell::new(pipeline.sink.0.init_local_dyn(ctx)?);
    if let Some((_, ticket)) = startup {
        ticket.ready();
    }
    let publish = |local: &LocalStateBox| {
        if let Some(worker) = &worker {
            worker.publish(pipeline.sink.0.relievable_bytes_dyn(local));
        }
    };
    publish(&sink_local.borrow());
    let mut consume = |out: ExecBatch| {
        let Some(out) = out.into_nonzero_weights()? else {
            return Ok(true);
        };
        let mut local = sink_local.borrow_mut();
        let keep = pipeline.sink.0.consume_dyn(out, &mut local, ctx)?;
        publish(&local);
        drop(local);
        if let Some(worker) = &worker {
            worker.acknowledge(ctx)?;
        }
        if !keep {
            pipeline_stop.abort();
        }
        Ok(keep)
    };
    // Operators refused memory on this worker may ask the sink to spill its local state.
    // The sink is never mid-`consume` when an operator runs, so the borrow is free; a relief
    // requested from inside `consume` finds it busy and releases nothing.
    let relief = || match sink_local.try_borrow_mut() {
        Ok(mut local) => {
            let released = pipeline.sink.0.relieve_pressure_dyn(&mut local, ctx)?;
            publish(&local);
            Ok(released)
        }
        Err(_) => Ok(0),
    };
    pressure::with_worker(worker.as_ref(), || {
        pressure::with_relief(&relief, || {
            drive_worker(
                pipeline,
                ctx,
                pipeline_stop,
                &mut src_local,
                &mut op_locals,
                &mut consume,
                worker.as_ref(),
            )
        })
    })?;
    Ok(Some(sink_local.into_inner()))
}

fn drive_worker(
    pipeline: &Pipeline,
    ctx: &ExecContext<'_>,
    pipeline_stop: &PipelineStop,
    src_local: &mut LocalStateBox,
    op_locals: &mut [LocalStateBox],
    consume: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    worker: Option<&pressure::Worker<'_>>,
) -> Result<()> {
    let shared_stop = Some(pipeline_stop);

    while stop_before(0, ctx, shared_stop).is_none() {
        if let Some(worker) = worker {
            worker.acknowledge(ctx)?;
        }
        let Some(raw_batch) = pipeline.source.0.next_batch_dyn(src_local, ctx)? else {
            break;
        };
        if stop_before(0, ctx, shared_stop).is_some() {
            break;
        }
        ctx.stats.add_batches_processed(1);
        let Some(batch) = raw_batch.into_nonzero_weights()? else {
            continue;
        };
        if let Some(stop) = push_through_ops(
            batch,
            &pipeline.ops,
            op_locals,
            0,
            ctx,
            shared_stop,
            consume,
        )? {
            pipeline_stop.record(stop);
            break;
        }
    }

    // Drain in upstream-to-downstream order, starting after any stopped operator.
    let mut op_idx = pipeline_stop.first_flush_op.load(Ordering::Relaxed);
    while op_idx < pipeline.ops.len() {
        if let Some(worker) = worker {
            worker.acknowledge(ctx)?;
        }
        match flush_op(&pipeline.ops, op_locals, op_idx, ctx, shared_stop, consume)? {
            FlushStep::More => {}
            FlushStep::Done => op_idx += 1,
            FlushStep::Stopped(stop) => {
                pipeline_stop.record(stop);
                op_idx = stop.first_flush_op(pipeline.ops.len());
            }
        }
    }
    if let Some(worker) = worker {
        worker.acknowledge(ctx)?;
    }
    Ok(())
}

/// Execute a single `Pipeline` to completion using inline single-thread execution when
/// `effective_workers == 1` or morsel workers from the context's `ExecThreadPool` otherwise.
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
    let pipeline_stop = PipelineStop::default();

    if workers <= 1 {
        let sink_local = if needs_input {
            run_worker(pipeline, ctx, &pipeline_stop, None)?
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

    // Worker 0 runs inline on this thread. The pool runs as many of the others as it has threads
    // for, and drops the startup tickets of the rest before worker 0 starts.
    let startup = (std::sync::Mutex::new(workers), std::sync::Condvar::new());
    let run = |(idx, ticket): (usize, StartupTicket<'_>)| {
        crate::exec::spill::workspace::set_trace_worker(idx as u32);
        // Stays armed on an error or an unwind.
        let mut guard = StopOnDrop::new(&pipeline_stop);
        let res = run_worker(pipeline, ctx, &pipeline_stop, Some((idx, ticket)));
        if res.is_ok() {
            guard.disarm();
        }
        res
    };
    let run = &run;
    let mut tickets = (0..workers)
        .map(|idx| (idx, StartupTicket(&startup)))
        .collect::<Vec<_>>()
        .into_iter();
    let inline_ticket = tickets.next().expect("a parallel stage has workers");
    #[cfg(test)]
    let profiles = crate::exec::profile::HelperProfiles::capture();
    #[cfg(test)]
    let run_helper = |ticket| profiles.run(|| run(ticket));
    #[cfg(not(test))]
    let run_helper = run;
    let run_helper = &run_helper;
    let (inline, helpers) = ctx
        .exec_pool()
        .scope(tickets.map(|ticket| move || run_helper(ticket)), || {
            run(inline_ticket)
        });
    #[cfg(test)]
    profiles.finish();
    let mut results = Vec::with_capacity(helpers.len() + 1);
    let mut panicked = None;
    for outcome in std::iter::once(inline).chain(helpers) {
        match outcome {
            Ok(res) => results.push(res),
            Err(payload) => {
                panicked.get_or_insert(payload);
            }
        }
    }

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

enum StageResources<'a> {
    Borrowed {
        source: &'a dyn DynPipelineSource,
        ops: &'a [BoxedOp],
    },
    Owned {
        source: &'a mut Option<BoxedSource>,
        ops: &'a mut VecDeque<BoxedOp>,
    },
}

impl StageResources<'_> {
    fn source(&self) -> Result<&dyn DynPipelineSource> {
        match self {
            Self::Borrowed { source, .. } => Ok(*source),
            Self::Owned { source, .. } => source
                .as_ref()
                .map(|source| source.0.as_ref())
                .ok_or_else(|| Error::SqlExec("pipeline source already released".into())),
        }
    }

    fn remaining_ops(&self, first: usize) -> &[BoxedOp] {
        match self {
            Self::Borrowed { ops, .. } => &ops[first..],
            Self::Owned { ops, .. } => {
                // The deque starts with a contiguous vector and only loses elements
                // from the front.
                let (remaining, wrapped) = ops.as_slices();
                debug_assert!(wrapped.is_empty());
                remaining
            }
        }
    }

    fn release_source(&mut self) {
        if let Self::Owned { source, .. } = self {
            **source = None;
        }
    }

    fn release_prefix(&mut self, count: usize) {
        if let Self::Owned { ops, .. } = self {
            ops.drain(..count);
        }
    }

    fn release_all(&mut self) {
        self.release_source();
        if let Self::Owned { ops, .. } = self {
            ops.clear();
        }
    }
}

/// FIFO of outputs a stage produced but has not yet returned (`F-010`).
///
/// Each queued batch keeps an exact reservation. Once the RAM part reaches its byte cap,
/// later outputs of the same step go to ephemeral spill runs, which are replayed in order
/// after the RAM part drains. New input is only pulled once the whole queue is empty.
#[derive(Default)]
struct StageOutputQueue {
    buffered: VecDeque<StagedBatch>,
    buffered_bytes: usize,
    /// Overflow runs and their protected write workspace, funded before any output beyond the
    /// head is retained.
    overflow: SequentialSpillRuns,
    /// Whether outputs currently go to `overflow`.
    overflowing: bool,
    overflow_readers: VecDeque<(Arc<RunFileReader>, usize)>,
    template: Option<MemoryReservation>,
    grant: Option<QueueGrant>,
}

/// The join whose handoff funds a stage's queue, and the overflow workspace set aside in it for
/// each worker. Planned before the join publishes its table, so the queue never has to find
/// memory once probing has started.
#[derive(Clone)]
pub(super) struct QueueGrant {
    pub(super) join: Arc<HashJoinState>,
    pub(super) overflow_bytes: usize,
}

/// Run `f` with the join's handoff lent to the queue's own admissions.
fn with_grant<T>(grant: &Option<QueueGrant>, f: impl FnOnce() -> T) -> T {
    match grant {
        Some(grant) => grant.join.with_probe_credit(f),
        None => f(),
    }
}

impl StageOutputQueue {
    /// RAM bytes the queue may hold beyond its first batch.
    fn byte_cap(ctx: &ExecContext<'_>) -> usize {
        ctx.op_context()
            .chunk_budget_bytes(4)
            .min(ctx.memory_manager().spill_trigger_bytes() / 2)
            .max(16 * 1024)
    }

    /// Take the overflow workspace out of the handoff the first time it is needed. Without one
    /// the workspace is funded from free memory.
    fn adopt_grant(&mut self) {
        if !self.overflow.has_workspace()
            && let Some(grant) = &self.grant
            && let Some(workspace) = grant
                .join
                .split_probe_grant(grant.overflow_bytes, "sequential_spill_workspace")
        {
            self.overflow.adopt_workspace(workspace);
        }
    }

    fn push(&mut self, out: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        let grant = self.grant.clone();
        with_grant(&grant, || self.push_funded(out, ctx))
    }

    fn push_funded(&mut self, out: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        // Once outputs overflow to disk, later ones follow them there to keep FIFO order.
        if self.overflowing || !self.overflow_readers.is_empty() {
            return self.spill(&out, ctx);
        }
        // Only the head may be retained without a funded way to drain it: every later output
        // needs a protected write workspace before it is held in RAM or on disk.
        if !self.buffered.is_empty() {
            self.adopt_grant();
            if !self.overflow.ensure_for(&out, ctx)? {
                return Err(self.overflow.refusal(&out, ctx));
            }
        }
        let template = self
            .template
            .get_or_insert_with(|| ctx.reserve_memory("stage_stepper_queue"));
        // The head of the queue only needs hard-limit admission, so a lone large batch is
        // handed over without a disk round trip.
        let cap = (!self.buffered.is_empty()).then(|| Self::byte_cap(ctx));
        match StagedBatch::prepare(out, template, self.buffered_bytes, cap)? {
            PrepareStage::Ready {
                staged,
                pressure: MemoryPressure::Ok,
            } => {
                self.buffered_bytes += staged.reserved_bytes();
                self.buffered.push_back(staged);
                Ok(())
            }
            PrepareStage::Ready {
                staged,
                pressure: MemoryPressure::ShouldSpill,
            } => {
                if self.buffered.is_empty() {
                    self.buffered_bytes += staged.reserved_bytes();
                    self.buffered.push_back(staged);
                    Ok(())
                } else {
                    let batch = staged.into_charged_batch();
                    self.spill(&batch, ctx)
                }
            }
            PrepareStage::NeedCapacity { batch, .. } => self.spill(&batch, ctx),
        }
    }

    fn spill(&mut self, batch: &ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        self.overflowing = true;
        self.adopt_grant();
        self.overflow
            .append(batch, "stage_stepper_overflow_index", ctx)
    }

    fn pop(&mut self, ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        pressure::acknowledge_current(ctx)?;
        if let Some(staged) = self.buffered.pop_front() {
            self.buffered_bytes -= staged.reserved_bytes();
            if self.buffered.is_empty()
                && !self.overflowing
                && self.overflow_readers.is_empty()
                && self.grant.is_none()
            {
                // Drained without overflowing: release the protected write workspace. A granted
                // one is kept, since a later overflow could not fund it again.
                self.overflow = SequentialSpillRuns::default();
            }
            // The caller receives the batch together with its exact reservation.
            return Ok(Some(staged.into_charged_batch()));
        }
        if self.overflowing {
            self.overflowing = false;
            let readers = if self.grant.is_some() {
                self.overflow.seal(ctx)?
            } else {
                std::mem::take(&mut self.overflow).finish(ctx)?
            };
            self.overflow_readers
                .extend(readers.into_iter().map(|reader| (reader, 0)));
        }
        while let Some((reader, next)) = self.overflow_readers.front_mut() {
            if *next >= reader.block_count() {
                self.overflow_readers.pop_front();
                continue;
            }
            let block = self.overflow.lend(|| {
                pressure::read_block_with_relief(reader, *next, "stage_stepper_overflow_block", ctx)
            })?;
            *next += 1;
            return Ok(Some(block));
        }
        Ok(None)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.buffered.len()
            + self
                .overflow_readers
                .iter()
                .map(|(reader, next)| reader.block_count().saturating_sub(*next))
                .sum::<usize>()
            + usize::from(self.overflowing)
    }

    /// Drop every queued batch, reservation and spill file.
    fn clear(&mut self) {
        *self = Self::default();
    }
}

/// Shared pull-based execution state for stepping a streaming `source -> ops*` stage.
///
/// Used by both [`PipelineBatchIter`] (final streaming stage) and `StageAsSource`
/// (branches inside `ConcatSource`), providing atomic init, poison-on-error semantics,
/// zero-weight row elimination, cancellation checks, and adaptive input sub-slicing
/// for amplifying operators.
pub(crate) struct StageStepperState {
    src_local: Option<LocalStateBox>,
    op_locals: VecDeque<LocalStateBox>,
    queue: StageOutputQueue,
    /// The rest of a split source batch. It is charged before it is held across polls (`F-010`).
    pending_input: Option<(ExecBatch, usize)>,
    input_chunk_rows: usize,
    /// When `Some(idx)`, input has ended and only the operator suffix beginning at `idx`
    /// remains to be flushed. Its locals and any owned operator handles have been
    /// shortened to match; borrowed handles retain their original indices.
    flush_op_idx: Option<usize>,
    initialized: bool,
    done: bool,
}

impl StageStepperState {
    pub(crate) fn new() -> Self {
        Self {
            src_local: None,
            op_locals: VecDeque::new(),
            queue: StageOutputQueue::default(),
            pending_input: None,
            input_chunk_rows: usize::MAX,
            flush_op_idx: None,
            initialized: false,
            done: false,
        }
    }

    /// Fund the output queue from a join's handoff.
    pub(super) fn with_grant(mut self, grant: Option<QueueGrant>) -> Self {
        self.queue.grant = grant;
        self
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
            op_locals: op_locals.into(),
            queue: StageOutputQueue::default(),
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

    fn advance_flush(&mut self, resources: &mut StageResources<'_>, count: usize) {
        let first = self.flush_op_idx.unwrap_or(0);
        if self.flush_op_idx.is_none() {
            self.src_local = None;
            self.pending_input = None;
            resources.release_source();
        }
        self.op_locals.drain(..count);
        resources.release_prefix(count);
        self.flush_op_idx = Some(first + count);
        self.done = self.op_locals.is_empty();
    }

    fn finish(&mut self, resources: &mut StageResources<'_>) {
        self.src_local = None;
        self.op_locals.clear();
        self.pending_input = None;
        self.queue.clear();
        resources.release_all();
        self.done = true;
    }

    /// Batches this stage is holding between polls — the adapter's internal buffering depth.
    ///
    /// Adaptive sub-slicing (`input_chunk_rows`) is what keeps this bounded when an operator
    /// amplifies its input; tests assert the bound through here.
    #[cfg(test)]
    pub(crate) fn buffered_len(&self) -> usize {
        self.queue.len()
    }

    pub(crate) fn next_batch(
        &mut self,
        source: &dyn DynPipelineSource,
        ops: &[BoxedOp],
        ctx: &ExecContext<'_>,
        count_batches: bool,
    ) -> Result<Option<ExecBatch>> {
        self.next_batch_with_resources(StageResources::Borrowed { source, ops }, ctx, count_batches)
    }

    fn next_batch_with_resources(
        &mut self,
        mut resources: StageResources<'_>,
        ctx: &ExecContext<'_>,
        count_batches: bool,
    ) -> Result<Option<ExecBatch>> {
        let result = self.step(&mut resources, ctx, count_batches);
        if result.is_err() {
            self.finish(&mut resources);
        }
        result
    }

    fn step(
        &mut self,
        resources: &mut StageResources<'_>,
        ctx: &ExecContext<'_>,
        count_batches: bool,
    ) -> Result<Option<ExecBatch>> {
        loop {
            if ctx.is_cancelled() {
                break;
            }
            if let Some(batch) = self.queue.pop(ctx)? {
                return Ok(Some(batch));
            }
            if self.done {
                return Ok(None);
            }
            if !self.initialized {
                // The caller accounts for the pipeline when opening it, including streams
                // dropped before their first poll.
                let grant = self.queue.grant.take();
                *self = Self::init_eager(resources.source()?, resources.remaining_ops(0), ctx)?
                    .with_grant(grant);
                if self.done {
                    self.finish(resources);
                    return Ok(None);
                }
            }

            // Flush the remaining suffix one unit at a time. Stop positions are relative
            // to this suffix, so they also give the number of locals to release.
            if let Some(first) = self.flush_op_idx {
                let ops = resources.remaining_ops(first);
                let queue = &mut self.queue;
                let status = flush_op(
                    ops,
                    self.op_locals.make_contiguous(),
                    0,
                    ctx,
                    None,
                    &mut |out| {
                        if let Some(out) = out.into_nonzero_weights()? {
                            queue.push(out, ctx)?;
                        }
                        Ok(true)
                    },
                )?;
                if ctx.is_cancelled() {
                    break;
                }
                match status {
                    FlushStep::More => {}
                    FlushStep::Done => self.advance_flush(resources, 1),
                    FlushStep::Stopped(stop) => {
                        let count = stop.first_flush_op(ops.len());
                        self.advance_flush(resources, count);
                    }
                }
                continue;
            }

            let byte_budget = ctx.op_context().chunk_budget_bytes(4);
            let chunk = if let Some((pending_batch, offset)) = self.pending_input.take() {
                let (take, _) = BatchRowSizer::from_exec_batch(&pending_batch).next_chunk(
                    offset,
                    self.input_chunk_rows,
                    byte_budget,
                );
                if offset == 0 && take == pending_batch.num_rows() {
                    pending_batch
                } else if offset + take == pending_batch.num_rows() {
                    pending_batch.slice_owned(offset, take)
                } else {
                    let slice = pending_batch.slice(offset, take);
                    self.pending_input = Some((pending_batch, offset + take));
                    slice
                }
            } else {
                let Some(src_local) = self.src_local.as_mut() else {
                    return Err(Error::SqlExec(
                        "pipeline source local state not initialized".into(),
                    ));
                };
                let pulled = resources.source()?.next_batch_dyn(src_local, ctx)?;
                let Some(raw_batch) = pulled else {
                    self.advance_flush(resources, 0);
                    continue;
                };
                if ctx.is_cancelled() {
                    break;
                }
                if count_batches {
                    ctx.stats.add_batches_processed(1);
                }
                let Some(batch) = raw_batch.into_nonzero_weights()? else {
                    continue;
                };
                let total = batch.num_rows();
                let (take, _) = BatchRowSizer::from_exec_batch(&batch).next_chunk(
                    0,
                    self.input_chunk_rows,
                    byte_budget,
                );
                if take < total {
                    // Charge the batch before holding its remainder across polls (`F-010`).
                    let template = ctx.reserve_memory("stage_stepper_pending_input");
                    let (staged, _) = with_grant(&self.queue.grant, || {
                        StagedBatch::prepare_strict(batch, &template)
                    })?;
                    let batch = staged.into_charged_batch();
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
            let queue = &mut self.queue;
            let ops = resources.remaining_ops(0);
            let stop = push_through_ops(
                chunk,
                ops,
                self.op_locals.make_contiguous(),
                0,
                ctx,
                None,
                &mut |out| {
                    if let Some(out) = out.into_nonzero_weights()? {
                        emitted_batches += 1;
                        emitted_rows += out.num_rows();
                        queue.push(out, ctx)?;
                    }
                    Ok(true)
                },
            )?;
            if ctx.is_cancelled() {
                break;
            }
            if let Some(stop) = stop {
                let count = stop.first_flush_op(ops.len());
                self.advance_flush(resources, count);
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
        }

        self.finish(resources);
        Ok(None)
    }
}

/// Lazy single-threaded pull iterator over a streaming pipeline (`source -> ops*`),
/// backing `SqlSession::execute_stream` without materializing full result sets.
pub struct PipelineBatchIter {
    source: Option<BoxedSource>,
    ops: VecDeque<BoxedOp>,
    state: StageStepperState,
}

impl PipelineBatchIter {
    pub fn new(source: BoxedSource, ops: Vec<BoxedOp>) -> Self {
        Self {
            source: Some(source),
            ops: ops.into(),
            state: StageStepperState::new(),
        }
    }

    pub(super) fn with_grant(mut self, grant: Option<QueueGrant>) -> Self {
        self.state = self.state.with_grant(grant);
        self
    }

    /// Pull the next output `ExecBatch`, lazily advancing the underlying source and operators.
    pub fn next_batch(&mut self, ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        self.state.next_batch_with_resources(
            StageResources::Owned {
                source: &mut self.source,
                ops: &mut self.ops,
            },
            ctx,
            true,
        )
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
        assert!(iter.next_batch(&ctx).unwrap().is_none());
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
                assert!(iter.next_batch(&ctx).unwrap().is_none());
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
                                let batch = || {
                                    ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
                                };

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
                                assert_eq!(
                                    answer.relief_acknowledged, 3,
                                    "{context}: {admitted:?}"
                                );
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
                let batch = |first: i64| {
                    ExecBatch::new(rows_to_record_batch(&schema, &rows(first)).unwrap())
                };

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
                    .find(|event| {
                        event.label == label && event.outcome != AdmissionOutcome::Refused
                    })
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
}
