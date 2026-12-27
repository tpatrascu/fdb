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
    crate::stack::try_guarded(|| {
        push_through_op(batch, ops, op_locals, op_idx, ctx, pipeline_stop, sink_fn)
    })
}

fn push_through_op(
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

/// Reusable single-worker path for operators with no pending flush or
/// per-input counters. The caller verifies those preconditions.
pub(super) struct InlineOps {
    ops: Vec<BoxedOp>,
    locals: Vec<LocalStateBox>,
}
impl InlineOps {
    pub fn new(ops: Vec<BoxedOp>, ctx: &ExecContext<'_>) -> Result<Self> {
        let locals = ops
            .iter()
            .map(|op| op.0.init_local_dyn(ctx))
            .collect::<Result<_>>()?;
        Ok(Self { ops, locals })
    }
    pub fn execute(
        &mut self,
        input: &[ExecBatch],
        sink: BoxedSink,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        ctx.stats.inc_pipelines_executed();
        let mut local = sink.0.init_local_dyn(ctx)?;
        for b in input {
            if push_through_ops(
                b.clone(),
                &self.ops,
                &mut self.locals,
                0,
                ctx,
                None,
                &mut |out| sink.0.consume_dyn(out, &mut local, ctx),
            )?
            .is_some()
            {
                break;
            }
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        sink.0.combine_dyn(local, ctx)?;
        sink.0.finalize_dyn(ctx)
    }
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
        let _stmt_guard = crate::exec::xxh3::StatementExecGuard::enter(ctx.stmt_state());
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
        let _stmt_guard = crate::exec::xxh3::StatementExecGuard::enter(ctx.stmt_state());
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
    #[cfg(any(test, feature = "test-hooks"))]
    let profiles = crate::exec::profile::HelperProfiles::capture();
    #[cfg(any(test, feature = "test-hooks"))]
    let run_helper = |ticket| profiles.run(|| run(ticket));
    #[cfg(not(any(test, feature = "test-hooks")))]
    let run_helper = run;
    let run_helper = &run_helper;
    let (inline, helpers) = ctx
        .exec_pool()
        .scope(tickets.map(|ticket| move || run_helper(ticket)), || {
            run(inline_ticket)
        });
    #[cfg(any(test, feature = "test-hooks"))]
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

    fn is_empty(&self) -> bool {
        self.buffered.is_empty()
            && !self.overflowing
            && self
                .overflow_readers
                .iter()
                .all(|(reader, next)| *next >= reader.block_count())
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

    pub(crate) fn flush_op_idx(&self) -> Option<usize> {
        self.flush_op_idx
    }

    pub(crate) fn is_exhausted(
        &self,
        source: Option<&BoxedSource>,
        remaining_ops: &[BoxedOp],
    ) -> bool {
        if !self.queue.is_empty() || self.pending_input.is_some() {
            return false;
        }
        if self.done {
            return true;
        }
        if !self.initialized || remaining_ops.len() != self.op_locals.len() {
            return false;
        }
        if remaining_ops
            .iter()
            .zip(self.op_locals.iter())
            .any(|(op, local)| op.0.has_flush_output_dyn(local))
        {
            return false;
        }
        if self.flush_op_idx.is_some() {
            return true;
        }
        let Some(source) = source else {
            return true;
        };
        self.src_local
            .as_ref()
            .is_some_and(|local| source.0.is_exhausted_dyn(local))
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
    ///
    /// `None` means that there are no more rows. If `ctx` is cancelled, the end is
    /// [`Error::Cancelled`] instead, because sources and operators just stop then.
    pub fn next_batch(&mut self, ctx: &ExecContext<'_>) -> Result<Option<ExecBatch>> {
        let batch = self.state.next_batch_with_resources(
            StageResources::Owned {
                source: &mut self.source,
                ops: &mut self.ops,
            },
            ctx,
            true,
        )?;
        if batch.is_none() && ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        Ok(batch)
    }

    /// Returns `true` when this iterator is guaranteed to yield no further batches.
    ///
    /// Conservative: returns `false` while more batches may remain or exhaustion cannot be
    /// proven without another pull.
    pub fn is_exhausted(&self) -> bool {
        let (ops, wrapped) = self.ops.as_slices();
        debug_assert!(wrapped.is_empty());
        self.state.is_exhausted(self.source.as_ref(), ops)
    }

    #[cfg(test)]
    pub(crate) fn buffered_len(&self) -> usize {
        self.state.buffered_len()
    }
}

#[cfg(test)]
mod tests;
