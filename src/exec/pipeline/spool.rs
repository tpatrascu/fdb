//! CTE spooling (`SpoolBuffer`, `CteSpoolSink`, `SpoolSource`), `ResultSink`,
//! and stateless/streaming operators (`FilterOp`, `ProjectOp`, `NegateOp`, `LimitOffsetOp`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, zero_col_record_batch};
use crate::exec::pipeline::{ExecContext, PipelineSink, PipelineSource, VectorizedOp};
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, MergeCursor, MergeMode, MergeRunSource, RunFileReader,
    RunFileWriter, RunWriteOptions, exec_batch_memory_bytes,
};
use crate::exec::vec_expr::VecExpr;
use crate::sql::types::append_record_batch_rows;
use crate::types::{DataType, Value};

// =========================================================================
// SpoolBuffer, CteSpoolSink & SpoolSource
// =========================================================================

struct SpoolStaging {
    batches: Vec<ExecBatch>,
    reservation: Option<MemoryReservation>,
    writer: Option<RunFileWriter>,
    spill_output: bool,
}

impl SpoolStaging {
    fn new() -> Self {
        Self {
            batches: Vec::new(),
            reservation: None,
            writer: None,
            spill_output: false,
        }
    }
}

enum SealedSpool {
    /// Small / in-memory fast path: zero disk I/O, O(1) Arc batch cloning.
    InMemory {
        batches: Vec<ExecBatch>,
        _reservation: Option<MemoryReservation>,
    },
    /// Sequential on-disk `.run` file(s) readable lock-free via `pread`.
    SpilledRuns {
        runs: Vec<Arc<RunFileReader>>,
        total_blocks: usize,
    },
    /// Lazy k-way sorted merge over on-disk sorted `.run` files (used by external `Sort`/`TopK`).
    SortedMerge {
        schema: SchemaRef,
        runs: Vec<Arc<RunFileReader>>,
        offset: usize,
        limit: Option<usize>,
    },
}

/// Immutable-once-finalized batch buffer shared between a breaker sink (`CteSpoolSink`,
/// `SortSink`, `TopKSink`, `HashAggregateSink`, `DistinctSink`, `WindowSink`) and one or more
/// `SpoolSource` consumers.
///
/// Stays zero-copy in RAM when within memory budget and transparently spills to ephemeral `.run`
/// files (or streams lazily via `MergeCursor`) under memory pressure.
pub struct SpoolBuffer {
    staged: Mutex<SpoolStaging>,
    finalized: OnceLock<SealedSpool>,
}

impl Default for SpoolBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl SpoolBuffer {
    pub fn new() -> Self {
        Self {
            staged: Mutex::new(SpoolStaging::new()),
            finalized: OnceLock::new(),
        }
    }

    /// Push in-memory batches without spill checking (retained for unit tests / small fast paths).
    pub fn push_batches(&self, batches: Vec<ExecBatch>) {
        if batches.is_empty() {
            return;
        }
        self.staged.lock().unwrap().batches.extend(batches);
    }

    /// Seal staged in-memory batches without spill checking.
    pub fn seal(&self) {
        let mut st = self.staged.lock().unwrap();
        let batches = std::mem::take(&mut st.batches);
        let res = st.reservation.take();
        let _ = self.finalized.set(SealedSpool::InMemory {
            batches,
            _reservation: res,
        });
    }

    /// Keep output staging off the memory budget of an upstream spill reader.
    pub(crate) fn spill_output(&self) {
        self.staged.lock().unwrap().spill_output = true;
    }

    /// Push one batch under `ctx`'s memory budget, spilling staged batches to an ephemeral `.run`
    /// file if the reservation would take usage above `spill_trigger_bytes` or `limit_bytes`.
    pub fn push_batch_checked(&self, batch: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let batch = batch.compact_sparse_views()?;
        let mut st = self.staged.lock().unwrap();

        if let Some(writer) = &mut st.writer {
            return writer.append_spool_batch(&batch, ctx.stats);
        }

        if !st.spill_output {
            let bytes = exec_batch_memory_bytes(&batch);
            let res = st
                .reservation
                .get_or_insert_with(|| ctx.reserve_memory("spool_buffer"));
            match res.try_grow(bytes) {
                Ok(MemoryPressure::Ok) => {
                    st.batches.push(batch);
                    return Ok(());
                }
                Ok(MemoryPressure::ShouldSpill) => res.shrink(bytes),
                Err(_) => {}
            }
        }

        // Spill all buffered in-memory batches plus `batch` to a sequential `.run` file.
        let opts = RunWriteOptions::unsorted(batch.weights.is_some());
        let mut writer = RunFileWriter::create_budgeted_spill(
            ctx.spill_manager(),
            ctx.query_id(),
            batch.schema(),
            opts,
            ctx.stats,
            ctx.reserve_memory("spool_run_index"),
        )?;
        for existing in std::mem::take(&mut st.batches) {
            writer.append_spool_batch(&existing, ctx.stats)?;
            let bytes = exec_batch_memory_bytes(&existing);
            drop(existing);
            if let Some(res) = st.reservation.as_mut() {
                res.shrink(bytes);
            }
        }
        writer.append_spool_batch(&batch, ctx.stats)?;
        drop(batch);
        if let Some(res) = st.reservation.as_mut() {
            res.release_all();
        }
        st.writer = Some(writer);
        Ok(())
    }

    /// Push a slice of batches under `ctx`'s memory budget.
    pub fn push_batches_checked(&self, batches: Vec<ExecBatch>, ctx: &ExecContext<'_>) -> Result<()> {
        for b in batches {
            self.push_batch_checked(b, ctx)?;
        }
        Ok(())
    }

    /// Finalize staged batches (finishing any open spill writer into `SpilledRuns`).
    pub fn seal_checked(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let mut st = self.staged.lock().unwrap();
        if let Some(writer) = st.writer.take() {
            st.batches.clear();
            st.reservation.take();
            let reader = writer.finish(Some(ctx.stats))?;
            let (runs, total_blocks) = if reader.row_count() > 0 {
                let b = reader.block_count();
                (vec![reader], b)
            } else {
                (Vec::new(), 0)
            };
            let _ = self.finalized.set(SealedSpool::SpilledRuns {
                runs,
                total_blocks,
            });
            return Ok(());
        }
        let batches = std::mem::take(&mut st.batches);
        let res = st.reservation.take();
        let _ = self.finalized.set(SealedSpool::InMemory {
            batches,
            _reservation: res,
        });
        Ok(())
    }

    /// Seal this spool directly over pre-written immutable `.run` files.
    pub fn seal_spilled_runs(&self, runs: Vec<Arc<RunFileReader>>) {
        {
            let mut st = self.staged.lock().unwrap();
            st.batches.clear();
            st.writer = None;
            st.reservation.take();
        }
        let runs: Vec<Arc<RunFileReader>> =
            runs.into_iter().filter(|r| r.row_count() > 0).collect();
        let total_blocks: usize = runs.iter().map(|r| r.block_count()).sum();
        let _ = self.finalized.set(SealedSpool::SpilledRuns {
            runs,
            total_blocks,
        });
    }

    /// Seal this spool as a lazy k-way sorted merge over sorted `.run` files.
    pub fn seal_sorted_merge(
        &self,
        schema: SchemaRef,
        runs: Vec<Arc<RunFileReader>>,
        offset: usize,
        limit: Option<usize>,
    ) {
        {
            let mut st = self.staged.lock().unwrap();
            st.batches.clear();
            st.writer = None;
            st.reservation.take();
        }
        let runs: Vec<Arc<RunFileReader>> =
            runs.into_iter().filter(|r| r.row_count() > 0).collect();
        let _ = self.finalized.set(SealedSpool::SortedMerge {
            schema,
            runs,
            offset,
            limit,
        });
    }

    /// Whether this sealed spool is backed by on-disk `.run` spill file(s).
    #[inline]
    pub fn is_spilled(&self) -> bool {
        matches!(
            self.finalized.get(),
            Some(SealedSpool::SpilledRuns { .. } | SealedSpool::SortedMerge { .. })
        )
    }

    /// Borrow in-memory batches if this spool stayed in RAM (empty slice if spilled or unsealed).
    #[inline]
    pub fn batches(&self) -> &[ExecBatch] {
        match self.finalized.get() {
            Some(SealedSpool::InMemory { batches, .. }) => batches.as_slice(),
            _ => &[],
        }
    }
}

pub struct CteSpoolLocal {
    batches: Vec<ExecBatch>,
    reservation: MemoryReservation,
}

/// Pipeline breaker materializing a shared CTE / decorrelation domain into a [`SpoolBuffer`].
pub struct CteSpoolSink {
    buffer: Arc<SpoolBuffer>,
}

impl CteSpoolSink {
    pub fn new(buffer: Arc<SpoolBuffer>) -> Self {
        Self { buffer }
    }
}

impl PipelineSink for CteSpoolSink {
    type LocalState = CteSpoolLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(CteSpoolLocal {
            batches: Vec::new(),
            reservation: ctx.reserve_memory("cte_spool_local"),
        })
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.is_empty() {
            return Ok(true);
        }
        let batch = batch.compact_sparse_views()?;
        let bytes = exec_batch_memory_bytes(&batch);
        match local.reservation.try_grow(bytes) {
            Ok(MemoryPressure::Ok) => {
                local.batches.push(batch);
            }
            Ok(MemoryPressure::ShouldSpill) | Err(_) => {
                let staged = std::mem::take(&mut local.batches);
                local.reservation.release_all();
                self.buffer.push_batches_checked(staged, ctx)?;
                self.buffer.push_batch_checked(batch, ctx)?;
            }
        }
        Ok(true)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        let batches = std::mem::take(&mut local.batches);
        local.reservation.release_all();
        if batches.is_empty() {
            return Ok(());
        }
        self.buffer.push_batches_checked(batches, ctx)
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        self.buffer.seal_checked(ctx)
    }
}

pub enum SpoolSourceLocal {
    Direct,
    SortedMerge {
        cursor: Option<MergeCursor>,
        skip_remaining: usize,
        take_remaining: Option<usize>,
    },
}

/// Lock-free parallel-capable reader over a finalized [`SpoolBuffer`] (in-memory, spilled `.run`
/// files via `pread`, or lazy k-way `MergeCursor`).
pub struct SpoolSource {
    buffer: Arc<SpoolBuffer>,
    next_idx: AtomicUsize,
    ordered: bool,
}

impl SpoolSource {
    pub fn new(buffer: Arc<SpoolBuffer>) -> Self {
        Self {
            buffer,
            next_idx: AtomicUsize::new(0),
            ordered: false,
        }
    }

    /// Construct a single-threaded reader that preserves batch order (e.g., after `Sort`/`TopK`).
    pub fn new_ordered(buffer: Arc<SpoolBuffer>) -> Self {
        Self {
            buffer,
            next_idx: AtomicUsize::new(0),
            ordered: true,
        }
    }

    /// Construct a standalone `SpoolSource` pre-loaded with `batches`.
    pub fn from_batches(batches: Vec<ExecBatch>) -> Self {
        let buf = Arc::new(SpoolBuffer::new());
        buf.push_batches(batches);
        buf.seal();
        Self::new(buf)
    }
}

impl PipelineSource for SpoolSource {
    type LocalState = SpoolSourceLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        match self.buffer.finalized.get() {
            Some(SealedSpool::SortedMerge {
                schema,
                runs,
                offset,
                limit,
            }) => {
                if runs.is_empty() || *limit == Some(0) {
                    return Ok(SpoolSourceLocal::SortedMerge {
                        cursor: None,
                        skip_remaining: 0,
                        take_remaining: Some(0),
                    });
                }
                let sources = runs
                    .iter()
                    .map(|r| MergeRunSource::OnDisk(Arc::clone(r)))
                    .collect();
                let cursor = MergeCursor::new(
                    Arc::clone(schema),
                    sources,
                    MergeMode::RawSort,
                    ctx.target_batch_size(),
                    ctx.reserve_memory("spool_sorted_merge"),
                )?;
                Ok(SpoolSourceLocal::SortedMerge {
                    cursor: Some(cursor),
                    skip_remaining: *offset,
                    take_remaining: *limit,
                })
            }
            _ => Ok(SpoolSourceLocal::Direct),
        }
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        match (self.buffer.finalized.get(), local) {
            (None, _) => Ok(None),
            (Some(SealedSpool::InMemory { batches, .. }), _) => {
                let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
                Ok(batches.get(idx).cloned())
            }
            (Some(SealedSpool::SpilledRuns { runs, total_blocks }), _) => {
                let mut flat = self.next_idx.fetch_add(1, Ordering::Relaxed);
                if flat >= *total_blocks {
                    return Ok(None);
                }
                for r in runs {
                    let bc = r.block_count();
                    if flat < bc {
                        return r
                            .read_batch_retained(flat, ctx.reserve_memory("spool_read_block"))
                            .map(Some);
                    }
                    flat -= bc;
                }
                Ok(None)
            }
            (
                Some(SealedSpool::SortedMerge { .. }),
                SpoolSourceLocal::SortedMerge {
                    cursor,
                    skip_remaining,
                    take_remaining,
                },
            ) => {
                if *take_remaining == Some(0) {
                    *cursor = None;
                    return Ok(None);
                }
                let Some(cur) = cursor.as_mut() else {
                    return Ok(None);
                };
                loop {
                    let Some(mut batch) = cur.next_payload_batch(ctx.cancelled)? else {
                        *cursor = None;
                        return Ok(None);
                    };
                    let n = batch.num_rows();
                    if *skip_remaining >= n {
                        *skip_remaining -= n;
                        continue;
                    }
                    if *skip_remaining > 0 {
                        let skip = *skip_remaining;
                        *skip_remaining = 0;
                        batch = batch.slice(skip, n - skip).compact_sparse_views()?;
                    }
                    if let Some(rem) = take_remaining.as_mut() {
                        if *rem == 0 {
                            *cursor = None;
                            return Ok(None);
                        }
                        if batch.num_rows() > *rem {
                            let take = *rem;
                            *rem = 0;
                            batch = batch.slice(0, take).compact_sparse_views()?;
                            *cursor = None;
                        } else {
                            *rem -= batch.num_rows();
                            if *rem == 0 {
                                *cursor = None;
                            }
                        }
                    }
                    return Ok(Some(batch));
                }
            }
            _ => Ok(None),
        }
    }

    fn max_parallelism(&self, ctx: &ExecContext<'_>) -> usize {
        if self.ordered {
            return 1;
        }
        match self.buffer.finalized.get() {
            Some(SealedSpool::InMemory { batches, .. }) => {
                if batches.len() <= 1 {
                    return 1;
                }
                let total_rows: usize = batches.iter().map(ExecBatch::num_rows).sum();
                if total_rows < ctx.target_batch_size().saturating_mul(2) {
                    return 1;
                }
                batches.len()
            }
            Some(SealedSpool::SpilledRuns { runs, total_blocks }) => {
                let per_worker = runs
                    .iter()
                    .map(|r| r.max_block_read_bytes())
                    .max()
                    .unwrap_or(1)
                    .saturating_mul(2)
                    .max(1);
                (ctx.memory_manager().available_bytes() / per_worker)
                    .min(*total_blocks)
                    .max(1)
            }
            Some(SealedSpool::SortedMerge { .. }) | None => 1,
        }
    }
}

// =========================================================================
// ResultBuffer & ResultSink
// =========================================================================

/// Collects final `ExecBatch`es produced by a query pipeline for materialized execution.
pub struct ResultBuffer {
    batches: Mutex<Vec<ExecBatch>>,
}

impl Default for ResultBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl ResultBuffer {
    pub fn new() -> Self {
        Self {
            batches: Mutex::new(Vec::new()),
        }
    }

    pub fn take_batches(&self) -> Vec<ExecBatch> {
        std::mem::take(&mut *self.batches.lock().unwrap())
    }
}

/// Terminal sink collecting final `ExecBatch`es into a [`ResultBuffer`].
pub struct ResultSink {
    buffer: Arc<ResultBuffer>,
}

impl ResultSink {
    pub fn new(buffer: Arc<ResultBuffer>) -> Self {
        Self { buffer }
    }
}

impl PipelineSink for ResultSink {
    type LocalState = Vec<ExecBatch>;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(Vec::new())
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if !batch.is_empty() {
            local.push(batch.compact_sparse_views()?);
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        if !local.is_empty() {
            self.buffer.batches.lock().unwrap().extend(local);
        }
        Ok(())
    }

    fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
}

/// Convert each final SQL batch to owned values so output rows do not pin spill buffers.
pub(crate) struct RowResultSink(pub Arc<Mutex<Vec<Vec<Value>>>>);

impl PipelineSink for RowResultSink {
    type LocalState = Vec<Vec<Value>>;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(Vec::new())
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        append_record_batch_rows(&batch.batch, local)?;
        Ok(true)
    }

    fn combine(&self, mut local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        if !local.is_empty() {
            self.0.lock().unwrap().append(&mut local);
        }
        Ok(())
    }

    fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
}

// =========================================================================
// Streaming Operators: FilterOp, ProjectOp, NegateOp, LimitOffsetOp
// =========================================================================

/// Stateless vectorized `WHERE` / `HAVING` filter preserving Z-set `weights` in lockstep.
pub struct FilterOp {
    predicate: VecExpr,
}

impl FilterOp {
    pub fn new(predicate: VecExpr) -> Self {
        Self { predicate }
    }
}

impl VectorizedOp for FilterOp {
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
        if batch.is_empty() {
            return Ok(true);
        }
        let mask = self.predicate.eval_bool_mask(&batch.batch, ctx.params)?;
        let kept = mask.true_count();
        if kept == 0 {
            return Ok(true);
        }
        if kept == batch.num_rows() {
            return emit(batch);
        }
        let filtered = batch.filter(&mask)?.compact_sparse_views()?;
        emit(filtered)
    }
}

/// Stateless vectorized `SELECT` projection preserving Z-set `weights` unchanged.
pub struct ProjectOp {
    exprs: Vec<VecExpr>,
    output_schema: SchemaRef,
    output_types: Vec<DataType>,
}

impl ProjectOp {
    pub fn new(exprs: Vec<VecExpr>, output_schema: SchemaRef, output_types: Vec<DataType>) -> Self {
        debug_assert_eq!(exprs.len(), output_types.len());
        debug_assert_eq!(exprs.len(), output_schema.fields().len());
        Self {
            exprs,
            output_schema,
            output_types,
        }
    }
}

impl VectorizedOp for ProjectOp {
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
        if batch.is_empty() {
            return Ok(true);
        }
        let projected = if self.exprs.is_empty() {
            zero_col_record_batch(Arc::clone(&self.output_schema), batch.num_rows())?
        } else {
            let mut cols = Vec::with_capacity(self.exprs.len());
            for (expr, &ty) in self.exprs.iter().zip(self.output_types.iter()) {
                cols.push(expr.eval_array(&batch.batch, ctx.params, ty)?);
            }
            RecordBatch::try_new(Arc::clone(&self.output_schema), cols)?
        };
        emit(ExecBatch {
            batch: projected,
            weights: batch.weights,
        })
    }
}

/// Stateless Z-set negation operator (`-A`, flipping weights to `-1` or `-w`).
pub struct NegateOp;

impl VectorizedOp for NegateOp {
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
        if batch.is_empty() {
            return Ok(true);
        }
        emit(batch.negate()?)
    }
}

/// Shared row budget backing a parallel `LIMIT` (`LimitOffsetOp` in parallel mode).
///
/// `remaining` is the authority for *how many more rows may be emitted*: a worker reserves
/// from it before slicing its batch, so the workers together can never over-deliver.
///
/// `delivered` is the authority for *when early stop is safe*. The scheduler's pipeline-wide
/// stop flag also suppresses the pending `emit` of every sibling worker
/// (`scheduler::run_worker`), so requesting early stop while another worker still holds a
/// reservation it has not pushed downstream yet would silently drop those rows and
/// under-deliver. Stop is therefore only requested once `delivered` has reached the limit,
/// which (given `delivered <= reserved <= limit`) proves no reservation is outstanding.
struct SharedLimitBudget {
    remaining: AtomicUsize,
    delivered: AtomicUsize,
}

/// Streaming `LIMIT` / `OFFSET` slicer triggering immediate early stop.
///
/// The operator has two modes, fixed at construction:
/// - **Serial** (`budget == None`, built by [`LimitOffsetOp::new`]): runs on exactly one
///   worker ([`VectorizedOp::supports_parallel`] is `false`), and the per-worker
///   [`LimitOffsetLocal::Serial`] counters are the sole authority. Rows come out in source
///   order, so this is the only mode that may serve a non-zero `OFFSET`.
/// - **Parallel** (`budget == Some(_)`, selected by [`LimitOffsetOp::resolved`]): several
///   workers may call [`VectorizedOp::process`] concurrently and the shared
///   [`SharedLimitBudget`] is the sole authority. The limit is then satisfied by an
///   arbitrary subset of the qualifying rows rather than the first N in scan order, which
///   is why it is restricted to `OFFSET 0` (a non-zero `OFFSET` needs a global ordering of
///   the rows it skips).
pub struct LimitOffsetOp {
    limit: Option<usize>,
    offset: usize,
    budget: Option<SharedLimitBudget>,
}

/// Per-worker `LIMIT` / `OFFSET` progress, created in the mode its [`LimitOffsetOp`] was
/// built for so that exactly one counter set is authoritative per mode.
pub enum LimitOffsetLocal {
    /// Serial mode: these per-worker counters are the sole authority.
    Serial { skipped: usize, emitted: usize },
    /// Parallel mode: the operator's [`SharedLimitBudget`] is the sole authority, so this
    /// worker deliberately keeps no counters of its own.
    Parallel,
}

impl LimitOffsetOp {
    /// Build a serial `LIMIT` / `OFFSET` operator (rows in source order, one worker).
    pub fn new(limit: Option<usize>, offset: usize) -> Self {
        Self {
            limit,
            offset,
            budget: None,
        }
    }

    /// Build the operator in the widest mode `ctx` allows for an already-resolved
    /// `limit` / `offset` pair.
    ///
    /// Parallel mode requires all three of:
    /// - `offset == 0`, because skipping rows needs a global ordering of the skipped prefix;
    /// - more than one configured worker thread;
    /// - a limit above [`ExecContext::parallel_limit_threshold`], so that splitting the work
    ///   actually pays for the shared-counter coordination.
    ///
    /// Everything else stays serial and keeps today's exact scan-order behavior.
    pub fn resolved(limit: Option<usize>, offset: usize, ctx: &ExecContext<'_>) -> Self {
        let budget = match limit {
            Some(lim)
                if offset == 0
                    && ctx.worker_threads() > 1
                    && lim > ctx.parallel_limit_threshold() =>
            {
                Some(SharedLimitBudget {
                    remaining: AtomicUsize::new(lim),
                    delivered: AtomicUsize::new(0),
                })
            }
            _ => None,
        };
        Self {
            limit,
            offset,
            budget,
        }
    }

    /// Serial slicing: `local` counters decide what this (single) worker skips and emits.
    fn process_serial(
        &self,
        batch: ExecBatch,
        skipped: &mut usize,
        emitted: &mut usize,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if let Some(lim) = self.limit
            && *emitted >= lim
        {
            return Ok(false);
        }
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }
        let rem_skip = self.offset.saturating_sub(*skipped);
        if rem_skip >= n {
            *skipped += n;
            return Ok(true);
        }
        let start = rem_skip;
        *skipped += rem_skip;
        let avail = n - start;

        let take_len = match self.limit {
            Some(lim) => avail.min(lim.saturating_sub(*emitted)),
            None => avail,
        };
        if take_len == 0 {
            return Ok(false);
        }
        let slice = if start == 0 && take_len == n {
            batch
        } else {
            batch.slice(start, take_len).compact_sparse_views()?
        };
        *emitted += take_len;
        let downstream = emit(slice)?;
        let done = self.limit.is_some_and(|lim| *emitted >= lim);
        Ok(downstream && !done)
    }

    /// Parallel slicing: reserve from the shared budget, emit exactly what was reserved, and
    /// only request early stop once the full limit has actually been delivered downstream.
    fn process_parallel(
        &self,
        batch: ExecBatch,
        lim: usize,
        budget: &SharedLimitBudget,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }
        // Reserve `min(n, remaining)` rows. `fetch_update` fails only when the closure
        // returns `None`, i.e. the budget is already exhausted.
        let reserved =
            match budget
                .remaining
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |rem| {
                    (rem > 0).then(|| rem - rem.min(n))
                }) {
                Ok(prev) => prev.min(n),
                Err(_) => 0,
            };
        if reserved == 0 {
            // No budget left, so this batch contributes nothing. Early stop is only safe
            // once every reservation has been delivered; until then keep returning
            // "continue" so a sibling's pending rows are not suppressed.
            return Ok(budget.delivered.load(Ordering::Acquire) < lim);
        }
        let slice = if reserved == n {
            batch
        } else {
            batch.slice(0, reserved).compact_sparse_views()?
        };
        let downstream = emit(slice)?;
        if !downstream {
            // Downstream stopped on its own; the reserved rows may not have landed, so they
            // must not be counted as delivered.
            return Ok(false);
        }
        let done = budget.delivered.fetch_add(reserved, Ordering::AcqRel) + reserved >= lim;
        Ok(!done)
    }
}

impl VectorizedOp for LimitOffsetOp {
    type LocalState = LimitOffsetLocal;

    fn requires_input(&self) -> bool {
        self.limit != Some(0)
    }

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        if self.budget.is_some() {
            Ok(LimitOffsetLocal::Parallel)
        } else {
            Ok(LimitOffsetLocal::Serial {
                skipped: 0,
                emitted: 0,
            })
        }
    }

    fn process(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        match (&self.budget, local) {
            (Some(budget), LimitOffsetLocal::Parallel) => {
                let lim = self.limit.ok_or_else(|| {
                    Error::SqlExec("parallel LIMIT operator without a limit".into())
                })?;
                self.process_parallel(batch, lim, budget, emit)
            }
            (None, LimitOffsetLocal::Serial { skipped, emitted }) => {
                self.process_serial(batch, skipped, emitted, emit)
            }
            _ => Err(Error::SqlExec(
                "LIMIT/OFFSET operator local state does not match its execution mode".into(),
            )),
        }
    }

    fn supports_parallel(&self) -> bool {
        self.budget.is_some()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use arrow_array::{BinaryViewArray, Int64Array, StringViewArray, UInt32Array};

    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::exec::pipeline::{
        BoxedOp, BoxedSink, BoxedSource, Pipeline, execute_pipeline, execute_pipelines,
    };
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::{BinaryOp, BoundExpr};
    use crate::types::Value;

    fn weighted_view_batch() -> ExecBatch {
        let schema = arrow_schema_from_types(&[
            ("keep", DataType::Bool, false),
            ("text", DataType::VarChar, false),
            ("bytes", DataType::VarBytes, false),
        ]);
        let padding = "x".repeat(254);
        let rows: Vec<_> = (0u8..16)
            .map(|i| {
                vec![
                    Value::Bool(matches!(i, 3 | 12)),
                    Value::VarChar(format!("{i:02}{padding}")),
                    Value::VarBytes(vec![i; 256]),
                ]
            })
            .collect();
        let weights =
            Int64Array::from_iter_values((1..=16).map(|w| if w % 2 == 0 { -w } else { w }));
        ExecBatch::with_weights(rows_to_record_batch(&schema, &rows).unwrap(), weights).unwrap()
    }

    fn assert_compact_view_payloads(batch: &ExecBatch) {
        let text = batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let bytes = batch
            .batch
            .column(2)
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        for buffers in [text.data_buffers(), bytes.data_buffers()] {
            let capacity: usize = buffers.iter().map(|buffer| buffer.capacity()).sum();
            assert!(
                capacity <= batch.num_rows() * 512,
                "retained {capacity} bytes"
            );
        }
    }

    #[test]
    fn filter_compacts_views_and_preserves_weighted_rows() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let op = FilterOp::new(VecExpr::Column {
            index: 0,
            name: "keep".into(),
            data_type: DataType::Bool,
        });
        let input = weighted_view_batch();
        let expected = input.take(&UInt32Array::from(vec![3, 12])).unwrap();
        let mut output = Vec::new();
        let keep_going = op
            .process(input, &mut (), &ctx, &mut |batch| {
                output.push(batch);
                Ok(true)
            })
            .unwrap();
        assert!(keep_going);
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].batch, expected.batch);
        assert_eq!(output[0].weights_slice(), Some(&[-4, 13][..]));
        assert_compact_view_payloads(&output[0]);
    }

    #[test]
    fn limit_offset_compacts_views_and_preserves_weighted_rows() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let op = LimitOffsetOp::new(Some(2), 5);
        let input = weighted_view_batch();
        let expected = input.slice(5, 2);
        let mut local = op.init_local(&ctx).unwrap();
        let mut output = Vec::new();
        let keep_going = op
            .process(input, &mut local, &ctx, &mut |batch| {
                output.push(batch);
                Ok(true)
            })
            .unwrap();
        assert!(!keep_going);
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].batch, expected.batch);
        assert_eq!(output[0].weights_slice(), Some(&[-6, 7][..]));
        assert_compact_view_payloads(&output[0]);
    }

    #[test]
    fn cte_spool_fans_out_to_multiple_consumers_with_filter_project_negate_limit() {
        let in_schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let b1 = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::Int64(1)],
                    vec![Value::Int64(2)],
                    vec![Value::Int64(3)],
                ],
            )
            .unwrap(),
        );
        let b2 = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::Int64(4)],
                    vec![Value::Int64(5)],
                    vec![Value::Int64(6)],
                ],
            )
            .unwrap(),
        );

        let spool_buf = Arc::new(SpoolBuffer::new());
        let p_spool = Pipeline::new(
            "spool",
            BoxedSource::new(SpoolSource::from_batches(vec![b1, b2])),
            vec![BoxedOp::new(FilterOp::new(VecExpr::from_bound(
                &BoundExpr::Binary {
                    left: Box::new(BoundExpr::ColumnRef {
                        index: 0,
                        name: "x".into(),
                        data_type: DataType::Int64,
                    }),
                    op: BinaryOp::Ge,
                    right: Box::new(BoundExpr::Literal(Value::Int64(2))),
                },
            )))],
            BoxedSink::new(CteSpoolSink::new(Arc::clone(&spool_buf))),
        );

        // Consumer 1: Project x * 10 + LimitOffset(limit=2, offset=1) -> [30, 40]
        let out1 = Arc::new(ResultBuffer::new());
        let proj_schema = arrow_schema_from_types(&[("y", DataType::Int64, false)]);
        let p_c1 = Pipeline::new(
            "consumer1",
            BoxedSource::new(SpoolSource::new(Arc::clone(&spool_buf))),
            vec![
                BoxedOp::new(ProjectOp::new(
                    vec![VecExpr::from_bound(&BoundExpr::Binary {
                        left: Box::new(BoundExpr::ColumnRef {
                            index: 0,
                            name: "x".into(),
                            data_type: DataType::Int64,
                        }),
                        op: BinaryOp::Mul,
                        right: Box::new(BoundExpr::Literal(Value::Int64(10))),
                    })],
                    proj_schema,
                    vec![DataType::Int64],
                )),
                BoxedOp::new(LimitOffsetOp::new(Some(2), 1)),
            ],
            BoxedSink::new(ResultSink::new(Arc::clone(&out1))),
        );

        // Consumer 2: NegateOp -> weights all -1 over all 5 spooled rows
        let out2 = Arc::new(ResultBuffer::new());
        let p_c2 = Pipeline::new(
            "consumer2",
            BoxedSource::new(SpoolSource::new(Arc::clone(&spool_buf))),
            vec![BoxedOp::new(NegateOp)],
            BoxedSink::new(ResultSink::new(Arc::clone(&out2))),
        );

        let cfg = ExecutionConfig {
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        execute_pipelines(&[p_spool, p_c1, p_c2], &ctx).unwrap();

        let mut rows1 = Vec::new();
        for b in out1.take_batches() {
            b.append_rows(&mut rows1).unwrap();
        }
        assert_eq!(rows1, vec![vec![Value::Int64(30)], vec![Value::Int64(40)]]);

        let batches2 = out2.take_batches();
        let total_w: i64 = batches2
            .iter()
            .flat_map(|b| b.weights_slice().unwrap().iter().copied())
            .sum();
        assert_eq!(total_w, -5);

        // Parallel consumer over finalized spool buffer
        let par_cfg = ExecutionConfig {
            worker_threads: 4,
            ..ExecutionConfig::default()
        };
        let par_ctx = ExecContext::for_test(&[], &par_cfg, &stats, &cancelled);
        let out3 = Arc::new(ResultBuffer::new());
        let p_par = Pipeline::new(
            "par_consumer",
            BoxedSource::new(SpoolSource::new(Arc::clone(&spool_buf))),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::clone(&out3))),
        );
        crate::exec::pipeline::execute_pipeline(&p_par, &par_ctx).unwrap();
        let mut par_rows = Vec::new();
        for b in out3.take_batches() {
            b.append_rows(&mut par_rows).unwrap();
        }
        let mut par_vals: Vec<i64> = par_rows
            .into_iter()
            .map(|r| match r[0] {
                Value::Int64(v) => v,
                _ => unreachable!(),
            })
            .collect();
        par_vals.sort_unstable();
        assert_eq!(par_vals, vec![2, 3, 4, 5, 6]);
    }

    #[test]
    fn small_spool_avoids_parallel_thread_fan_out() {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let tiny_batches: Vec<ExecBatch> = (0..16)
            .map(|i| {
                ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(i)]]).unwrap())
            })
            .collect();
        let cfg = ExecutionConfig {
            worker_threads: 8,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let p_tiny = Pipeline::new(
            "tiny_spool",
            BoxedSource::new(SpoolSource::from_batches(tiny_batches)),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::new(ResultBuffer::new()))),
        );
        assert_eq!(p_tiny.effective_workers(&ctx), 1);

        // Once total rows >= 2 * target_batch_size across multiple batches, parallelism engages.
        let large_batches: Vec<ExecBatch> = (0..4)
            .map(|c| {
                let rows: Vec<_> = (0..64).map(|j| vec![Value::Int64(c * 64 + j)]).collect();
                ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
            })
            .collect();
        let p_large = Pipeline::new(
            "large_spool",
            BoxedSource::new(SpoolSource::from_batches(large_batches)),
            vec![],
            BoxedSink::new(ResultSink::new(Arc::new(ResultBuffer::new()))),
        );
        assert_eq!(p_large.effective_workers(&ctx), 4);
    }

    /// Builds a spool of `batches` batches of `rows_per_batch` distinct `Int64` rows,
    /// numbered `0..batches * rows_per_batch`.
    fn int_spool(batches: i64, rows_per_batch: i64) -> Vec<ExecBatch> {
        let schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        (0..batches)
            .map(|b| {
                let rows: Vec<_> = (0..rows_per_batch)
                    .map(|j| vec![Value::Int64(b * rows_per_batch + j)])
                    .collect();
                ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap())
            })
            .collect()
    }

    fn collected_int_values(buffer: &ResultBuffer) -> Vec<i64> {
        let mut out = Vec::new();
        for batch in buffer.take_batches() {
            let col = batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64 column");
            out.extend(col.iter().map(|v| v.expect("non-null")));
        }
        out
    }

    /// `F-019`: a `LIMIT` above [`ExecContext::parallel_limit_threshold`] with `OFFSET 0`
    /// must go parallel, and every other shape must stay serial so it keeps scan order.
    #[test]
    fn resolved_limit_offset_goes_parallel_only_above_the_threshold() {
        let cfg = ExecutionConfig {
            worker_threads: 4,
            target_batch_size: 16,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        // 16 rows/batch * 4 workers.
        assert_eq!(ctx.parallel_limit_threshold(), 64);

        // Above the threshold at `OFFSET 0`: the only parallel shape.
        assert!(LimitOffsetOp::resolved(Some(65), 0, &ctx).supports_parallel());
        // At the threshold: one batch per worker, not worth coordinating.
        assert!(!LimitOffsetOp::resolved(Some(64), 0, &ctx).supports_parallel());
        // A non-zero `OFFSET` needs a global ordering of the skipped prefix.
        assert!(!LimitOffsetOp::resolved(Some(10_000), 1, &ctx).supports_parallel());
        // No limit at all: nothing to split.
        assert!(!LimitOffsetOp::resolved(None, 0, &ctx).supports_parallel());
        // The explicit serial constructor never goes parallel.
        assert!(!LimitOffsetOp::new(Some(10_000), 0).supports_parallel());

        let single = ExecutionConfig {
            worker_threads: 1,
            ..cfg.clone()
        };
        let single_ctx = ExecContext::for_test(&[], &single, &stats, &cancelled);
        assert!(!LimitOffsetOp::resolved(Some(10_000), 0, &single_ctx).supports_parallel());

        // End to end through the scheduler: the parallel mode is what lets a large `LIMIT`
        // fan out, and the serial mode still pins the whole pipeline to one worker.
        let batches = int_spool(8, 64);
        let parallel = Pipeline::new(
            "big_limit",
            BoxedSource::new(SpoolSource::from_batches(batches.clone())),
            vec![BoxedOp::new(LimitOffsetOp::resolved(Some(300), 0, &ctx))],
            BoxedSink::new(ResultSink::new(Arc::new(ResultBuffer::new()))),
        );
        assert_eq!(parallel.effective_workers(&ctx), 4);
        let serial = Pipeline::new(
            "small_limit",
            BoxedSource::new(SpoolSource::from_batches(batches)),
            vec![BoxedOp::new(LimitOffsetOp::resolved(Some(10), 0, &ctx))],
            BoxedSink::new(ResultSink::new(Arc::new(ResultBuffer::new()))),
        );
        assert_eq!(serial.effective_workers(&ctx), 1);
    }

    /// `F-019`: the shared budget is the sole authority in parallel mode, so the pipeline
    /// delivers exactly `min(limit, available)` distinct rows no matter how the workers
    /// interleave — neither over-delivering past the limit nor dropping a reservation.
    #[test]
    fn parallel_limit_delivers_exactly_the_budget_without_duplicates() {
        let cfg = ExecutionConfig {
            worker_threads: 4,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        assert_eq!(ctx.parallel_limit_threshold(), 256);

        let total_rows = 32 * 64;
        // `300` and `1000` straddle batch boundaries unevenly; `99_999` exceeds the input.
        for limit in [300usize, 1000, 99_999] {
            let expected = limit.min(total_rows);
            // Repeat so a scheduling order that loses or double-counts a reservation shows up.
            for attempt in 0..20 {
                let batches = int_spool(32, 64);
                let buffer = Arc::new(ResultBuffer::new());
                let op = LimitOffsetOp::resolved(Some(limit), 0, &ctx);
                assert!(op.supports_parallel());
                let pipeline = Pipeline::new(
                    "parallel_limit",
                    BoxedSource::new(SpoolSource::from_batches(batches)),
                    vec![BoxedOp::new(op)],
                    BoxedSink::new(ResultSink::new(Arc::clone(&buffer))),
                );
                assert_eq!(pipeline.effective_workers(&ctx), 4);
                execute_pipeline(&pipeline, &ctx).unwrap();

                let mut values = collected_int_values(&buffer);
                assert_eq!(
                    values.len(),
                    expected,
                    "limit={limit} attempt={attempt}: wrong row count"
                );
                values.sort_unstable();
                let before = values.len();
                values.dedup();
                assert_eq!(
                    values.len(),
                    before,
                    "limit={limit} attempt={attempt}: duplicate rows emitted"
                );
                assert!(
                    values.iter().all(|v| (0..total_rows as i64).contains(v)),
                    "limit={limit} attempt={attempt}: fabricated row value"
                );
            }
        }
    }

    /// `F-019`: serial mode is still exact, in scan order, and still honors `OFFSET`.
    #[test]
    fn serial_limit_offset_keeps_scan_order() {
        let cfg = ExecutionConfig {
            worker_threads: 4,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let batches = int_spool(32, 64);
        let buffer = Arc::new(ResultBuffer::new());
        // `OFFSET 10` keeps this serial even though the limit is above the threshold.
        let op = LimitOffsetOp::resolved(Some(500), 10, &ctx);
        assert!(!op.supports_parallel());
        let pipeline = Pipeline::new(
            "serial_limit",
            BoxedSource::new(SpoolSource::from_batches(batches)),
            vec![BoxedOp::new(op)],
            BoxedSink::new(ResultSink::new(Arc::clone(&buffer))),
        );
        assert_eq!(pipeline.effective_workers(&ctx), 1);
        execute_pipeline(&pipeline, &ctx).unwrap();

        let values = collected_int_values(&buffer);
        assert_eq!(values, (10..510).collect::<Vec<i64>>());
    }

    #[test]
    fn cte_spool_spills_under_tight_memory_and_cleans_up_on_drop() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 32 * 1024,
            spill_trigger_ratio: 0.5,
            worker_threads: 2,
            target_batch_size: 256,
            ..ExecutionConfig::default()
        };
        let mem = Arc::new(crate::exec::spill::MemoryManager::from_config(&cfg));
        let spill = Arc::new(crate::exec::spill::SpillManager::ephemeral());
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test_with_spill(
            &[],
            &cfg,
            &stats,
            &cancelled,
            Arc::clone(&mem),
            Arc::clone(&spill),
        );

        let batches = int_spool(40, 512);
        {
            let spool_buf = Arc::new(SpoolBuffer::new());
            let pipe = Pipeline::new(
                "cte_spill",
                BoxedSource::new(SpoolSource::from_batches(batches)),
                vec![],
                BoxedSink::new(CteSpoolSink::new(Arc::clone(&spool_buf))),
            );
            execute_pipeline(&pipe, &ctx).unwrap();
            assert!(
                spool_buf.is_spilled(),
                "expected CTE spool to spill to disk"
            );
            assert!(stats.snapshot().bytes_spilled > 0);
            assert!(stats.snapshot().spill_files_created >= 1);

            let source = SpoolSource::new_ordered(Arc::clone(&spool_buf));
            let mut local = source.init_local(&ctx).unwrap();
            let mut vals = Vec::new();
            while let Some(b) = source.next_batch(&mut local, &ctx).unwrap() {
                let a = b
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                vals.extend(a.values().iter().copied());
            }
            vals.sort_unstable();
            assert_eq!(vals, (0..(40 * 512) as i64).collect::<Vec<_>>());
        }
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }
}
