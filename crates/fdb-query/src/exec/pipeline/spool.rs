//! CTE spooling (`SpoolBuffer`, `CteSpoolSink`, `SpoolSource`), `ResultSink`,
//! and stateless/streaming operators (`FilterOp`, `ProjectOp`, `NegateOp`, `LimitOffsetOp`).

use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

#[cfg(test)]
use arrow_array::Array;
use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;

use crate::error::{Error, Result};
use crate::exec::batch::{
    ExecBatch, PrepareStage, StagedBatch, uncovered_batch_bytes, zero_col_record_batch,
};
use crate::exec::pipeline::join::HashJoinState;
use crate::exec::pipeline::{ExecContext, PipelineSink, PipelineSource, VectorizedOp};
use crate::exec::spill::memory::ReservationKind;
use crate::exec::spill::merge::raw_merge_read_bytes;
use crate::exec::spill::run_file::{
    RUN_FIXED_BYTES, spill_schema_bytes, spill_write_row_headroom, spool_max_row_bytes,
};
use crate::exec::spill::workspace::{AdmissionOutcome, RefusalCause, SpillWorkspace};
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, MergeCursor, RunFileReader, RunFileWriter, RunWriteOptions,
    memory::logical_array_bytes,
};
use crate::exec::vec_expr::VecExpr;
use crate::sql::types::append_record_batch_rows;
use crate::types::{DataType, Value, row_bytes};

// =========================================================================
// SpoolBuffer, CteSpoolSink & SpoolSource
// =========================================================================

enum SpoolEntry {
    Staged(StagedBatch),
    Uncharged(ExecBatch),
}

impl SpoolEntry {
    #[inline]
    fn batch(&self) -> &ExecBatch {
        match self {
            SpoolEntry::Staged(s) => s.batch(),
            SpoolEntry::Uncharged(b) => b,
        }
    }

    #[inline]
    fn into_exec_batch(self) -> ExecBatch {
        match self {
            SpoolEntry::Staged(s) => s.into_charged_batch(),
            SpoolEntry::Uncharged(b) => b,
        }
    }
}

struct SpoolStaging {
    batches: Vec<SpoolEntry>,
    staged_bytes: usize,
    /// Spill runs and their protected write workspace. The workspace is funded before any
    /// batch is staged, so moving staged data to disk never needs fresh headroom.
    runs: SequentialSpillRuns,
    /// Whether staged data has moved to `runs`; later batches follow it there (FIFO).
    spilling: bool,
    spill_output: bool,
}

impl SpoolStaging {
    fn new() -> Self {
        Self {
            batches: Vec::new(),
            staged_bytes: 0,
            runs: SequentialSpillRuns::default(),
            spilling: false,
            spill_output: false,
        }
    }

    /// Move every staged batch to disk under the funded workspace, releasing each batch's
    /// charge as soon as it is written.
    fn flush_staged(&mut self, ctx: &ExecContext<'_>) -> Result<()> {
        self.spilling = true;
        for existing in std::mem::take(&mut self.batches) {
            self.runs.append(existing.batch(), "spool_run_index", ctx)?;
            // Drops payload and its exact per-batch reservation together (`F-004`, `F-012`).
            drop(existing);
        }
        self.staged_bytes = 0;
        Ok(())
    }

    /// Fund the write workspace for `batch` before it is retained. When staged data holds the
    /// memory the workspace needs, flush it first under the workspace already held (blocks
    /// are bounded by that workspace) and retry once.
    fn fund_for(&mut self, batch: &ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        if self.runs.ensure_for(batch, ctx)? {
            return Ok(());
        }
        if !self.batches.is_empty() {
            self.flush_staged(ctx)?;
            if self.runs.ensure_for(batch, ctx)? {
                return Ok(());
            }
        }
        Err(self.runs.refusal(batch, ctx))
    }
}

/// Upper bound on one spool block, and so on the protected write workspace it needs. A row
/// wider than this forms its own block, and the workspace grows to cover it.
const SPOOL_WRITE_BLOCK_MAX_BYTES: usize = 64 * 1024;

/// Encoded block bytes a sequential spill writer targets under `limit_bytes`.
fn spool_block_target(limit_bytes: usize) -> usize {
    (limit_bytes / 32).clamp(1024, SPOOL_WRITE_BLOCK_MAX_BYTES)
}

/// Protected write workspace for a sequential spill of `batch`: one encoded block (at least
/// the widest row) with its per-column slices and codec scratch, the first run's fixed charges
/// and its run-list slot, its schema scratch and the mandatory first index entry.
pub(super) fn spool_write_workspace_bytes(batch: &ExecBatch, limit_bytes: usize) -> usize {
    write_workspace_bytes(
        batch.batch.schema_ref(),
        spool_block_target(limit_bytes).max(spool_max_row_bytes(batch)),
    )
}

/// [`spool_write_workspace_bytes`] for any batch of `schema` whose rows fit one target block,
/// with one spare column for weights. Known before the first batch exists.
pub(super) fn spool_schema_workspace_bytes(schema: &SchemaRef, limit_bytes: usize) -> usize {
    write_workspace_bytes(schema, spool_block_target(limit_bytes)).saturating_add(1024)
}

fn write_workspace_bytes(schema: &SchemaRef, block: usize) -> usize {
    let columns = schema.fields().len();
    spill_write_row_headroom(columns, block)
        .saturating_add(columns.saturating_mul(3))
        .saturating_add(spill_schema_bytes(schema))
        .saturating_add(RUN_FIXED_BYTES)
        .saturating_add(1024)
}

/// A sequence of unsorted runs whose combined replay preserves input batch order.
/// Each run has one schema and weight mode, so changes start a new run. Other names of the columns
/// are no change, see [`with_schema_of_run`].
///
/// The runs own one protected [`SpillWorkspace`] sized for the widest row seen so far. Every
/// append, run start, index update and seal runs inside its drain, so a refused allocation on
/// the writer path borrows protected bytes instead of failing. Persistent charges that borrow
/// (index entries, fixed run charges) are re-admitted after the append; when that fails the
/// next [`Self::ensure_for`] reports the shortfall instead of drawing the workspace down.
#[derive(Default)]
pub(super) struct SequentialSpillRuns {
    active: Option<ActiveSpillRun>,
    readers: Vec<Arc<RunFileReader>>,
    workspace: Option<SpillWorkspace>,
    /// Workspace bytes the current schema and widest row require.
    required: usize,
}

/// `batch` with the schema of a run, if only the names of its columns differ, or if the run also
/// allows `NULL`. The branches of a `UNION ALL` have names of their own, and with several workers
/// their batches take turns. Each run costs memory until the query ends, so there must not be one
/// for each turn. Whoever reads the rows finds the columns by position.
fn with_schema_of_run(batch: &ExecBatch, run: &ActiveSpillRun) -> Option<ExecBatch> {
    let schema = batch.batch.schema_ref();
    let (from, to) = (schema.fields(), run.schema.fields());
    let fits = schema != &run.schema
        && batch.weights.is_some() == run.has_weights
        && from.len() == to.len()
        && schema.metadata() == run.schema.metadata()
        && from.iter().zip(to).all(|(from, to)| {
            from.data_type() == to.data_type()
                && from.metadata() == to.metadata()
                && (to.is_nullable() || !from.is_nullable())
        });
    if !fits {
        return None;
    }
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let columns = batch.batch.columns().to_vec();
    let renamed =
        RecordBatch::try_new_with_options(Arc::clone(&run.schema), columns, &rows).ok()?;
    ExecBatch::from_optional_weights(renamed, batch.weights.clone()).ok()
}

struct ActiveSpillRun {
    schema: SchemaRef,
    has_weights: bool,
    writer: RunFileWriter,
}

impl SequentialSpillRuns {
    /// Fund the protected workspace for appending `batch`, recomputing the requirement for a
    /// wider row or a new schema. Refusal changes nothing and returns `Ok(false)`.
    pub(super) fn ensure_for(&mut self, batch: &ExecBatch, ctx: &ExecContext<'_>) -> Result<bool> {
        let required = spool_write_workspace_bytes(batch, ctx.memory_manager().limit_bytes());
        let workspace = self.workspace.get_or_insert_with(|| {
            SpillWorkspace::new(
                &ctx.reserve_memory("sequential_spill_workspace"),
                "sequential_spill_workspace",
            )
        });
        let target = required.max(self.required);
        if workspace.protected_bytes() >= target {
            self.required = target;
            return Ok(true);
        }
        if workspace.ensure(target)? {
            self.required = target;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// The error for an unfunded workspace, recorded as a terminal admission.
    pub(super) fn refusal(&self, batch: &ExecBatch, ctx: &ExecContext<'_>) -> Error {
        let mgr = ctx.memory_manager();
        let target = self
            .required
            .max(spool_write_workspace_bytes(batch, mgr.limit_bytes()));
        let missing = self
            .workspace
            .as_ref()
            .map_or(target, |ws| ws.shortfall(target));
        mgr.trace().record(
            "sequential_spill_workspace",
            ReservationKind::Olap,
            missing,
            mgr.used_bytes(),
            mgr.limit_bytes(),
            mgr.limit_bytes(),
            AdmissionOutcome::Terminal,
            RefusalCause::HardLimit,
        );
        mgr.refusal(missing)
    }

    /// Append `batch` to the open run (starting a new run on a schema or weight-mode change) in
    /// blocks the protected workspace covers. The workspace is funded first; when it cannot
    /// be, nothing is written and the refusal is returned.
    pub(super) fn append(
        &mut self,
        batch: &ExecBatch,
        index_label: &'static str,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let _scope =
            crate::exec::spill::workspace::admission_scope("sequential_spill", index_label);
        if !self.ensure_for(batch, ctx)? {
            return Err(self.refusal(batch, ctx));
        }
        let renamed = (self.active.as_ref()).and_then(|run| with_schema_of_run(batch, run));
        let batch = renamed.as_ref().unwrap_or(batch);
        let block_target = spool_block_target(ctx.memory_manager().limit_bytes());
        let workspace = self.workspace.take().expect("funded above");
        let result = workspace.drain(|| {
            self.writer_for_batch(batch, index_label, ctx)?
                .append_spool_blocks(batch, ctx.stats, block_target)
        });
        let mut workspace = workspace;
        // Persistent charges that borrowed are re-admitted now, or reported by the next
        // `ensure_for`; a failed restore never lets later drains overrun the cap.
        let _ = workspace.restore()?;
        self.workspace = Some(workspace);
        result
    }

    fn writer_for_batch(
        &mut self,
        batch: &ExecBatch,
        index_label: &'static str,
        ctx: &ExecContext<'_>,
    ) -> Result<&mut RunFileWriter> {
        let schema = batch.batch.schema_ref();
        let has_weights = batch.weights.is_some();
        if self
            .active
            .as_ref()
            .is_none_or(|run| &run.schema != schema || run.has_weights != has_weights)
        {
            self.finish_active(ctx)?;
            let mut reservation = ctx.reserve_memory(index_label);
            // Keep the charge with the reader after sealing, including its slot in the
            // run list. Block indexes and the spool lookup table are charged separately.
            reservation.try_grow(RUN_FIXED_BYTES)?;
            let writer = RunFileWriter::create_budgeted_spill(
                ctx.spill_manager(),
                ctx.query_id(),
                Arc::clone(schema),
                RunWriteOptions::unsorted(has_weights),
                ctx.stats,
                reservation,
            )?;
            self.active = Some(ActiveSpillRun {
                schema: Arc::clone(schema),
                has_weights,
                writer,
            });
        }
        Ok(&mut self.active.as_mut().unwrap().writer)
    }

    fn finish_active(&mut self, ctx: &ExecContext<'_>) -> Result<()> {
        if let Some(run) = self.active.take()
            && run.writer.row_count() > 0
        {
            self.readers.push(run.writer.finish(Some(ctx.stats))?);
        }
        Ok(())
    }

    /// Seal the open run under the workspace and release the workspace.
    pub(super) fn finish(mut self, ctx: &ExecContext<'_>) -> Result<Vec<Arc<RunFileReader>>> {
        self.seal(ctx)
    }

    /// Seal the open run under the workspace, which stays funded for later appends.
    pub(super) fn seal(&mut self, ctx: &ExecContext<'_>) -> Result<Vec<Arc<RunFileReader>>> {
        match self.workspace.take() {
            Some(mut workspace) => {
                workspace.drain(|| self.finish_active(ctx))?;
                // A failed restore is reported by the next `ensure_for`.
                let _ = workspace.restore()?;
                self.workspace = Some(workspace);
            }
            None => self.finish_active(ctx)?,
        }
        Ok(std::mem::take(&mut self.readers))
    }

    pub(super) fn has_workspace(&self) -> bool {
        self.workspace.is_some()
    }

    /// Start with a workspace that is already funded instead of asking the manager.
    pub(super) fn adopt_workspace(&mut self, workspace: SpillWorkspace) {
        debug_assert!(self.workspace.is_none());
        self.workspace = Some(workspace);
    }

    /// Lend the idle workspace to `run`, for reading back blocks this sequence wrote.
    pub(super) fn lend<T>(&self, run: impl FnOnce() -> T) -> T {
        match &self.workspace {
            Some(workspace) => workspace.drain(run),
            None => run(),
        }
    }

    #[cfg(test)]
    pub(super) fn protected_bytes(&self) -> usize {
        self.workspace
            .as_ref()
            .map_or(0, SpillWorkspace::protected_bytes)
    }
}

struct SpilledSpool {
    runs: Vec<Arc<RunFileReader>>,
    total_blocks: usize,
    lookup: Option<SpoolBlockLookup>,
}

struct SpoolBlockLookup {
    ends: Vec<usize>,
    _reservation: MemoryReservation,
}

impl SpilledSpool {
    fn new(mut runs: Vec<Arc<RunFileReader>>) -> Self {
        runs.retain(|run| run.row_count() > 0);
        let total_blocks = runs.iter().map(|run| run.block_count()).sum();
        Self {
            runs,
            total_blocks,
            lookup: None,
        }
    }

    fn with_lookup(mut self, ctx: &ExecContext<'_>) -> Result<Self> {
        let mut reservation = ctx.reserve_memory("spool_block_lookup");
        reservation.try_grow(self.runs.len().saturating_mul(size_of::<usize>()))?;
        let mut ends = Vec::with_capacity(self.runs.len());
        let mut end = 0;
        for run in &self.runs {
            end += run.block_count();
            ends.push(end);
        }
        self.lookup = Some(SpoolBlockLookup {
            ends,
            _reservation: reservation,
        });
        Ok(self)
    }

    fn block(&self, mut flat: usize) -> Option<(&RunFileReader, usize)> {
        if flat >= self.total_blocks {
            return None;
        }
        if let Some(lookup) = &self.lookup {
            let run_idx = lookup.ends.partition_point(|&end| end <= flat);
            let start = if run_idx == 0 {
                0
            } else {
                lookup.ends[run_idx - 1]
            };
            return Some((&self.runs[run_idx], flat - start));
        }
        for run in &self.runs {
            if flat < run.block_count() {
                return Some((run, flat));
            }
            flat -= run.block_count();
        }
        None
    }
}

enum SealedSpool {
    /// Small / in-memory fast path: zero disk I/O, O(1) Arc batch cloning where every batch
    /// retains its own [`MemoryReservation`] across independent readers (`F-012`).
    InMemory { batches: Vec<ExecBatch> },
    /// Sequential on-disk `.run` file(s) readable lock-free via `pread`.
    SpilledRuns(SpilledSpool),
    /// Lazy k-way sorted merge over on-disk sorted `.run` files (used by external `Sort`/`TopK`).
    SortedMerge {
        schema: SchemaRef,
        runs: Vec<Arc<RunFileReader>>,
        offset: usize,
        limit: Option<usize>,
    },
    /// Sealed in-memory or spilled spools read one after another without copying them.
    Chain(ChainedSpool),
}

/// Parts of a [`SealedSpool::Chain`]. Each part is sealed `InMemory` or `SpilledRuns` and holds
/// rows. A read position counts batches of an in-memory part and blocks of a spilled one.
struct ChainedSpool {
    parts: Vec<Arc<SpoolBuffer>>,
    /// Read positions before the end of each part.
    ends: Vec<usize>,
    _reservation: MemoryReservation,
}

impl ChainedSpool {
    /// The part holding read position `flat`, and the position within it.
    fn locate(&self, flat: usize) -> Option<(&SpoolBuffer, usize)> {
        let part = self.ends.partition_point(|&end| end <= flat);
        let start = if part == 0 { 0 } else { self.ends[part - 1] };
        self.parts.get(part).map(|p| (p.as_ref(), flat - start))
    }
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
    /// Publish an already admitted frontier without staging a second copy.
    pub(super) fn publish_frontier(&self, batches: Vec<ExecBatch>) {
        assert!(
            self.finalized
                .set(SealedSpool::InMemory { batches })
                .is_ok()
        );
    }
    pub(super) fn from_frontier(batches: Vec<ExecBatch>) -> Self {
        Self {
            staged: Mutex::new(SpoolStaging::new()),
            finalized: OnceLock::from(SealedSpool::InMemory { batches }),
        }
    }

    pub fn new() -> Self {
        Self {
            staged: Mutex::new(SpoolStaging::new()),
            finalized: OnceLock::new(),
        }
    }

    /// Memory held by the in-memory parts of this sealed spool.
    pub(super) fn in_memory_bytes(&self) -> usize {
        let batch_bytes = |batches: &[ExecBatch]| {
            batches
                .iter()
                .map(|b| b.batch.get_array_memory_size())
                .sum::<usize>()
        };
        match self.finalized.get() {
            Some(SealedSpool::InMemory { batches }) => batch_bytes(batches),
            Some(SealedSpool::Chain(chain)) => {
                chain.parts.iter().map(|p| batch_bytes(p.batches())).sum()
            }
            _ => 0,
        }
    }

    /// Write the in-memory parts of this sealed spool to disk, in order, and return the
    /// result. A spool that grows by [`Self::concat`] round after round keeps its parts in
    /// memory otherwise. Each run of adjacent in-memory parts becomes one spilled part, and
    /// parts already on disk are kept as they are, so a row is written at most once.
    pub(super) fn spill_in_memory_parts(
        self: &Arc<Self>,
        ctx: &ExecContext<'_>,
    ) -> Result<Arc<SpoolBuffer>> {
        let parts: Vec<Arc<SpoolBuffer>> = match self.finalized.get() {
            Some(SealedSpool::Chain(chain)) => chain.parts.clone(),
            Some(SealedSpool::InMemory { .. }) => vec![Arc::clone(self)],
            _ => return Ok(Arc::clone(self)),
        };
        let mut out: Vec<Arc<SpoolBuffer>> = Vec::with_capacity(parts.len());
        let mut pending: Option<Arc<SpoolBuffer>> = None;
        for part in parts {
            if let Some(SealedSpool::InMemory { batches }) = part.finalized.get() {
                let spool = pending.get_or_insert_with(|| Arc::new(SpoolBuffer::new()));
                spool.spill_batches(batches.clone(), ctx)?;
                continue;
            }
            if let Some(spool) = pending.take() {
                spool.seal_checked(ctx)?;
                out.push(spool);
            }
            out.push(part);
        }
        if let Some(spool) = pending.take() {
            spool.seal_checked(ctx)?;
            out.push(spool);
        }
        let refs: Vec<&Arc<SpoolBuffer>> = out.iter().collect();
        Self::concat(&refs, 0, ctx)
    }

    /// The sealed spools `parts`, in order, as one spool, without copying any row.
    ///
    /// If every part stays in memory and they hold at most `share_rows` rows together, the
    /// result is an in-memory spool sharing their batches, which [`Self::batches`] can borrow.
    /// Otherwise it is a chain that keeps the parts alive and is read through [`SpoolSource`].
    /// Either way the cost is bounded by `share_rows` or by the number of parts, not by the
    /// rows they hold.
    pub(super) fn concat(
        parts: &[&Arc<SpoolBuffer>],
        share_rows: u64,
        ctx: &ExecContext<'_>,
    ) -> Result<Arc<SpoolBuffer>> {
        let mut leaves: Vec<Arc<SpoolBuffer>> = Vec::new();
        for part in parts {
            match part.finalized.get() {
                Some(SealedSpool::Chain(chain)) => leaves.extend(chain.parts.iter().cloned()),
                Some(SealedSpool::InMemory { .. } | SealedSpool::SpilledRuns(_)) => {
                    if !part.is_empty() {
                        leaves.push(Arc::clone(part));
                    }
                }
                Some(SealedSpool::SortedMerge { .. }) | None => {
                    return Err(Error::SqlExec(
                        "internal error: only sealed unsorted spools can be concatenated".into(),
                    ));
                }
            }
        }
        if leaves.len() <= 1 {
            return Ok(leaves
                .pop()
                .unwrap_or_else(|| Arc::new(Self::from_frontier(Vec::new()))));
        }
        let in_memory = leaves
            .iter()
            .all(|p| matches!(p.finalized.get(), Some(SealedSpool::InMemory { .. })));
        if in_memory && leaves.iter().map(|p| p.total_rows()).sum::<u64>() <= share_rows {
            let batches = leaves
                .iter()
                .flat_map(|p| p.batches().iter().cloned())
                .collect();
            return Ok(Arc::new(Self::from_frontier(batches)));
        }
        let mut reservation = ctx.reserve_memory("spool_chain");
        reservation.try_grow(
            leaves
                .len()
                .saturating_mul(size_of::<usize>() + size_of::<Arc<SpoolBuffer>>()),
        )?;
        let mut ends = Vec::with_capacity(leaves.len());
        let mut end = 0;
        for part in &leaves {
            end += match part.finalized.get() {
                Some(SealedSpool::InMemory { batches }) => batches.len(),
                Some(SealedSpool::SpilledRuns(spilled)) => spilled.total_blocks,
                _ => unreachable!("chain parts are sealed in memory or as spilled runs"),
            };
            ends.push(end);
        }
        Ok(Arc::new(Self {
            staged: Mutex::new(SpoolStaging::new()),
            finalized: OnceLock::from(SealedSpool::Chain(ChainedSpool {
                parts: leaves,
                ends,
                _reservation: reservation,
            })),
        }))
    }

    /// A RAM spool already owns its buffers. A spilled pull must admit one whole
    /// serialized block and its decoded buffers before it can return any rows. A lazy merge
    /// keeps one decoded head per run for as long as it is read. `None` before sealing.
    pub(super) fn probe_read_bytes(&self) -> Option<usize> {
        match self.finalized.get()? {
            SealedSpool::InMemory { .. } => Some(0),
            SealedSpool::SpilledRuns(spilled) => Some(
                spilled
                    .runs
                    .iter()
                    .map(|r| r.max_retained_block_read_bytes())
                    .max()
                    .unwrap_or(0),
            ),
            SealedSpool::SortedMerge {
                schema,
                runs,
                limit,
                ..
            } => Some(if runs.is_empty() || *limit == Some(0) {
                0
            } else {
                raw_merge_read_bytes(runs, schema)
            }),
            SealedSpool::Chain(chain) => chain
                .parts
                .iter()
                .map(|p| p.probe_read_bytes())
                .try_fold(0, |max, bytes| Some(max.max(bytes?))),
        }
    }

    /// Sealed as a lazy sorted merge, which one worker reads in order.
    pub(super) fn is_lazy_merge(&self) -> bool {
        matches!(self.finalized.get(), Some(SealedSpool::SortedMerge { .. }))
    }

    /// True if this sealed spool contains zero rows.
    pub(crate) fn is_empty(&self) -> bool {
        match self.finalized.get() {
            None => true,
            Some(SealedSpool::InMemory { batches }) => batches.iter().all(ExecBatch::is_empty),
            Some(SealedSpool::SpilledRuns(spilled)) => {
                spilled.runs.iter().all(|r| r.row_count() == 0)
            }
            Some(SealedSpool::SortedMerge { runs, limit, .. }) => {
                *limit == Some(0) || runs.iter().all(|r| r.row_count() == 0)
            }
            Some(SealedSpool::Chain(chain)) => chain.parts.iter().all(|p| p.is_empty()),
        }
    }

    /// Exact row count of this sealed spool.
    pub(crate) fn total_rows(&self) -> u64 {
        match self.finalized.get() {
            None => 0,
            Some(SealedSpool::InMemory { batches }) => {
                batches.iter().map(|b| b.num_rows() as u64).sum()
            }
            Some(SealedSpool::SpilledRuns(spilled)) => {
                spilled.runs.iter().map(|r| r.row_count()).sum()
            }
            Some(SealedSpool::SortedMerge {
                runs,
                offset,
                limit,
                ..
            }) => {
                let raw: u64 = runs.iter().map(|r| r.row_count()).sum();
                let after_off = raw.saturating_sub(*offset as u64);
                limit.map_or(after_off, |l| after_off.min(l as u64))
            }
            Some(SealedSpool::Chain(chain)) => chain.parts.iter().map(|p| p.total_rows()).sum(),
        }
    }

    /// Whether a producer has published the spool's final contents.
    #[cfg(test)]
    pub(crate) fn is_sealed(&self) -> bool {
        self.finalized.get().is_some()
    }

    /// Push in-memory batches without spill checking (retained for unit tests / small fast paths).
    pub fn push_batches(&self, batches: Vec<ExecBatch>) {
        if batches.is_empty() {
            return;
        }
        self.staged
            .lock()
            .unwrap()
            .batches
            .extend(batches.into_iter().map(SpoolEntry::Uncharged));
    }

    /// Seal staged in-memory batches without spill checking.
    pub fn seal(&self) {
        let mut st = self.staged.lock().unwrap();
        st.runs = SequentialSpillRuns::default();
        let batches: Vec<ExecBatch> = std::mem::take(&mut st.batches)
            .into_iter()
            .map(SpoolEntry::into_exec_batch)
            .collect();
        st.staged_bytes = 0;
        let _ = self.finalized.set(SealedSpool::InMemory { batches });
    }

    /// Keep output staging off the memory budget of an upstream spill reader.
    pub(crate) fn spill_output(&self) {
        self.staged.lock().unwrap().spill_output = true;
    }

    /// Push one batch under `ctx`'s memory budget, spilling staged batches to ephemeral `.run`
    /// files if the reservation would take usage above `spill_trigger_bytes` or `limit_bytes`.
    pub fn push_batch_checked(&self, batch: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count("spool_rows_written", batch.num_rows());
        let mut batch = batch.compact_sparse_views()?;
        let mut st = self.staged.lock().unwrap();
        // Mandatory: fund the write workspace before retaining `batch` in RAM or on disk.
        st.fund_for(&batch, ctx)?;

        if st.spilling {
            return st.runs.append(&batch, "spool_run_index", ctx);
        }

        if !st.spill_output {
            let template = ctx.reserve_memory("spool_buffer");
            let cap = Some(ctx.memory_manager().spill_trigger_bytes());
            match StagedBatch::prepare(batch, &template, st.staged_bytes, cap)? {
                PrepareStage::Ready {
                    staged,
                    pressure: MemoryPressure::Ok,
                } => {
                    st.staged_bytes = st.staged_bytes.saturating_add(staged.reserved_bytes());
                    st.batches.push(SpoolEntry::Staged(staged));
                    return Ok(());
                }
                PrepareStage::Ready {
                    staged,
                    pressure: MemoryPressure::ShouldSpill,
                } => {
                    // Retain the exact admitted charge while earlier batches flush to disk.
                    batch = staged.into_charged_batch();
                }
                PrepareStage::NeedCapacity {
                    batch: returned, ..
                } => {
                    // The upstream owner keeps its charge while the batch is written.
                    batch = returned;
                }
            }
        }

        st.flush_staged(ctx)?;
        st.runs.append(&batch, "spool_run_index", ctx)
    }

    /// Move every staged batch and then `batches` to disk, in order, releasing each charge as
    /// soon as it is written. Later pushes follow them to disk (FIFO).
    pub(crate) fn spill_batches(
        &self,
        batches: Vec<ExecBatch>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let mut st = self.staged.lock().unwrap();
        for batch in batches {
            if batch.is_empty() {
                continue;
            }
            #[cfg(any(test, feature = "test-hooks"))]
            crate::exec::profile::count("spool_rows_written", batch.num_rows());
            st.fund_for(&batch, ctx)?;
            st.flush_staged(ctx)?;
            st.runs.append(&batch, "spool_run_index", ctx)?;
        }
        Ok(())
    }

    /// Fund this spool's write workspace for `batch` before a producer stages data elsewhere
    /// (CTE worker-local staging), so later flushes never depend on headroom that staging used.
    /// Refusal is an error: an unfunded spool must not retain spillable data.
    pub(crate) fn reserve_write_workspace(
        &self,
        batch: &ExecBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let mut st = self.staged.lock().unwrap();
        if self.finalized.get().is_some() {
            return Ok(());
        }
        st.fund_for(batch, ctx)
    }

    /// Push a slice of batches under `ctx`'s memory budget.
    pub fn push_batches_checked(
        &self,
        batches: Vec<ExecBatch>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        for b in batches {
            self.push_batch_checked(b, ctx)?;
        }
        Ok(())
    }

    /// Finalize staged batches (finishing any open spill writer into `SpilledRuns`).
    pub fn seal_checked(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let mut st = self.staged.lock().unwrap();
        let runs = std::mem::take(&mut st.runs);
        if st.spilling {
            st.batches.clear();
            st.staged_bytes = 0;
            let spilled = SpilledSpool::new(runs.finish(ctx)?).with_lookup(ctx)?;
            let _ = self.finalized.set(SealedSpool::SpilledRuns(spilled));
            return Ok(());
        }
        let batches: Vec<ExecBatch> = std::mem::take(&mut st.batches)
            .into_iter()
            .map(SpoolEntry::into_exec_batch)
            .collect();
        st.staged_bytes = 0;
        let _ = self.finalized.set(SealedSpool::InMemory { batches });
        Ok(())
    }

    /// Seal this spool directly over pre-written immutable `.run` files.
    pub fn seal_spilled_runs(&self, runs: Vec<Arc<RunFileReader>>) {
        self.finalize_spilled_runs(SpilledSpool::new(runs));
    }

    pub(crate) fn seal_spilled_runs_checked(
        &self,
        runs: Vec<Arc<RunFileReader>>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.finalize_spilled_runs(SpilledSpool::new(runs).with_lookup(ctx)?);
        Ok(())
    }

    fn finalize_spilled_runs(&self, spilled: SpilledSpool) {
        {
            let mut st = self.staged.lock().unwrap();
            st.batches.clear();
            st.staged_bytes = 0;
            st.runs = SequentialSpillRuns::default();
            st.spilling = false;
        }
        let _ = self.finalized.set(SealedSpool::SpilledRuns(spilled));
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
            st.staged_bytes = 0;
            st.runs = SequentialSpillRuns::default();
            st.spilling = false;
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

    /// Whether this sealed spool must be read through [`SpoolSource`] rather than borrowed with
    /// [`Self::batches`]: it is backed by on-disk `.run` spill file(s) or is a chain of spools.
    #[inline]
    pub fn is_spilled(&self) -> bool {
        matches!(
            self.finalized.get(),
            Some(
                SealedSpool::SpilledRuns(_)
                    | SealedSpool::SortedMerge { .. }
                    | SealedSpool::Chain(_)
            )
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
    batches: Vec<StagedBatch>,
    staged_bytes: usize,
    template: MemoryReservation,
    /// Whether this worker has asked the shared buffer for its write workspace.
    workspace_requested: bool,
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
            staged_bytes: 0,
            template: ctx.reserve_memory("cte_spool_local"),
            workspace_requested: false,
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
        if !local.workspace_requested {
            self.buffer.reserve_write_workspace(&batch, ctx)?;
            local.workspace_requested = true;
        }
        let cap = Some(ctx.memory_manager().spill_trigger_bytes());
        match StagedBatch::prepare(batch, &local.template, local.staged_bytes, cap)? {
            PrepareStage::Ready {
                staged,
                pressure: MemoryPressure::Ok,
            } => {
                local.staged_bytes = local.staged_bytes.saturating_add(staged.reserved_bytes());
                local.batches.push(staged);
            }
            PrepareStage::Ready {
                staged,
                pressure: MemoryPressure::ShouldSpill,
            } => {
                let pending = staged.into_charged_batch();
                let staged_batches: Vec<ExecBatch> = std::mem::take(&mut local.batches)
                    .into_iter()
                    .map(StagedBatch::into_charged_batch)
                    .collect();
                local.staged_bytes = 0;
                self.buffer.push_batches_checked(staged_batches, ctx)?;
                self.buffer.push_batch_checked(pending, ctx)?;
            }
            PrepareStage::NeedCapacity {
                batch: returned, ..
            } => {
                let staged_batches: Vec<ExecBatch> = std::mem::take(&mut local.batches)
                    .into_iter()
                    .map(StagedBatch::into_charged_batch)
                    .collect();
                local.staged_bytes = 0;
                self.buffer.push_batches_checked(staged_batches, ctx)?;
                self.buffer.push_batch_checked(returned, ctx)?;
            }
        }
        Ok(true)
    }

    fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
        local.staged_bytes
    }

    fn relieve_pressure(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        if local.batches.is_empty() {
            return Ok(0);
        }
        let released = local.staged_bytes;
        let staged: Vec<ExecBatch> = std::mem::take(&mut local.batches)
            .into_iter()
            .map(StagedBatch::into_charged_batch)
            .collect();
        local.staged_bytes = 0;
        // The shared spool spills under its funded workspace and releases each charge.
        self.buffer.spill_batches(staged, ctx)?;
        Ok(released)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        let batches: Vec<ExecBatch> = std::mem::take(&mut local.batches)
            .into_iter()
            .map(StagedBatch::into_charged_batch)
            .collect();
        local.staged_bytes = 0;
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
        cursor: Option<Box<MergeCursor>>,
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
    /// The join this source probes, whose handoff already funds a lazy merge.
    grant: Option<Arc<HashJoinState>>,
}

impl SpoolSource {
    pub fn new(buffer: Arc<SpoolBuffer>) -> Self {
        Self {
            buffer,
            next_idx: AtomicUsize::new(0),
            ordered: false,
            grant: None,
        }
    }

    /// Construct a single-threaded reader that preserves batch order (e.g., after `Sort`/`TopK`).
    pub fn new_ordered(buffer: Arc<SpoolBuffer>) -> Self {
        Self {
            buffer,
            next_idx: AtomicUsize::new(0),
            ordered: true,
            grant: None,
        }
    }

    pub(super) fn with_grant(mut self, join: Option<&Arc<HashJoinState>>) -> Self {
        self.grant = join.cloned();
        self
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
                let granted = self.grant.as_ref().and_then(|join| {
                    join.split_probe_grant(
                        raw_merge_read_bytes(runs, schema),
                        "merge_raw_workspace",
                    )
                });
                let cursor = MergeCursor::new_raw_disk(
                    Arc::clone(schema),
                    runs,
                    ctx.target_batch_size(),
                    ctx.reserve_memory("spool_sorted_merge"),
                    granted,
                )?;
                Ok(SpoolSourceLocal::SortedMerge {
                    cursor: Some(Box::new(cursor)),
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
        crate::exec::pipeline::pressure::acknowledge_current(ctx)?;
        match (self.buffer.finalized.get(), local) {
            (None, _) => Ok(None),
            (Some(SealedSpool::Chain(chain)), _) => {
                let flat = self.next_idx.fetch_add(1, Ordering::Relaxed);
                match chain.locate(flat) {
                    Some((part, pos)) => read_direct(part, pos, ctx),
                    None => Ok(None),
                }
            }
            (Some(SealedSpool::InMemory { .. } | SealedSpool::SpilledRuns(_)), _) => {
                let flat = self.next_idx.fetch_add(1, Ordering::Relaxed);
                read_direct(&self.buffer, flat, ctx)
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
            Some(SealedSpool::SpilledRuns(spilled)) => {
                spilled_parallelism(std::slice::from_ref(spilled), spilled.total_blocks, ctx)
            }
            Some(SealedSpool::Chain(chain)) => {
                let spilled: Vec<&SpilledSpool> = chain
                    .parts
                    .iter()
                    .filter_map(|p| match p.finalized.get() {
                        Some(SealedSpool::SpilledRuns(spilled)) => Some(spilled),
                        _ => None,
                    })
                    .collect();
                let positions = chain.ends.last().copied().unwrap_or(0);
                if spilled.is_empty() {
                    positions.max(1)
                } else {
                    spilled_parallelism(spilled, positions, ctx)
                }
            }
            Some(SealedSpool::SortedMerge { .. }) | None => 1,
        }
    }

    fn is_exhausted(&self, local: &Self::LocalState) -> bool {
        match self.buffer.finalized.get() {
            None => true,
            Some(SealedSpool::InMemory { batches }) => {
                self.next_idx.load(Ordering::Relaxed) >= batches.len()
            }
            Some(SealedSpool::SpilledRuns(spilled)) => {
                self.next_idx.load(Ordering::Relaxed) >= spilled.total_blocks
            }
            Some(SealedSpool::Chain(chain)) => {
                let total = chain.ends.last().copied().unwrap_or(0);
                self.next_idx.load(Ordering::Relaxed) >= total
            }
            Some(SealedSpool::SortedMerge { .. }) => match local {
                SpoolSourceLocal::SortedMerge {
                    cursor,
                    take_remaining,
                    ..
                } => {
                    *take_remaining == Some(0)
                        || cursor.as_ref().is_none_or(|cur| cur.is_exhausted())
                }
                SpoolSourceLocal::Direct => true,
            },
        }
    }
}

/// Read position `flat` of a sealed `InMemory` or `SpilledRuns` spool: a batch or a block.
fn read_direct(
    buffer: &SpoolBuffer,
    flat: usize,
    ctx: &ExecContext<'_>,
) -> Result<Option<ExecBatch>> {
    match buffer.finalized.get() {
        Some(SealedSpool::InMemory { batches }) => Ok(batches.get(flat).cloned()),
        Some(SealedSpool::SpilledRuns(spilled)) => {
            let Some((run, block_idx)) = spilled.block(flat) else {
                return Ok(None);
            };
            crate::exec::pipeline::pressure::read_block_with_relief(
                run,
                block_idx,
                "spool_read_block",
                ctx,
            )
            .map(Some)
        }
        _ => Ok(None),
    }
}

/// Workers that can each hold a block read from `spilled` within the available memory, at most
/// one per read position.
fn spilled_parallelism<'s>(
    spilled: impl IntoIterator<Item = &'s SpilledSpool>,
    positions: usize,
    ctx: &ExecContext<'_>,
) -> usize {
    let per_worker = spilled
        .into_iter()
        .flat_map(|s| s.runs.iter())
        .map(|r| r.max_block_read_bytes())
        .max()
        .unwrap_or(1)
        .saturating_mul(2)
        .max(1);
    (ctx.memory_manager().available_bytes() / per_worker)
        .min(positions)
        .max(1)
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
    /// Each retained batch carries its exact staged reservation (`StagedBatch::into_charged_batch`).
    type LocalState = Vec<ExecBatch>;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(Vec::new())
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
        if !batch.is_empty() {
            let compacted = batch.compact_sparse_views()?;
            let template = ctx.reserve_memory("result_buffer");
            let (staged, _) = StagedBatch::prepare_strict(compacted, &template)?;
            local.push(staged.into_charged_batch());
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            self.buffer.batches.lock().unwrap().clear();
            return Err(Error::Cancelled);
        }
        if !local.is_empty() {
            self.buffer.batches.lock().unwrap().extend(local);
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            self.buffer.batches.lock().unwrap().clear();
            return Err(Error::Cancelled);
        }
        Ok(())
    }
}

/// Convert each final SQL batch to owned values so output rows do not pin spill buffers.
pub(crate) struct RowResultSink {
    pub rows: Arc<Mutex<Vec<Vec<Value>>>>,
    /// Pays for the rows, if the statement keeps an account of them.
    pub memory: Option<Arc<Mutex<MemoryReservation>>>,
}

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
        let before = local.len();
        append_record_batch_rows(&batch.batch, local)?;
        if let Some(memory) = &self.memory {
            let bytes = local[before..].iter().map(row_bytes).sum();
            memory.lock().unwrap().try_grow(bytes)?;
        }
        Ok(true)
    }

    fn combine(&self, mut local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        if !local.is_empty() {
            self.rows.lock().unwrap().append(&mut local);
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
    predicates: Vec<VecExpr>,
    projection: Option<(Vec<usize>, SchemaRef)>,
}

impl FilterOp {
    pub fn new(predicate: VecExpr) -> Self {
        Self::chain(vec![predicate], None)
    }

    pub(super) fn chain(
        predicates: Vec<VecExpr>,
        projection: Option<(Vec<usize>, SchemaRef)>,
    ) -> Self {
        Self {
            predicates,
            projection,
        }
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
        #[cfg(any(test, feature = "test-hooks"))]
        if crate::exec::profile::reference() {
            let mut dense = batch;
            for pred in &self.predicates {
                let mask = pred.eval_bool_mask(&dense.batch, ctx.params)?;
                dense = dense.into_filtered(&mask)?.compact_sparse_views()?;
                if dense.is_empty() {
                    return Ok(true);
                }
            }
            return emit(dense);
        }
        let filtered = crate::exec::selection::sql_filter_project(
            &batch,
            &self.predicates,
            self.projection
                .as_ref()
                .map(|(cols, s)| (cols.as_slice(), s)),
            ctx,
        )?;
        drop(batch);
        if filtered.is_empty() {
            return Ok(true);
        }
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
        if self.exprs.is_empty() {
            let projected =
                zero_col_record_batch(Arc::clone(&self.output_schema), batch.num_rows())?;
            return emit(batch.into_projected(projected));
        }
        let has_computed = self
            .exprs
            .iter()
            .any(|e| !matches!(e, VecExpr::Column { .. }));
        if !has_computed {
            let mut cols = Vec::with_capacity(self.exprs.len());
            for (expr, &ty) in self.exprs.iter().zip(self.output_types.iter()) {
                cols.push(expr.eval_array(&batch.batch, ctx.params, ty)?);
            }
            let projected = RecordBatch::try_new(Arc::clone(&self.output_schema), cols)?;
            return emit(batch.into_projected(projected));
        }

        let _scope = crate::exec::spill::workspace::admission_scope("project", "output");
        // Computed or widening projection: estimate new output bytes per row (probing 1 row for
        // computed varlen columns), chunk within `chunk_budget_bytes(4)`, pre-admit freshly
        // allocated columns, and preserve composable ownership for shared source columns.
        let n = batch.num_rows();
        let has_varlen_computed = self
            .exprs
            .iter()
            .zip(self.output_types.iter())
            .any(|(e, ty)| {
                !matches!(e, VecExpr::Column { .. })
                    && matches!(
                        ty,
                        DataType::VarChar | DataType::VarBytes | DataType::List { .. }
                    )
            });
        let fixed_new_per_row: usize = self
            .exprs
            .iter()
            .zip(self.output_types.iter())
            .filter(|(e, _)| !matches!(e, VecExpr::Column { .. }))
            .map(|(_, ty)| match ty {
                DataType::Bool => 1,
                DataType::Int32 | DataType::Float32 => 4,
                DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => 8,
                DataType::VarChar | DataType::VarBytes | DataType::List { .. } => 16,
            })
            .sum();
        let byte_budget = ctx.op_context().chunk_budget_bytes(4);
        let mut per_row_est =
            if has_varlen_computed && n > 1 && !self.exprs.iter().any(VecExpr::has_udf) {
                // Never execute native code as a size probe. Actual bytes adjust later chunks.
                let probe_batch = batch.batch.slice(0, 1);
                let mut probe_new_bytes = 0usize;
                for (expr, &ty) in self.exprs.iter().zip(self.output_types.iter()) {
                    if !matches!(expr, VecExpr::Column { .. }) {
                        let arr = expr.eval_array(&probe_batch, ctx.params, ty)?;
                        probe_new_bytes =
                            probe_new_bytes.saturating_add(logical_array_bytes(arr.as_ref()));
                    }
                }
                probe_new_bytes.max(fixed_new_per_row).max(1)
            } else {
                fixed_new_per_row.max(1)
            };
        let mut chunk_rows = (byte_budget / per_row_est)
            .clamp(1, n)
            .min(ctx.target_batch_size().max(1));
        // Passthrough columns of an input without an owner are charged to the output as whole
        // retained buffers, whatever the chunk length: admit that fixed part with every chunk.
        let passthrough: Vec<usize> = self
            .exprs
            .iter()
            .filter_map(|e| match e {
                VecExpr::Column { index, .. } => Some(*index),
                _ => None,
            })
            .collect();
        let fixed_uncovered = if passthrough.is_empty() && batch.weights.is_none() {
            0
        } else {
            uncovered_batch_bytes(
                &batch.batch.project(&passthrough)?,
                batch.weights.as_ref(),
                &batch.owner_groups(),
            )
        };

        let mut batch_opt = Some(batch);
        let mut offset = 0usize;
        while offset < n {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let mut len = (n - offset).min(chunk_rows);
            let mut proj_res = ctx.reserve_memory("project_output");
            loop {
                let est = fixed_uncovered.saturating_add(per_row_est.saturating_mul(len));
                match proj_res.try_grow(est) {
                    Ok(_) => break,
                    Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                        len = (len / 2).max(1);
                        chunk_rows = len;
                    }
                    Err(Error::MemoryLimitExceeded { .. }) => {
                        crate::exec::pipeline::pressure::request_relief(&mut proj_res, est, ctx)?;
                        break;
                    }
                    Err(err) => return Err(err),
                }
            }
            // Move `batch` on the single- or final-chunk path so sole-owner `Charged` batches
            // keep `Arc::strong_count == 1` when emitted synchronously downstream.
            let sub = if offset + len == n {
                let full = batch_opt.take().unwrap();
                if offset == 0 {
                    full
                } else {
                    full.slice_owned(offset, len)
                }
            } else {
                batch_opt.as_ref().unwrap().slice(offset, len)
            };
            let mut cols = Vec::with_capacity(self.exprs.len());
            for (expr, &ty) in self.exprs.iter().zip(self.output_types.iter()) {
                cols.push(
                    expr.eval_array(&sub.batch, ctx.params, ty)
                        .map_err(|e| crate::exec::udf::map_row(e, |i| offset + i))?,
                );
            }
            let projected = RecordBatch::try_new(Arc::clone(&self.output_schema), cols)?;
            let actual_uncovered = sub.uncovered_output_bytes(&projected, sub.weights.as_ref());
            let observed_per_row = actual_uncovered.div_ceil(len.max(1));
            if observed_per_row > per_row_est {
                per_row_est = observed_per_row;
                chunk_rows = (byte_budget / per_row_est.max(1)).clamp(1, chunk_rows);
            }
            if actual_uncovered > proj_res.reserved() {
                let more = actual_uncovered - proj_res.reserved();
                if proj_res.try_grow(more).is_err() {
                    crate::exec::pipeline::pressure::request_relief(&mut proj_res, more, ctx)?;
                }
            } else {
                proj_res.shrink(proj_res.reserved() - actual_uncovered);
            }
            let out = sub.into_projected_with_reservation(projected, Some(proj_res));
            if !emit(out)? {
                return Ok(false);
            }
            offset += len;
        }
        Ok(true)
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
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if batch.is_empty() {
            return Ok(true);
        }
        let w_bytes = batch.num_rows().saturating_mul(size_of::<i64>());
        let mut w_res = ctx.reserve_memory("negate_weights");
        w_res.try_grow(w_bytes)?;
        emit(batch.negate_owned_with_reservation(Some(w_res))?)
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
    /// The rows after which it ends the pipeline. `None` if it only has an offset.
    pub(crate) fn rows_to_read(&self) -> Option<usize> {
        self.limit.map(|limit| limit.saturating_add(self.offset))
    }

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
            batch.slice_owned(start, take_len).compact_sparse_views()?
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
        // Reserve `min(n, remaining)` rows. `try_update` fails only when the closure
        // returns `None`, i.e. the budget is already exhausted.
        let reserved =
            match budget
                .remaining
                .try_update(Ordering::AcqRel, Ordering::Acquire, |rem| {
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
            batch.slice_owned(0, reserved).compact_sparse_views()?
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
    fn spilled_spool_preserves_schema_and_weight_changes_in_order_and_in_parallel() {
        for starts_weighted in [false, true] {
            let cfg = ExecutionConfig {
                memory_limit_bytes: 256 * 1024,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let spool = Arc::new(SpoolBuffer::new());
            let layouts = [
                (starts_weighted, false),
                (!starts_weighted, false),
                (!starts_weighted, false),
                (!starts_weighted, true),
                (starts_weighted, true),
                (!starts_weighted, false),
            ];
            let batches: Vec<_> = layouts
                .into_iter()
                .enumerate()
                .map(|(i, (weighted, nullable))| {
                    let schema = arrow_schema_from_types(&[
                        ("id", DataType::Int64, false),
                        ("value", DataType::Int64, nullable),
                    ]);
                    let value = if nullable {
                        Value::Null
                    } else {
                        Value::Int64(8)
                    };
                    let row = vec![vec![Value::Int64(i as i64), value]];
                    let batch = rows_to_record_batch(&schema, &row).unwrap();
                    if weighted {
                        let weight = match i {
                            5 => 1,
                            _ if i % 2 == 0 => -3,
                            _ => 2,
                        };
                        ExecBatch::with_weights(batch, Int64Array::from(vec![weight])).unwrap()
                    } else {
                        ExecBatch::new(batch)
                    }
                })
                .collect();

            spool.push_batch_checked(batches[0].clone(), &ctx).unwrap();
            spool.spill_output();
            for batch in &batches[1..] {
                spool.push_batch_checked(batch.clone(), &ctx).unwrap();
            }
            spool.seal_checked(&ctx).unwrap();
            assert!(spool.is_spilled());
            assert_eq!(ctx.spill_manager().active_file_count(), 5);

            let Some(SealedSpool::SpilledRuns(spilled)) = spool.finalized.get() else {
                panic!("expected spilled runs");
            };
            let prewritten = Arc::new(SpoolBuffer::new());
            let prewritten_checked = Arc::new(SpoolBuffer::new());
            let used = ctx.memory_manager().used_bytes();
            prewritten.seal_spilled_runs(spilled.runs.clone());
            prewritten_checked
                .seal_spilled_runs_checked(spilled.runs.clone(), &ctx)
                .unwrap();
            assert_eq!(
                ctx.memory_manager().used_bytes() - used,
                spilled.runs.len() * size_of::<usize>(),
            );

            for buffer in [&spool, &prewritten, &prewritten_checked] {
                let ordered = SpoolSource::new_ordered(Arc::clone(buffer));
                let mut local = ordered.init_local(&ctx).unwrap();
                for expected in &batches {
                    let actual = ordered.next_batch(&mut local, &ctx).unwrap().unwrap();
                    assert_eq!(actual.batch, expected.batch);
                    assert_eq!(actual.schema(), expected.schema());
                    assert_eq!(actual.weights_slice(), expected.weights_slice());
                }
                assert!(ordered.next_batch(&mut local, &ctx).unwrap().is_none());
            }
            drop(prewritten_checked);
            drop(prewritten);

            let parallel = SpoolSource::new(Arc::clone(&spool));
            let start = std::sync::Barrier::new(3);
            let mut replayed = std::thread::scope(|scope| {
                let readers: Vec<_> = (0..3)
                    .map(|_| {
                        scope.spawn(|| {
                            let mut local = parallel.init_local(&ctx).unwrap();
                            let mut replayed = Vec::new();
                            start.wait();
                            while let Some(batch) = parallel.next_batch(&mut local, &ctx).unwrap() {
                                replayed.push(batch);
                            }
                            replayed
                        })
                    })
                    .collect();
                readers
                    .into_iter()
                    .flat_map(|reader| reader.join().unwrap())
                    .collect::<Vec<_>>()
            });
            replayed.sort_by_key(|batch| {
                batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0)
            });
            assert_eq!(replayed.len(), batches.len());
            for (actual, expected) in replayed.into_iter().zip(batches) {
                assert_eq!(actual.batch, expected.batch);
                assert_eq!(actual.schema(), expected.schema());
                assert_eq!(actual.weights_slice(), expected.weights_slice());
            }

            drop(parallel);
            drop(spool);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }
    }

    /// The branches of a `UNION ALL` take turns, and name their columns differently.
    #[test]
    fn batches_that_differ_in_names_share_one_file() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let spool = Arc::new(SpoolBuffer::new());
        spool.spill_output();
        let batch = |i: i64| {
            let names = [["u", "v"], ["b", "a"]][i as usize % 2];
            // The first file allows `NULL`, so it also takes columns that do not.
            let schema = arrow_schema_from_types(&[
                (names[0], DataType::Int64, i % 2 == 0),
                (names[1], DataType::Int64, true),
            ]);
            let rows = vec![vec![Value::Int64(i), Value::Null]];
            rows_to_record_batch(&schema, &rows).unwrap()
        };
        for i in 0..50 {
            spool
                .push_batch_checked(ExecBatch::new(batch(i)), &ctx)
                .unwrap();
        }
        // Another type does need a file of its own.
        let text = arrow_schema_from_types(&[
            ("u", DataType::VarChar, true),
            ("v", DataType::Int64, true),
        ]);
        let text = rows_to_record_batch(&text, &[vec![Value::VarChar("x".into()), Value::Null]]);
        spool
            .push_batch_checked(ExecBatch::new(text.unwrap()), &ctx)
            .unwrap();
        spool.seal_checked(&ctx).unwrap();
        assert_eq!(ctx.spill_manager().active_file_count(), 2);

        let source = SpoolSource::new_ordered(Arc::clone(&spool));
        let mut local = source.init_local(&ctx).unwrap();
        for i in 0..50 {
            let found = source.next_batch(&mut local, &ctx).unwrap().unwrap();
            assert_eq!(found.batch.columns(), batch(i).columns());
        }
        let found = source.next_batch(&mut local, &ctx).unwrap().unwrap();
        assert_eq!(
            found.schema().field(0).data_type(),
            &arrow_schema::DataType::Utf8View
        );
        assert!(source.next_batch(&mut local, &ctx).unwrap().is_none());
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
            assert_eq!(stats.snapshot().spill_files_created, 1);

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

    /// A flush must not need memory beyond what the spool admitted before staging: once
    /// staged batches and other consumers fill the limit, the pre-admitted write workspace
    /// still lets the spool move its staged data to disk and release it.
    #[test]
    fn cte_spool_flushes_staged_batches_when_memory_is_full() {
        let cfg = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            ..ExecutionConfig::default()
        };
        let schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("part", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("pad", arrow_schema::DataType::Utf8View, false),
        ]));
        let pad = "p".repeat(512);
        let make = |start: i64| {
            let ids: Vec<i64> = (start..start + 64).collect();
            let parts: Vec<i64> = ids.iter().map(|id| id % 7).collect();
            let pads: Vec<&str> = ids.iter().map(|_| pad.as_str()).collect();
            ExecBatch::new(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(ids)) as arrow_array::ArrayRef,
                        Arc::new(Int64Array::from(parts)),
                        Arc::new(StringViewArray::from(pads)),
                    ],
                )
                .unwrap(),
            )
        };
        for with_workspace in [true, false] {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let buffer = Arc::new(SpoolBuffer::new());
            let sink = CteSpoolSink::new(Arc::clone(&buffer));
            let mut local = sink.init_local(&ctx).unwrap();
            // The positive control stages the same data without asking for a workspace.
            local.workspace_requested = !with_workspace;
            for i in 0..3 {
                assert!(sink.consume(make(i * 64), &mut local, &ctx).unwrap());
            }
            assert_eq!(buffer.staged.lock().unwrap().batches.len(), 0);
            let mut competing = ctx.reserve_memory("test_competing");
            competing
                .try_grow(ctx.memory_manager().available_bytes())
                .unwrap();
            // Every staged batch is already charged, so handing them over and spilling them
            // needs only the writer's scratch.
            buffer.staged.lock().unwrap().spill_output = true;
            let result = sink.combine(local, &ctx);
            if !with_workspace {
                assert!(
                    matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                    "the control must need fresh write scratch: {result:?}"
                );
                drop(competing);
                drop(sink);
                drop(buffer);
                assert_eq!(ctx.memory_manager().used_bytes(), 0);
                continue;
            }
            result.unwrap();
            drop(competing);
            sink.finalize(&ctx).unwrap();
            assert!(buffer.is_spilled());
            let rows: usize = match buffer.finalized.get().unwrap() {
                SealedSpool::SpilledRuns(spilled) => spilled
                    .runs
                    .iter()
                    .map(|run| run.row_count() as usize)
                    .sum(),
                _ => unreachable!(),
            };
            assert_eq!(rows, 192);
            assert_eq!(buffer.staged.lock().unwrap().runs.protected_bytes(), 0);
            drop(sink);
            drop(buffer);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }
    }

    fn spill_ctx_parts(
        limit: usize,
    ) -> (
        ExecutionConfig,
        Arc<crate::exec::spill::MemoryManager>,
        Arc<crate::exec::spill::SpillManager>,
    ) {
        let cfg = ExecutionConfig {
            memory_limit_bytes: limit,
            spill_trigger_ratio: 0.5,
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let mem = Arc::new(crate::exec::spill::MemoryManager::from_config(&cfg));
        (
            cfg,
            mem,
            Arc::new(crate::exec::spill::SpillManager::ephemeral()),
        )
    }

    /// Rows `start..start + n` with a `width`-byte payload, optionally weighted.
    fn padded_batch(start: i64, n: i64, width: usize, weighted: bool) -> ExecBatch {
        let schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("pad", arrow_schema::DataType::Utf8View, false),
        ]));
        let ids: Vec<i64> = (start..start + n).collect();
        let pad = "w".repeat(width);
        let pads: Vec<&str> = ids.iter().map(|_| pad.as_str()).collect();
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)) as arrow_array::ArrayRef,
                Arc::new(StringViewArray::from(pads)),
            ],
        )
        .unwrap();
        if weighted {
            ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; n as usize])).unwrap()
        } else {
            ExecBatch::new(rb)
        }
    }

    fn sealed_ids(buffer: &Arc<SpoolBuffer>, ctx: &ExecContext<'_>) -> Vec<i64> {
        let source = SpoolSource::new_ordered(Arc::clone(buffer));
        let mut local = source.init_local(ctx).unwrap();
        let mut ids = Vec::new();
        while let Some(b) = source.next_batch(&mut local, ctx).unwrap() {
            let a = b
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            ids.extend(a.values().iter().copied());
        }
        ids
    }

    /// A spool whose write workspace cannot be funded must refuse the batch before retaining
    /// it, instead of staging with an empty workspace and failing at the first flush.
    #[test]
    fn spool_refuses_first_batch_when_its_write_workspace_cannot_be_funded() {
        let (cfg, mem, spill) = spill_ctx_parts(256 * 1024);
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
        let batch = padded_batch(0, 8, 64, false);
        let need = spool_write_workspace_bytes(&batch, mem.limit_bytes());
        let mut competing = ctx.reserve_memory("test_competing");
        competing
            .try_grow(mem.available_bytes() - need + 1)
            .unwrap();
        let before = mem.used_bytes();
        for buffer in [Arc::new(SpoolBuffer::new()), {
            let b = Arc::new(SpoolBuffer::new());
            b.spill_output();
            b
        }] {
            let err = buffer.push_batch_checked(batch.clone(), &ctx).unwrap_err();
            assert!(matches!(err, Error::MemoryLimitExceeded { .. }), "{err:?}");
            let st = buffer.staged.lock().unwrap();
            assert!(st.batches.is_empty() && !st.spilling);
            assert_eq!(st.runs.protected_bytes(), 0);
            drop(st);
            assert_eq!(mem.used_bytes(), before);
            assert_eq!(spill.active_file_count(), 0);
        }
        assert_eq!(mem.admission_outcome_count(AdmissionOutcome::Terminal), 2);
        // One byte more and the same batch is accepted, then sealed and replayed.
        competing.shrink(1);
        let buffer = Arc::new(SpoolBuffer::new());
        buffer.spill_output();
        buffer.push_batch_checked(batch.clone(), &ctx).unwrap();
        drop(competing);
        buffer.seal_checked(&ctx).unwrap();
        assert!(buffer.is_spilled());
        assert_eq!(sealed_ids(&buffer, &ctx), (0..8).collect::<Vec<_>>());
        drop(buffer);
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    /// Wider rows and weight-mode changes recompute the workspace; staged and spilled batches
    /// replay in FIFO order; dropping a spool mid-spill leaves no files or charges behind.
    #[test]
    fn spool_grows_its_workspace_for_wider_rows_and_keeps_fifo_across_ram_and_disk() {
        let (cfg, mem, spill) = spill_ctx_parts(512 * 1024);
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
        let buffer = Arc::new(SpoolBuffer::new());
        let narrow = padded_batch(0, 16, 32, false);
        buffer.push_batch_checked(narrow, &ctx).unwrap();
        let narrow_ws = buffer.staged.lock().unwrap().runs.protected_bytes();
        assert!(narrow_ws > 0);
        assert!(!buffer.staged.lock().unwrap().spilling);
        // A row wider than the block target needs a larger workspace.
        let wide = padded_batch(16, 2, 96 * 1024, false);
        buffer.push_batch_checked(wide, &ctx).unwrap();
        let wide_ws = buffer.staged.lock().unwrap().runs.protected_bytes();
        assert!(
            wide_ws > narrow_ws && wide_ws > 96 * 1024,
            "{wide_ws} vs {narrow_ws}"
        );
        // Fill RAM until the spool spills, switching weight mode midway.
        let mut next = 18;
        for i in 0..40 {
            buffer
                .push_batch_checked(padded_batch(next, 64, 256, i >= 20), &ctx)
                .unwrap();
            next += 64;
        }
        assert!(buffer.staged.lock().unwrap().spilling);
        assert!(mem.peak_bytes() <= mem.limit_bytes());
        buffer.seal_checked(&ctx).unwrap();
        assert!(buffer.is_spilled());
        assert!(
            stats.snapshot().spill_files_created >= 2,
            "weight change starts a run"
        );
        assert_eq!(sealed_ids(&buffer, &ctx), (0..next).collect::<Vec<_>>());
        drop(buffer);
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);

        // Early drop while spilling.
        let buffer = Arc::new(SpoolBuffer::new());
        buffer.spill_output();
        for i in 0..4 {
            buffer
                .push_batch_checked(padded_batch(i * 64, 64, 256, false), &ctx)
                .unwrap();
        }
        assert!(spill.active_file_count() > 0);
        drop(buffer);
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    /// With staged batches holding the memory a wider row's workspace needs, the spool flushes
    /// them under the workspace it already holds and then funds the larger one.
    #[test]
    fn spool_flushes_staged_batches_to_fund_a_wider_workspace() {
        let (cfg, mem, spill) = spill_ctx_parts(512 * 1024);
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
        let buffer = Arc::new(SpoolBuffer::new());
        for i in 0..8 {
            buffer
                .push_batch_checked(padded_batch(i * 16, 16, 512, false), &ctx)
                .unwrap();
        }
        assert!(!buffer.staged.lock().unwrap().spilling);
        let staged = buffer.staged.lock().unwrap().staged_bytes;
        let mut competing = ctx.reserve_memory("test_competing");
        competing.try_grow(mem.available_bytes()).unwrap();
        // The wider workspace fits only once the staged bytes are released.
        let wide = padded_batch(128, 1, staged / 2, false);
        buffer.push_batch_checked(wide, &ctx).unwrap();
        assert!(buffer.staged.lock().unwrap().spilling);
        drop(competing);
        buffer.seal_checked(&ctx).unwrap();
        assert_eq!(sealed_ids(&buffer, &ctx), (0..129).collect::<Vec<_>>());
        assert!(mem.peak_bytes() <= mem.limit_bytes());
        drop(buffer);
        assert_eq!(mem.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    /// A sink that retains every batch until asked to relieve pressure.
    struct HoardingSink {
        relieves: AtomicUsize,
        rows: AtomicUsize,
        relief: bool,
    }

    impl PipelineSink for HoardingSink {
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
            assert!(batch.is_charged_or_pinned());
            self.rows.fetch_add(batch.num_rows(), Ordering::Relaxed);
            local.push(batch);
            Ok(true)
        }

        fn combine(&self, _local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }

        fn finalize(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }

        fn relieve_pressure(
            &self,
            local: &mut Self::LocalState,
            _ctx: &ExecContext<'_>,
        ) -> Result<usize> {
            if !self.relief || local.is_empty() {
                return Ok(0);
            }
            self.relieves.fetch_add(1, Ordering::Relaxed);
            let released = local
                .iter()
                .map(crate::exec::spill::exec_batch_memory_bytes)
                .sum();
            local.clear();
            Ok(released)
        }
    }

    /// A single-worker widening projection feeding a sink that holds memory: the projection
    /// asks the sink to relieve pressure instead of waiting for a release that cannot come
    /// from another worker. Without relief the same pipeline fails with the hard limit.
    #[test]
    fn single_worker_projection_relieves_its_full_sink_instead_of_waiting() {
        let schema: SchemaRef =
            Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "pad",
                arrow_schema::DataType::Utf8View,
                false,
            )]));
        let pad = "q".repeat(1024);
        let batches: Vec<ExecBatch> = (0..8)
            .map(|_| {
                let pads: Vec<&str> = (0..64).map(|_| pad.as_str()).collect();
                ExecBatch::new(
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![Arc::new(StringViewArray::from(pads)) as arrow_array::ArrayRef],
                    )
                    .unwrap(),
                )
            })
            .collect();
        for relief in [true, false] {
            let cfg = ExecutionConfig {
                memory_limit_bytes: 384 * 1024,
                worker_threads: 1,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let column = BoundExpr::ColumnRef {
                index: 0,
                name: "pad".into(),
                data_type: DataType::VarChar,
            };
            let doubled = VecExpr::from_bound(&BoundExpr::Binary {
                left: Box::new(column.clone()),
                op: BinaryOp::Concat,
                right: Box::new(column),
            });
            let sink = Arc::new(HoardingSink {
                relieves: AtomicUsize::new(0),
                rows: AtomicUsize::new(0),
                relief,
            });
            struct Shared(Arc<HoardingSink>);
            impl PipelineSink for Shared {
                type LocalState = Vec<ExecBatch>;
                fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
                    self.0.init_local(ctx)
                }
                fn consume(
                    &self,
                    batch: ExecBatch,
                    local: &mut Self::LocalState,
                    ctx: &ExecContext<'_>,
                ) -> Result<bool> {
                    self.0.consume(batch, local, ctx)
                }
                fn combine(&self, local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
                    self.0.combine(local, ctx)
                }
                fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
                    self.0.finalize(ctx)
                }
                fn relieve_pressure(
                    &self,
                    local: &mut Self::LocalState,
                    ctx: &ExecContext<'_>,
                ) -> Result<usize> {
                    self.0.relieve_pressure(local, ctx)
                }
            }
            let pipe = Pipeline::new(
                "project_into_full_sink",
                BoxedSource::new(SpoolSource::from_batches(batches.clone())),
                vec![BoxedOp::new(ProjectOp::new(
                    vec![doubled],
                    arrow_schema_from_types(&[("pad2", DataType::VarChar, false)]),
                    vec![DataType::VarChar],
                ))],
                BoxedSink::new(Shared(Arc::clone(&sink))),
            );
            let started = std::time::Instant::now();
            let result = execute_pipeline(&pipe, &ctx);
            let mem = ctx.memory_manager();
            if relief {
                result.unwrap();
                assert_eq!(sink.rows.load(Ordering::Relaxed), 8 * 64);
                assert!(sink.relieves.load(Ordering::Relaxed) > 0);
                assert!(mem.admission_outcome_count(AdmissionOutcome::FallbackSucceeded) > 0);
                assert!(mem.peak_bytes() <= mem.limit_bytes());
                // No timed wait: relief succeeds on the first refusal.
                assert!(started.elapsed() < std::time::Duration::from_millis(900));
            } else {
                assert!(
                    matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                    "{result:?}"
                );
                assert_eq!(sink.relieves.load(Ordering::Relaxed), 0);
            }
            drop(pipe);
            assert_eq!(mem.used_bytes(), 0);
        }
    }

    #[test]
    fn four_worker_projection_relieves_a_siblings_sink() {
        use std::sync::{Barrier, Condvar};

        let schema = arrow_schema_from_types(&[("pad", DataType::VarChar, false)]);
        let make_batch = |byte: &str, count: usize| {
            let values = [vec![Value::VarChar(byte.repeat(count))]];
            ExecBatch::new(rows_to_record_batch(&schema, &values).unwrap())
        };
        let input = [make_batch("x", 32 * 1024), make_batch("y", 4096)];
        let output = Arc::new(Mutex::new(Vec::new()));
        let releases = Arc::new(AtomicUsize::new(0));

        struct Source {
            scheduler: AtomicUsize,
            ready: Barrier,
            charged: (Mutex<Option<MemoryReservation>>, Condvar),
            input: [ExecBatch; 2],
        }

        impl PipelineSource for Source {
            type LocalState = (usize, bool);

            fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
                Ok((self.scheduler.fetch_add(1, Ordering::Relaxed), false))
            }

            fn next_batch(
                &self,
                local: &mut Self::LocalState,
                ctx: &ExecContext<'_>,
            ) -> Result<Option<ExecBatch>> {
                let (worker, emitted) = local;
                if !*emitted {
                    self.ready.wait();
                    *emitted = true;
                    if *worker == 0 {
                        return Ok(Some(self.input[0].clone()));
                    }
                    if *worker == 1 {
                        let lock = self.charged.0.lock().unwrap();
                        let lock = self
                            .charged
                            .1
                            .wait_while(lock, |held| held.is_none())
                            .unwrap();
                        assert!(lock.as_ref().unwrap().reserved() > 0);
                        return Ok(Some(self.input[1].clone()));
                    }
                } else if *worker == 0 {
                    let mut held = ctx.memory_manager().reserve("competitor", None);
                    held.try_grow(held.available_bytes())?;
                    assert!(held.try_grow(1).is_err());
                    *self.charged.0.lock().unwrap() = Some(held);
                    self.charged.1.notify_one();
                    ctx.relief_registry().wait_for_posted_request();
                }
                Ok(None)
            }

            fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
                4
            }
        }

        struct Sink {
            output: Arc<Mutex<Vec<Vec<Value>>>>,
            releases: Arc<AtomicUsize>,
        }

        impl PipelineSink for Sink {
            type LocalState = Vec<ExecBatch>;

            fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
                Ok(Vec::new())
            }

            fn consume(
                &self,
                batch: ExecBatch,
                local: &mut Self::LocalState,
                _: &ExecContext<'_>,
            ) -> Result<bool> {
                batch.append_rows(&mut self.output.lock().unwrap())?;
                local.push(batch);
                Ok(true)
            }

            fn combine(&self, _: Self::LocalState, _: &ExecContext<'_>) -> Result<()> {
                Ok(())
            }

            fn finalize(&self, _: &ExecContext<'_>) -> Result<()> {
                Ok(())
            }

            fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
                local
                    .iter()
                    .map(crate::exec::spill::exec_batch_memory_bytes)
                    .sum()
            }

            fn relieve_pressure(
                &self,
                local: &mut Self::LocalState,
                _: &ExecContext<'_>,
            ) -> Result<usize> {
                let bytes = self.relievable_bytes(local);
                if bytes > 0 {
                    self.releases.fetch_add(1, Ordering::Relaxed);
                    local.clear();
                }
                Ok(bytes)
            }
        }

        let config = ExecutionConfig {
            memory_limit_bytes: 256 * 1024,
            worker_threads: 4,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let column = BoundExpr::ColumnRef {
            index: 0,
            name: "pad".into(),
            data_type: DataType::VarChar,
        };
        let doubled = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(column.clone()),
            op: BinaryOp::Concat,
            right: Box::new(column),
        });
        let pipeline = Pipeline::new(
            "projection_sibling_relief",
            BoxedSource::new(Source {
                scheduler: AtomicUsize::new(0),
                ready: Barrier::new(4),
                charged: (Mutex::new(None), Condvar::new()),
                input,
            }),
            vec![BoxedOp::new(ProjectOp::new(
                vec![doubled],
                schema,
                vec![DataType::VarChar],
            ))],
            BoxedSink::new(Sink {
                output: Arc::clone(&output),
                releases: Arc::clone(&releases),
            }),
        );
        execute_pipeline(&pipeline, &ctx).unwrap();
        let rows = output.lock().unwrap();
        assert_eq!(
            rows.as_slice(),
            [
                vec![Value::VarChar("x".repeat(64 * 1024))],
                vec![Value::VarChar("y".repeat(8192))],
            ]
        );
        assert_eq!(releases.load(Ordering::Relaxed), 1);
        drop(pipeline);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
    }
}
