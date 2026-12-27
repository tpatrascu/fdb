use super::*;
use crate::exec::spill::workspace::{active_loan_balance, refill_active_loans};

/// Sort `batches` and write a run. Only empty input produces no run.
pub(super) fn flush_sorted_run(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    batches: &[ExecBatch],
    ctx: &ExecContext<'_>,
) -> Result<Option<Arc<RunFileReader>>> {
    if batches.is_empty() {
        return Ok(None);
    }
    let mut workspace = ctx.reserve_memory("sort_run_workspace");
    if batches.len() > 1 {
        workspace.try_grow(batch_bytes(batches))?;
    }
    let full = concat_exec_batches(schema, batches)?;
    let n = full.num_rows();
    if n == 0 {
        return Ok(None);
    }
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let chunk = ctx.target_batch_size();
    let has_weights = full.weights.is_some();

    let mut metadata = ctx.reserve_memory("sort_run_index");
    metadata.try_grow(RUN_FIXED_BYTES)?;
    if keys.is_empty() {
        let opts = RunWriteOptions::unsorted(has_weights);
        let mut writer = RunFileWriter::create_budgeted_spill(
            ctx.spill_manager(),
            ctx.query_id(),
            Arc::clone(schema),
            opts,
            ctx.stats,
            metadata,
        )?;
        let mut offset = 0usize;
        while offset < n {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let len = (n - offset).min(chunk);
            let slice = full.slice(offset, len);
            writer.append_bounded(&slice, None, ctx.stats)?;
            offset += len;
        }
        return Ok(Some(writer.finish(Some(ctx.stats))?));
    }

    let mut key_memory = ctx.reserve_memory("sort_run_keys");
    let row_keys = keys.encode(&full.batch, ctx.params, &mut key_memory)?;
    let n_u32 = checked_row_count_u32(n, "external sort flush")?;
    workspace.try_grow(n.saturating_mul(2 * size_of::<u32>()))?;
    let mut indices: Vec<u32> = (0..n_u32).collect();
    sort_by_keys(&mut indices, &row_keys)?;
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let opts = RunWriteOptions::sorted(keys.dirs(), has_weights);
    let mut writer = RunFileWriter::create_budgeted_spill(
        ctx.spill_manager(),
        ctx.query_id(),
        Arc::clone(schema),
        opts,
        ctx.stats,
        metadata,
    )?;

    let mut offset = 0;
    while offset < indices.len() {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        // If nothing is free, the protected workspace decides. Blocks of a single row would use it
        // up, because each leaves an entry in the index. Larger blocks than these can be too large
        // for merging the runs with what the workspace had.
        let free = (workspace.available_bytes() / 3).max(active_loan_balance() / 4);
        let block_target = (workspace.limit_bytes() / 8).min(free).max(1);
        let mut len = 0;
        let mut block_bytes = 0usize;
        for &idx in indices[offset..].iter().take(chunk) {
            let row_bytes = spill_gather_row_bytes(&full.batch, idx as usize)
                .saturating_add(row_keys.key_at(idx as usize).len())
                .saturating_add(size_of::<u32>());
            if len > 0 && block_bytes.saturating_add(row_bytes) > block_target {
                break;
            }
            block_bytes = block_bytes.saturating_add(row_bytes);
            len += 1;
        }
        loop {
            let slice = &indices[offset..offset + len];
            let result = (|| {
                let mut gather = ctx.reserve_memory("sort_run_gather");
                let key_bytes = slice.iter().fold(0usize, |total, &idx| {
                    total.saturating_add(row_keys.key_at(idx as usize).len())
                });
                gather.try_grow(
                    gather_bytes(&full, slice.iter().copied())
                        .saturating_add(key_bytes)
                        .saturating_add(
                            slice
                                .len()
                                .saturating_add(1)
                                .saturating_mul(size_of::<u32>()),
                        ),
                )?;
                let batch = if schema.fields().is_empty() && !has_weights {
                    ExecBatch::new(zero_col_record_batch(Arc::clone(schema), slice.len())?)
                } else {
                    full.take(&UInt32Array::from(slice.to_vec()))?
                };
                let mut packed_keys = EncodedKeys::with_capacity(slice.len(), key_bytes);
                for &idx in slice {
                    packed_keys.push_key(row_keys.key_at(idx as usize))?;
                }
                writer.append_block(&batch, Some(&packed_keys), Some(ctx.stats))
            })();
            match result {
                Ok(()) => break,
                Err(Error::MemoryLimitExceeded { .. }) if len > 1 => len = len.div_ceil(2),
                Err(error) => return Err(error),
            }
        }
        offset += len;
    }
    Ok(Some(writer.finish(Some(ctx.stats))?))
}

pub(super) fn gather_bytes(batch: &ExecBatch, indices: impl IntoIterator<Item = u32>) -> usize {
    let per_row = size_of::<u32>() + usize::from(batch.weights.is_some()) * size_of::<i64>();
    let metadata = batch
        .num_columns()
        .saturating_add(usize::from(batch.weights.is_some()))
        .saturating_mul(384);
    indices.into_iter().fold(metadata, |total, index| {
        total
            .saturating_add(spill_gather_row_bytes(&batch.batch, index as usize))
            .saturating_add(per_row)
    })
}

pub(crate) fn batch_bytes(batches: &[ExecBatch]) -> usize {
    batches.iter().fold(0usize, |total, batch| {
        total.saturating_add(exec_batch_memory_bytes(batch))
    })
}

pub(crate) fn staged_total_bytes(staged: &[StagedBatch]) -> usize {
    staged
        .iter()
        .fold(0usize, |total, b| total.saturating_add(b.reserved_bytes()))
}

pub(crate) fn concat_staged_batches(
    schema: &SchemaRef,
    staged: &[StagedBatch],
) -> Result<ExecBatch> {
    let raw: Vec<ExecBatch> = staged.iter().map(|s| s.batch().clone()).collect();
    concat_exec_batches(schema, &raw)
}

/// Keep the sorted run list bounded during ingestion. Reduce in original
/// run order so equal-key ties remain stable. The reducer admits the two-way
/// merge including writer and index space before fetching either head.
/// Unsorted streams instead retain append order and never enter a key merge.
///
/// The bound is housekeeping, so a refused merge must not fail a sort that can still finish:
/// the original runs stay in place, and the next attempt waits for a few more of them. Past
/// four times the threshold the refusal is final.
pub(super) fn reduce_live_runs(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    runs: &mut Vec<Arc<RunFileReader>>,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    let cap = (ctx.memory_manager().limit_bytes() / (16 * RUN_FIXED_BYTES)).clamp(4, 64);
    let overflow = runs.len().checked_sub(cap);
    let due = overflow.is_some_and(|over| over >= 3 * cap || over.is_multiple_of(cap / 4));
    if !due || keys.is_empty() {
        return Ok(());
    }
    match reduce_sorted_runs(
        runs.clone(),
        schema,
        &keys.dirs(),
        MergeMode::RawSort,
        cap / 2,
        ctx.target_batch_size(),
        ctx.query_id(),
        ctx.memory_manager(),
        ctx.spill_manager(),
        ctx.stats,
        ctx.cancelled,
    ) {
        Ok(reduced) => *runs = reduced,
        Err(Error::MemoryLimitExceeded { .. }) if runs.len() < 4 * cap => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

pub(super) fn flush_staged_runs_or_split(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    mut staged: Vec<StagedBatch>,
    runs: &mut Vec<Arc<RunFileReader>>,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    if staged.is_empty() {
        return Ok(());
    }
    if staged.len() == 1 {
        return flush_staged_batch(schema, keys, staged.pop().unwrap(), runs, ctx);
    }
    // Concatenate up front and retire the staged originals before sorting, avoiding overlap
    // between staged originals and encoded keys.
    let total_bytes = staged_total_bytes(&staged);
    let mut concat_res = ctx.reserve_memory("sort_run_concat");
    let full = match concat_res.try_grow(total_bytes) {
        Ok(_) => concat_staged_batches(schema, &staged).and_then(|full| {
            concat_res.resize(exec_batch_memory_bytes(&full))?;
            Ok(full)
        }),
        Err(error) => Err(error),
    };
    match full {
        Ok(full) => {
            // The workspace covers one batch, and this one is larger. So the memory of the
            // originals is kept for writing it.
            let mut freed = concat_res.sibling("sort_flush_workspace");
            for batch in staged {
                drop(batch.absorb_into(&mut freed));
            }
            let mut workspace = SpillWorkspace::new(&freed, "sort_flush_workspace");
            let bytes = freed.reserved();
            workspace.fund_from(&mut freed, bytes)?;
            let full = StagedBatch::from_parts(full, concat_res);
            workspace.drain(|| flush_staged_batch(schema, keys, full, runs, ctx))
        }
        Err(Error::MemoryLimitExceeded { .. }) => {
            drop(concat_res);
            let right = staged.split_off(staged.len() / 2);
            flush_staged_runs_or_split(schema, keys, staged, runs, ctx)?;
            flush_staged_runs_or_split(schema, keys, right, runs, ctx)
        }
        Err(error) => Err(error),
    }
}

/// Write a batch to runs, and give its memory to the workspace that is in use, for what the runs
/// keep of it. The rest is free afterwards.
fn flush_staged_batch(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    staged: StagedBatch,
    runs: &mut Vec<Arc<RunFileReader>>,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    let batches = std::slice::from_ref(staged.batch());
    let result = flush_run_or_split(schema, keys, batches, runs, ctx);
    retire_flushed(staged.into_charged_batch(), None);
    result
}

/// Drop a batch that was written, and refill the workspace from its charge or from `charge`.
pub(super) fn retire_flushed(mut batch: ExecBatch, charge: Option<MemoryReservation>) {
    let own = batch.take_exclusive_reservation();
    drop(batch);
    for mut charge in own.into_iter().chain(charge) {
        refill_active_loans(&mut charge);
    }
}

pub(super) fn flush_run_or_split(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    batches: &[ExecBatch],
    runs: &mut Vec<Arc<RunFileReader>>,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    match flush_sorted_run(schema, keys, batches, ctx) {
        Ok(run) => {
            runs.extend(run);
            reduce_live_runs(schema, keys, runs, ctx)?;
        }
        Err(Error::MemoryLimitExceeded { .. }) if batches.len() > 1 => {
            let (left, right) = batches.split_at(batches.len() / 2);
            flush_run_or_split(schema, keys, left, runs, ctx)?;
            flush_run_or_split(schema, keys, right, runs, ctx)?;
        }
        Err(Error::MemoryLimitExceeded { .. }) if batches[0].num_rows() > 1 => {
            let batch = &batches[0];
            let half = batch.num_rows() / 2;
            flush_run_or_split(schema, keys, &[batch.slice(0, half)], runs, ctx)?;
            flush_run_or_split(
                schema,
                keys,
                &[batch.slice(half, batch.num_rows() - half)],
                runs,
                ctx,
            )?;
        }
        Err(error) => return Err(error),
    }
    Ok(())
}

/// Bound the size of new runs once the operator has already switched to external sort.
#[inline]
pub(crate) fn external_sort_run_flush_threshold(ctx: &ExecContext<'_>) -> usize {
    let trigger = ctx.memory_manager().spill_trigger_bytes();
    let workers = ctx.worker_threads().max(1);
    (trigger / workers.saturating_mul(3)).max(32 * 1024)
}

/// Scratch that a flush needs if nothing else is free.
#[derive(Clone, Copy)]
pub(super) struct FlushHeadroom {
    /// To write one row. This is not enough for many rows, because every run keeps a part of it.
    pub(super) row: usize,
    /// To write the whole batch.
    pub(super) batch: usize,
}

/// Scratch that a flush of `batch` needs. It halves its input on refusal, so it can always go on as
/// long as there is enough for one gathered row with its keys, encoding, and a new run's schema.
///
/// # One row
/// Measured peaks for a one-row flush (A1.2.3) are about `2 x row` with a narrow key and
/// `8 x row` when the key is as wide as the row: the gather and block encoding scale with the
/// row, while the encoded key, the writer's min/max fences, the previous maximum and the index
/// entry scale with the key. The bound is `3 x row + 8 x key`, where `key` is the widest
/// sort-key payload when every key is a column reference, and the whole row otherwise.
///
/// # The whole batch
/// Sorting `1/m` of the rows at once needs `rows / m`, and each of the `m` runs keeps its `run`:
/// a descriptor, and entries of its index with two keys each. The sum is smallest, `2 x sqrt(rows x
/// run)`, if both are the same. Encoding keys and halving take more than that. Up to 3.2 times the
/// root was needed for the batches in `a_flush_needs_nothing_but_its_workspace`.
pub(super) fn sort_flush_headroom(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    batch: &ExecBatch,
) -> FlushHeadroom {
    /// For each row while sorting: its place, its key and the vector that the key is built in.
    const ROW: usize = 36;
    /// For each run and its index, without keys.
    const RUN: usize = 1000;
    let max_row = spill_gather_max_row_bytes(&batch.batch);
    let key_columns: Option<Vec<usize>> = keys
        .partition_by
        .iter()
        .chain(keys.order_by.iter().map(|spec| &spec.expr))
        .map(|expr| match expr {
            VecExpr::Column { index, .. } if *index < batch.num_columns() => Some(*index),
            _ => None,
        })
        .collect();
    // Per key column: 10 bytes of framing, plus its fixed width, or (byte views) one null
    // marker byte and the largest per-row sum of view payloads, found in one pass.
    let max_key = match key_columns {
        Some(_) if batch.num_rows() == 0 => 0,
        Some(columns) => columns
            .iter()
            .fold(0usize, |total, &column| {
                let width = match batch.batch.column(column).data_type() {
                    ArrowDataType::Utf8View | ArrowDataType::BinaryView => 1,
                    data_type => data_type.primitive_width().unwrap_or(16),
                };
                total.saturating_add(width).saturating_add(10)
            })
            .saturating_add(max_view_row_payload_bytes(&batch.batch, Some(&columns))),
        None => max_row,
    };
    let row = max_row
        .saturating_mul(3)
        .saturating_add(max_key.saturating_mul(8))
        .saturating_add(batch.num_columns().saturating_add(1).saturating_mul(1024))
        .saturating_add(spill_schema_bytes(schema))
        .saturating_add(RUN_FIXED_BYTES)
        .saturating_add(1024);
    let rows = logical_exec_batch_bytes(batch).saturating_add(batch.num_rows().saturating_mul(ROW));
    let run = max_key.saturating_mul(4).saturating_add(RUN);
    let many = rows.saturating_mul(run).isqrt().saturating_mul(5);
    FlushHeadroom {
        row,
        batch: row.saturating_add(many),
    }
}

pub(crate) fn sort_workspace_exceeds_headroom(ctx: &ExecContext<'_>, staged_bytes: usize) -> bool {
    staged_bytes.saturating_mul(2) > ctx.memory_manager().available_bytes()
}

/// Serializes run flushes across a sort sink's workers (writers) against concurrent staging
/// (readers), and records workers that hold an admitted pending batch while waiting to flush.
///
/// A worker whose strict direct-flush admission is refused while another worker holds such a
/// charged pending batch yields the gate and waits for that worker's flush to release memory,
/// instead of failing (or proceeding uncharged).
///
/// The gate also owns the sink's protected flush workspace (A1.2.3): enough admitted scratch to
/// write any batch seen so far, see [`sort_flush_headroom`]. Every flush runs inside
/// [`SpillGate::drain`], so concat, key encoding, gather, writer startup and index growth borrow
/// protected bytes when free memory is gone; the recursive split shrinks each request until it
/// fits. The runs keep a part of the workspace, which a written batch replaces from its own charge.
/// The workspace is funded before a batch is retained.
#[derive(Default)]
pub(crate) struct SpillGate {
    pub(super) lock: RwLock<()>,
    /// Workers holding an admitted batch while waiting for the write gate. Incremented under the
    /// read gate, so a writer observing `0` knows no admitted batch is waiting to be flushed.
    pub(super) pending_charged: AtomicUsize,
    completed_pending: AtomicUsize,
    pub(super) workspace: Mutex<Option<SpillWorkspace>>,
}

impl std::fmt::Debug for SpillGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillGate")
            .field("pending_charged", &self.pending_charged)
            .finish_non_exhaustive()
    }
}

impl SpillGate {
    /// Fund the flush workspace for `batch` before it is retained. Refusal changes nothing and
    /// returns `Ok(false)`.
    pub(crate) fn fund(
        &self,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        batch: &ExecBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        self.fund_bytes(
            Self::wanted(sort_flush_headroom(schema, keys, batch), ctx),
            ctx,
        )
    }

    /// With very little memory, protecting enough for a whole batch would leave too little for
    /// everything else.
    fn wanted(headroom: FlushHeadroom, ctx: &ExecContext<'_>) -> usize {
        let most = ctx.memory_manager().limit_bytes() / 8;
        headroom.batch.min(most).max(headroom.row)
    }

    /// Whether there is enough to write one row of a batch, although not all of the workspace is there.
    /// [`Self::fund_bytes`] was called before.
    fn fund_row(&self, headroom: FlushHeadroom) -> Result<bool> {
        match self.workspace.lock().unwrap().as_mut() {
            Some(workspace) => workspace.ensure(headroom.row),
            None => Ok(false),
        }
    }

    pub(super) fn fund_bytes(&self, required: usize, ctx: &ExecContext<'_>) -> Result<bool> {
        let mut guard = self.workspace.lock().unwrap();
        let workspace = guard.get_or_insert_with(|| {
            SpillWorkspace::new(
                &ctx.reserve_memory("sort_flush_workspace"),
                "sort_flush_workspace",
            )
        });
        let target = required.max(workspace.required_bytes());
        if workspace.protected_bytes() >= target {
            return Ok(true);
        }
        workspace.ensure(target)
    }

    /// Run `flush` with the protected workspace lent to its refused admissions, then
    /// re-admit any persistent charge that borrowed from it.
    pub(crate) fn drain<T>(&self, flush: impl FnOnce() -> T) -> T {
        let _scope = crate::exec::spill::workspace::admission_scope("sort", "flush");
        let mut guard = self.workspace.lock().unwrap();
        match guard.as_mut() {
            Some(workspace) => {
                // Whole already, unless an earlier flush could not give back what its runs keep.
                let _ = workspace.restore();
                let result = workspace.drain(flush);
                // A failed restore is reported by the next `fund`.
                let _ = workspace.restore();
                result
            }
            None => flush(),
        }
    }

    #[cfg(test)]
    pub(crate) fn protected_bytes(&self) -> usize {
        self.workspace
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, SpillWorkspace::protected_bytes)
    }

    /// Release the protected workspace (after the last flush).
    pub(crate) fn release(&self) {
        *self.workspace.lock().unwrap() = None;
    }

    /// Fund the workspace for `batch`, first spilling `local`'s staged batches when they hold
    /// the memory it needs. Fails with the hard limit when even that is not enough.
    pub(super) fn fund_or_relieve(
        &self,
        local: &mut SortLocal,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        batch: &ExecBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let headroom = sort_flush_headroom(schema, keys, batch);
        let wanted = Self::wanted(headroom, ctx);
        if self.fund_bytes(wanted, ctx)? {
            return Ok(());
        }
        // Another worker may be mid-flush with its input admitted: taking the write gate waits
        // for that flush to finish and release its charge (no timed retry).
        drop(self.write().unwrap());
        if self.fund_bytes(wanted, ctx)? {
            return Ok(());
        }
        if local.relieve(schema, keys, self, ctx)? > 0 && self.fund_bytes(wanted, ctx)? {
            return Ok(());
        }
        let mgr = ctx.memory_manager();
        // The other workers release what they can for the whole batch. If that is not enough, the
        // flush can still succeed with less.
        admit_with_relief(ctx, "sort_flush_workspace", wanted, || {
            if self.fund_bytes(wanted, ctx)? {
                Ok(())
            } else {
                Err(Error::MemoryLimitExceeded {
                    requested: mgr.used_bytes().saturating_add(wanted),
                    limit: mgr.limit_bytes(),
                })
            }
        })
        .or_else(|error| match error {
            Error::MemoryLimitExceeded { .. } if self.fund_row(headroom)? => Ok(()),
            error => Err(error),
        })
    }

    pub(crate) fn read(&self) -> LockResult<RwLockReadGuard<'_, ()>> {
        self.lock.read()
    }

    pub(crate) fn write(&self) -> LockResult<RwLockWriteGuard<'_, ()>> {
        self.lock.write()
    }

    pub(super) fn admit_direct<'a>(
        &'a self,
        res: &mut MemoryReservation,
        bytes: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<RwLockWriteGuard<'a, ()>> {
        admit_with_relief(ctx, res.label(), bytes, || {
            loop {
                let guard = self.write().unwrap();
                match res.try_grow(bytes) {
                    Ok(_) => return Ok(guard),
                    Err(error @ Error::MemoryLimitExceeded { .. }) => {
                        let generation = self.completed_pending.load(AtomicOrdering::Acquire);
                        let pending = self.pending_charged.load(AtomicOrdering::Acquire);
                        drop(guard);
                        if pending == 0 {
                            return Err(error);
                        }
                        // Those workers hold independently admitted input. Give them the gate
                        // and let a completed flush signal when they release it.
                        wait_for_independent_release(ctx, || {
                            self.completed_pending.load(AtomicOrdering::Acquire) == generation
                        })?;
                    }
                    Err(error) => return Err(error),
                }
            }
        })
    }
}

/// RAII registration of a charged pending batch waiting on [`SpillGate::write`].
pub(super) struct PendingChargedGuard<'a> {
    gate: &'a SpillGate,
    relief: &'a ReliefRegistry,
}

impl<'a> PendingChargedGuard<'a> {
    /// Register while the caller holds the read gate.
    pub(super) fn register(gate: &'a SpillGate, ctx: &'a ExecContext<'_>) -> Self {
        let relief = ctx.relief_registry();
        gate.pending_charged.fetch_add(1, AtomicOrdering::AcqRel);
        Self { gate, relief }
    }
}

impl Drop for PendingChargedGuard<'_> {
    fn drop(&mut self) {
        self.gate
            .pending_charged
            .fetch_sub(1, AtomicOrdering::AcqRel);
        self.gate
            .completed_pending
            .fetch_add(1, AtomicOrdering::Release);
        self.relief.wake();
    }
}

// =========================================================================
// SortSink (Unbounded ORDER BY with External Merge Sort Spill)
// =========================================================================
