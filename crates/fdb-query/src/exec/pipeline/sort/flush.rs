use super::*;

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
    indices.sort_by(|&a, &b| row_keys[a as usize].cmp(&row_keys[b as usize]));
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
        let block_target = (workspace.limit_bytes() / 8)
            .min(workspace.available_bytes() / 3)
            .max(1);
        let mut len = 0;
        let mut block_bytes = 0usize;
        for &idx in indices[offset..].iter().take(chunk) {
            let row_bytes = spill_gather_row_bytes(&full.batch, idx as usize)
                .saturating_add(row_keys[idx as usize].len())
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
                    total.saturating_add(row_keys[idx as usize].len())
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
                    packed_keys.push_key(&row_keys[idx as usize])?;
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
    if staged.len() > 1 {
        // Concatenate up front and retire the staged originals (and their exact reservations)
        // before sorting, avoiding overlap between staged originals and encoded keys.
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
                drop(staged);
                staged = vec![StagedBatch::from_parts(full, concat_res)];
            }
            Err(Error::MemoryLimitExceeded { .. }) => {
                drop(concat_res);
                let right = staged.split_off(staged.len() / 2);
                flush_staged_runs_or_split(schema, keys, staged, runs, ctx)?;
                return flush_staged_runs_or_split(schema, keys, right, runs, ctx);
            }
            Err(error) => {
                drop(concat_res);
                drop(staged);
                return Err(error);
            }
        }
    }
    let raw: Vec<ExecBatch> = staged.iter().map(|s| s.batch().clone()).collect();
    match flush_sorted_run(schema, keys, &raw, ctx) {
        Ok(run) => {
            runs.extend(run);
            drop(raw);
            drop(staged);
            reduce_live_runs(schema, keys, runs, ctx)
        }
        Err(Error::MemoryLimitExceeded { .. }) if staged.len() > 1 => {
            drop(raw);
            let right = staged.split_off(staged.len() / 2);
            flush_staged_runs_or_split(schema, keys, staged, runs, ctx)?;
            flush_staged_runs_or_split(schema, keys, right, runs, ctx)
        }
        Err(Error::MemoryLimitExceeded { .. }) if staged[0].num_rows() > 1 => {
            drop(raw);
            let one = staged.pop().unwrap();
            let batch = one.batch();
            let half = batch.num_rows() / 2;
            let result = flush_run_or_split(schema, keys, &[batch.slice(0, half)], runs, ctx)
                .and_then(|()| {
                    flush_run_or_split(
                        schema,
                        keys,
                        &[batch.slice(half, batch.num_rows() - half)],
                        runs,
                        ctx,
                    )
                });
            drop(one);
            result
        }
        Err(error) => {
            drop(raw);
            drop(staged);
            Err(error)
        }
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

/// Estimate hard-limit headroom for concatenating, sorting and gathering staged batches.
#[inline]
/// Scratch a flush needs to make progress: the flush halves its input on refusal, so covering
/// one gathered row with its keys, encoding, and a new run's schema is enough.
///
/// Measured peaks for a one-row flush (A1.2.3) are about `2 x row` with a narrow key and
/// `8 x row` when the key is as wide as the row: the gather and block encoding scale with the
/// row, while the encoded key, the writer's min/max fences, the previous maximum and the index
/// entry scale with the key. The bound is `3 x row + 8 x key`, where `key` is the widest
/// sort-key payload when every key is a column reference, and the whole row otherwise.
fn sort_single_row_flush_headroom(
    schema: &SchemaRef,
    keys: &SortRunKeys<'_>,
    batch: &ExecBatch,
) -> usize {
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
    max_row
        .saturating_mul(3)
        .saturating_add(max_key.saturating_mul(8))
        .saturating_add(batch.num_columns().saturating_add(1).saturating_mul(1024))
        .saturating_add(spill_schema_bytes(schema))
        .saturating_add(RUN_FIXED_BYTES)
        .saturating_add(1024)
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
/// The gate also owns the sink's protected flush workspace (A1.2.3): enough admitted scratch
/// for a flush to make progress on one gathered row of the widest batch seen. Every flush runs
/// inside [`SpillGate::drain`], so concat, key encoding, gather, writer startup and index growth
/// borrow protected bytes when free memory is gone; the recursive split shrinks each request
/// until it fits. The workspace is funded before a batch is retained.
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
        let required = sort_single_row_flush_headroom(schema, keys, batch);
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
        if self.fund(schema, keys, batch, ctx)? {
            return Ok(());
        }
        // Another worker may be mid-flush with its input admitted: taking the write gate waits
        // for that flush to finish and release its charge (no timed retry).
        drop(self.write().unwrap());
        if self.fund(schema, keys, batch, ctx)? {
            return Ok(());
        }
        if local.relieve(schema, keys, self, ctx)? > 0 && self.fund(schema, keys, batch, ctx)? {
            return Ok(());
        }
        let mgr = ctx.memory_manager();
        let need = sort_single_row_flush_headroom(schema, keys, batch);
        admit_with_relief(ctx, "sort_flush_workspace", need, || {
            if self.fund(schema, keys, batch, ctx)? {
                Ok(())
            } else {
                Err(Error::MemoryLimitExceeded {
                    requested: mgr.used_bytes().saturating_add(need),
                    limit: mgr.limit_bytes(),
                })
            }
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
