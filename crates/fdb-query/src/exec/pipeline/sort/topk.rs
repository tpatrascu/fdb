use arrow_array::ArrayRef;
use arrow_buffer::Buffer;

use super::*;

#[derive(Clone, Eq, PartialEq)]
pub(super) struct TopKEntry {
    /// Shares its memory with the other keys of the batch. With an allocation for each key, freeing
    /// a million of them would take tens of milliseconds, and nothing can cancel that.
    pub(super) key: Buffer,
    pub(super) batch_idx: u32,
    pub(super) row_idx: u32,
}

impl Ord for TopKEntry {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap on `key`: worst (largest) entry sits at `heap.peek()` for O(1) rejection.
        self.key
            .as_slice()
            .cmp(other.key.as_slice())
            .then_with(|| self.batch_idx.cmp(&other.batch_idx))
            .then_with(|| self.row_idx.cmp(&other.row_idx))
    }
}

impl PartialOrd for TopKEntry {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub struct TopKLocal {
    pub(super) sort: SortLocal,
    retained_rows: usize,
    pub(super) heap: BinaryHeap<TopKEntry>,
    /// The buffers of the keys of all retained rows, whether or not they are in the heap.
    pub(super) key_bytes: usize,
    /// Full sorted runs are used when the heap exceeds the budget, or when
    /// pruning would require comparing potentially incompatible key families.
    pub(super) full_sort: bool,
}

impl TopKLocal {
    pub(super) fn new(reservation: MemoryReservation, full_sort: bool) -> Self {
        Self {
            sort: SortLocal::new(reservation),
            retained_rows: 0,
            heap: BinaryHeap::new(),
            key_bytes: 0,
            full_sort,
        }
    }

    fn heap_bytes(&self) -> usize {
        let entries = self.heap.capacity().saturating_mul(size_of::<TopKEntry>());
        entries.saturating_add(self.key_bytes)
    }

    fn estimated_bytes(&self) -> usize {
        self.sort.staged_bytes.saturating_add(self.heap_bytes())
    }

    fn admit_gather(&self, ctx: &ExecContext<'_>) -> Result<MemoryReservation> {
        let mut memory = ctx.reserve_memory("topk_gather");
        let mut selected = 0usize;
        let mut poller = Poller::default();
        for entry in &self.heap {
            poller.spend(16)?;
            let batch = self.sort.batches[entry.batch_idx as usize].batch();
            selected = selected
                .saturating_add(spill_gather_row_bytes(&batch.batch, entry.row_idx as usize))
                // Its weight, and its key while it is copied.
                .saturating_add(size_of::<i64>() + entry.key.len());
        }
        let metadata = self.sort.batches.first().map_or(0, |staged| {
            let batch = staged.batch();
            batch
                .num_columns()
                .saturating_add(usize::from(batch.weights.is_some()))
                // One array, and each input's reference and buffer list during `interleave`.
                .saturating_mul(384 + 64 * self.sort.batches.len())
        });
        let _phase = crate::exec::spill::workspace::phase_scope("gather_survivors");
        memory.try_grow_optional(
            selected.saturating_add(metadata).saturating_add(
                self.heap
                    .len()
                    .saturating_mul(size_of::<TopKEntry>() + 2 * size_of::<[usize; 2]>()),
            ),
        )?;
        Ok(memory)
    }

    /// The rows of the heap in input order, each with the index of its entry.
    fn survivors(&self) -> Result<Vec<Survivor>> {
        let count = checked_row_count_u32(self.heap.len(), "top-k compact")?;
        let entries = self.heap.as_slice().iter().zip(0..count);
        let mut survivors: Vec<_> = entries
            .map(|(entry, index)| (entry.batch_idx, entry.row_idx, index))
            .collect();
        stop::sort(&mut survivors, 0, |a, b| a.cmp(b))?;
        Ok(survivors)
    }

    /// Compact dead rows out of `self.sort.batches` so retained memory stays strictly O(k).
    fn compact(&mut self, schema: &SchemaRef, ctx: &ExecContext<'_>) -> Result<()> {
        let mut workspace = self.admit_gather(ctx)?;
        let survivors = self.survivors()?;
        let compacted = gather_survivors_into_batch(schema, &self.sort.batches, &survivors)?;
        let mut poller = Poller::default();
        let entries = self.heap.as_slice();
        let mut keys = Vec::with_capacity(entries.iter().map(|entry| entry.key.len()).sum());
        for &(_, _, index) in &survivors {
            let key = entries[index as usize].key.as_slice();
            poller.spend(key.len())?;
            keys.extend_from_slice(key);
        }
        self.key_bytes = keys.capacity();
        let keys = Buffer::from_vec(keys);
        let mut heap = std::mem::take(&mut self.heap).into_vec();
        let mut start = 0;
        // Equal keys stay in input order.
        for (row, &(_, _, index)) in (0u32..).zip(&survivors) {
            let entry = &mut heap[index as usize];
            let length = entry.key.len();
            *entry = TopKEntry {
                key: keys.slice_with_length(start, length),
                batch_idx: 0,
                row_idx: row,
            };
            start += length;
        }
        self.heap = heap.into();
        self.sort.batches.clear();
        self.sort.staged_bytes = 0;
        self.retained_rows = compacted.num_rows();
        if self.retained_rows > 0 {
            let live = exec_batch_memory_bytes(&compacted);
            workspace.resize(live)?;
            let staged = StagedBatch::from_parts(compacted, workspace);
            self.sort.staged_bytes = staged.reserved_bytes();
            self.sort.batches.push(staged);
        } else {
            drop(workspace);
        }
        self.sort.reservation.resize(self.heap_bytes())?;
        Ok(())
    }

    fn gather_survivors(&mut self, schema: &SchemaRef, ctx: &ExecContext<'_>) -> Result<()> {
        if self.heap.is_empty() {
            return Ok(());
        }
        let mut workspace = self.admit_gather(ctx)?;
        let survivors = self.survivors()?;
        let gathered = gather_survivors_into_batch(schema, &self.sort.batches, &survivors)?;
        self.sort.batches.clear();
        self.sort.staged_bytes = 0;
        self.retained_rows = 0;
        self.heap = BinaryHeap::new();
        self.key_bytes = 0;
        self.sort.reservation.release_all();
        if !gathered.is_empty() {
            let live = exec_batch_memory_bytes(&gathered);
            workspace.resize(live)?;
            let staged = StagedBatch::from_parts(gathered, workspace);
            self.sort.staged_bytes = staged.reserved_bytes();
            self.sort.batches.push(staged);
        }
        Ok(())
    }

    fn switch_to_spilled_mode(
        &mut self,
        schema: &SchemaRef,
        keys: &SortRunKeys<'_>,
        spill_gate: &SpillGate,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let _flush = spill_gate.write().unwrap();
        debug_assert!(
            self.sort.batches.is_empty() || spill_gate.workspace.lock().unwrap().is_some()
        );
        // Previously discarded rows already had at least K better rows. Dead rows
        // still present in retained batches can safely re-enter the external sort.
        self.heap = BinaryHeap::new();
        self.key_bytes = 0;
        self.sort.reservation.release_all();
        let staged = std::mem::take(&mut self.sort.batches);
        self.sort.staged_bytes = 0;
        spill_gate.drain(|| {
            flush_staged_runs_or_split(schema, keys, staged, &mut self.sort.spilled_runs, ctx)
        })?;
        self.retained_rows = 0;
        self.full_sort = true;
        Ok(())
    }
}

/// A row of a batch, and something else.
pub(crate) type Survivor = (u32, u32, u32);

pub(crate) fn gather_survivors_into_batch(
    schema: &SchemaRef,
    batches: &[StagedBatch],
    rows: &[Survivor],
) -> Result<ExecBatch> {
    if rows.is_empty() {
        return Ok(ExecBatch::empty(Arc::clone(schema)));
    }
    if schema.fields().is_empty() && batches.iter().all(|b| b.batch().weights.is_none()) {
        return Ok(ExecBatch::new(zero_col_record_batch(
            Arc::clone(schema),
            rows.len(),
        )?));
    }
    if batches.len() == 1 {
        let idx = UInt32Array::from_iter_values(rows.iter().map(|&(_, row, _)| row));
        let taken = batches[0].batch().take(&idx)?;
        let rb = if taken.batch.schema_ref() == schema {
            taken.batch
        } else if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), taken.num_rows())?
        } else {
            RecordBatch::try_new(Arc::clone(schema), taken.batch.columns().to_vec())?
        };
        return ExecBatch::from_parts(rb, taken.weights, taken.ownership).compact_sparse_views();
    }
    // Copy only the survivors. Concatenating first would copy every dead row as well.
    let picks = rows
        .iter()
        .map(|&(batch, row, _)| (batch as usize, row as usize))
        .collect::<Vec<_>>();
    let gather = |arrays: Vec<&dyn Array>| -> Result<ArrayRef> {
        stop::check()?;
        Ok(interleave(&arrays, &picks)?)
    };
    let columns = (0..schema.fields().len())
        .map(|column| {
            gather(
                batches
                    .iter()
                    .map(|b| b.batch().batch.column(column).as_ref())
                    .collect(),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    stop::check()?;
    let rb = if columns.is_empty() {
        zero_col_record_batch(Arc::clone(schema), picks.len())?
    } else {
        RecordBatch::try_new(Arc::clone(schema), columns)?
    };
    let weights = if batches.iter().any(|b| b.batch().weights.is_some()) {
        Some(Int64Array::from_iter_values(picks.iter().map(
            |&(batch, row)| {
                let weights = batches[batch].batch().weights.as_ref();
                weights.map_or(1, |weights| weights.value(row))
            },
        )))
    } else {
        None
    };
    // `interleave` points views at the input payload, whose charge ends with `batches`.
    // Detach the survivors however dense they are.
    let rb = compact_owned_byte_view_record_batch(rb)?;
    match weights {
        Some(weights) => ExecBatch::with_weights(rb, weights),
        None => Ok(ExecBatch::new(rb)),
    }
}

/// Fused `ORDER BY ... LIMIT k [OFFSET o]` breaker keeping strictly O(k + o) surviving rows
/// per worker via a bounded binary max-heap, falling back cleanly to external merge sort if
/// `k + o` itself exceeds the memory budget.
pub struct TopKSink {
    schema: SchemaRef,
    order_by: Vec<SortKeySpec>,
    limit: usize,
    offset: usize,
    pub(super) heap_cap: usize,
    /// The input is already ordered by so many of the first keys.
    sorted_keys: usize,
    order_families: Mutex<SpillKeyFamilies>,
    pub(super) spill_gate: SpillGate,
    pub(super) shared: Mutex<SortShared>,
    output: Arc<SpoolBuffer>,
}

impl TopKSink {
    pub fn new(
        schema: SchemaRef,
        order_by: Vec<SortKeySpec>,
        limit: usize,
        offset: usize,
        output: Arc<SpoolBuffer>,
    ) -> Self {
        let heap_cap = if limit == 0 {
            0
        } else {
            offset.saturating_add(limit)
        };
        Self {
            schema,
            order_families: Mutex::new(SpillKeyFamilies::new(order_by.len())),
            order_by,
            limit,
            offset,
            heap_cap,
            sorted_keys: 0,
            spill_gate: SpillGate::default(),
            shared: Mutex::new(SortShared::new()),
            output,
        }
    }

    /// The input comes from one thread, ordered by the first `count` keys. Then it ends as soon as no
    /// later row can be among the first ones.
    pub fn with_sorted_keys(mut self, count: usize) -> Self {
        self.sorted_keys = count;
        self
    }

    /// Whether all rows after `batch` come after those of the heap.
    fn is_complete(
        &self,
        batch: &ExecBatch,
        local: &TopKLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if self.sorted_keys == 0 || local.heap.len() < self.heap_cap {
            return Ok(false);
        }
        let Some(worst) = local.heap.peek() else {
            return Ok(false);
        };
        if self.sorted_keys == self.order_by.len() {
            return Ok(true);
        }
        // No encoded key is the beginning of another one. So if the worst row is equal to the last one
        // in these keys, its complete key is larger than this one.
        let last = batch.slice(batch.num_rows() - 1, 1);
        let sorted = &self.order_by[..self.sorted_keys];
        let last = encode_order_keys(&last.batch, sorted, ctx.params, None)?;
        Ok(worst.key.as_slice() < last.key_at(0))
    }

    /// Switch using the workspace already held for retained rows, then hand the still
    /// untouched candidate batch to the normal sort path exactly once.
    fn consume_external(
        &self,
        batch: ExecBatch,
        local: &mut TopKLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let keys = self.keys();
        if !local.full_sort {
            if local.sort.batches.is_empty() {
                self.spill_gate.fund_or_relieve(
                    &mut local.sort,
                    &self.schema,
                    &keys,
                    &batch,
                    ctx,
                )?;
            }
            local.switch_to_spilled_mode(&self.schema, &keys, &self.spill_gate, ctx)?;
        }
        local
            .sort
            .consume(batch, &self.schema, &keys, &self.spill_gate, ctx)?;
        Ok(true)
    }

    pub(super) fn keys(&self) -> SortRunKeys<'_> {
        SortRunKeys {
            tie_rows: false,
            partition_by: &[],
            order_by: &self.order_by,
            order_families: &self.order_families,
        }
    }
}

impl PipelineSink for TopKSink {
    type LocalState = TopKLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        let full_sort = self
            .order_by
            .iter()
            .any(|spec| matches!(spec.expr.sort_key_type(ctx.params), SortKeyType::Unknown));
        Ok(TopKLocal::new(ctx.reserve_memory("topk_local"), full_sort))
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let _scope = crate::exec::spill::workspace::admission_scope("topk", "candidate");
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.limit == 0 {
            return Ok(false);
        }
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }
        let n_u32 = checked_row_count_u32(n, "top-k consume")?;

        if local.full_sort {
            return self.consume_external(batch, local, ctx);
        }

        let stage = self.spill_gate.read().unwrap();
        let batch_idx = u32::try_from(local.sort.batches.len()).map_err(|_| {
            Error::SqlExec("top-k consume: staged batch count exceeds u32::MAX".into())
        })?;
        let mut key_memory = ctx.reserve_memory("topk_candidate_keys");
        let row_keys = match encode_order_keys(
            &batch.batch,
            &self.order_by,
            ctx.params,
            Some(&mut key_memory),
        ) {
            Ok(keys) => keys,
            Err(Error::MemoryLimitExceeded { .. }) => {
                drop(key_memory);
                drop(stage);
                return self.consume_external(batch, local, ctx);
            }
            Err(error) => return Err(error),
        };
        if local.heap.len() == self.heap_cap
            && let Some(worst) = local.heap.peek()
            && (0..n).all(|row| row_keys.key_at(row) >= worst.key.as_slice())
        {
            return Ok(!self.is_complete(&batch, local, ctx)?);
        }
        let last = (self.sorted_keys > 0).then(|| batch.slice(n - 1, 1));
        drop(stage);
        let keys = self.keys();
        // Candidate scratch is admitted above and a losing batch retains nothing. From
        // here on fund the drain before taking ownership of the batch or growing the heap.
        if !self.spill_gate.fund(&self.schema, &keys, &batch, ctx)? {
            drop(row_keys);
            drop(key_memory);
            return self.consume_external(batch, local, ctx);
        }
        let stage = self.spill_gate.read().unwrap();
        let needed = self.heap_cap.min(local.heap.len().saturating_add(n));
        let old_capacity = local.heap.capacity();
        let grows_heap = needed > old_capacity;
        let heap_growth = if grows_heap {
            needed.saturating_mul(size_of::<TopKEntry>())
        } else {
            0
        };
        let (staged_batch, pressure) = match StagedBatch::prepare(
            batch,
            &local.sort.reservation,
            local.sort.staged_bytes,
            None,
        )? {
            PrepareStage::Ready {
                staged,
                pressure: stage_pressure,
            } => match local.sort.reservation.try_grow(heap_growth) {
                Ok(grow_pressure) => {
                    let pressure = if stage_pressure == MemoryPressure::ShouldSpill
                        || grow_pressure == MemoryPressure::ShouldSpill
                    {
                        MemoryPressure::ShouldSpill
                    } else {
                        MemoryPressure::Ok
                    };
                    (staged, pressure)
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    let restored = staged.into_charged_batch();
                    drop(row_keys);
                    drop(key_memory);
                    drop(stage);
                    return self.consume_external(restored, local, ctx);
                }
                Err(error) => return Err(error),
            },
            PrepareStage::NeedCapacity {
                batch: returned, ..
            } => {
                drop(row_keys);
                drop(key_memory);
                drop(stage);
                return self.consume_external(returned, local, ctx);
            }
        };
        if grows_heap {
            local.heap.reserve_exact(needed - local.heap.len());
            local
                .sort
                .reservation
                .shrink(old_capacity.saturating_mul(size_of::<TopKEntry>()));
        }
        let EncodedKeys { offsets, bytes } = row_keys;
        local.key_bytes = local.key_bytes.saturating_add(bytes.capacity());
        let bytes = Buffer::from_vec(bytes);
        for row_idx in 0..n_u32 {
            let (start, end) = (offsets[row_idx as usize], offsets[row_idx as usize + 1]);
            let (start, length) = (start as usize, (end - start) as usize);
            let key = || bytes.slice_with_length(start, length);
            if local.heap.len() < self.heap_cap {
                local.heap.push(TopKEntry {
                    key: key(),
                    batch_idx,
                    row_idx,
                });
            } else if let Some(worst) = local.heap.peek()
                && bytes.as_slice()[start..start + length] < *worst.key.as_slice()
            {
                local.heap.pop();
                local.heap.push(TopKEntry {
                    key: key(),
                    batch_idx,
                    row_idx,
                });
            }
        }

        drop((offsets, bytes));
        local.sort.staged_bytes = local
            .sort
            .staged_bytes
            .saturating_add(staged_batch.reserved_bytes());
        local.sort.batches.push(staged_batch);
        local.retained_rows = local.retained_rows.saturating_add(n);
        local.sort.reservation.absorb(&mut key_memory);
        local.sort.reservation.resize(local.heap_bytes())?;
        let est = local.estimated_bytes();
        let compact_threshold = self.heap_cap.saturating_mul(4).max(4096);
        let needs_spill = if local.retained_rows > compact_threshold
            || pressure == MemoryPressure::ShouldSpill
            || sort_workspace_exceeds_headroom(ctx, est)
        {
            match local.compact(&self.schema, ctx) {
                Ok(())
                    if !ctx.memory_manager().should_spill()
                        && !sort_workspace_exceeds_headroom(ctx, local.estimated_bytes()) =>
                {
                    false
                }
                Ok(()) | Err(Error::MemoryLimitExceeded { .. }) => true,
                Err(error) => return Err(error),
            }
        } else {
            false
        };
        drop(stage);
        if needs_spill {
            local.switch_to_spilled_mode(&self.schema, &self.keys(), &self.spill_gate, ctx)?;
        }
        match last {
            Some(last) => Ok(!self.is_complete(&last, local, ctx)?),
            None => Ok(true),
        }
    }

    fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
        local
            .sort
            .staged_bytes
            .saturating_add(local.sort.reservation.reserved())
    }

    fn relieve_pressure(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        let released = self.relievable_bytes(local);
        if released > 0 {
            local.switch_to_spilled_mode(&self.schema, &self.keys(), &self.spill_gate, ctx)?;
        }
        Ok(released)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            self.shared.lock().unwrap().clear();
            return Err(Error::Cancelled);
        }
        match local.gather_survivors(&self.schema, ctx) {
            Ok(()) => {}
            Err(Error::MemoryLimitExceeded { .. }) => {
                local.switch_to_spilled_mode(&self.schema, &self.keys(), &self.spill_gate, ctx)?;
            }
            Err(error) => return Err(error),
        }
        let mut shared = self.shared.lock().unwrap();
        if ctx.is_cancelled() {
            shared.clear();
            return Err(Error::Cancelled);
        }
        shared.combine(
            local.sort,
            &self.schema,
            &self.keys(),
            &self.spill_gate,
            ctx,
        )
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let mut sh = {
            let mut guard = self.shared.lock().unwrap();
            std::mem::replace(&mut *guard, SortShared::new())
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.limit == 0 {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }
        if sh.staged.is_empty() && sh.spilled_runs.is_empty() {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        self.spill_gate
            .drain(|| sh.flush_if_needed(&self.schema, &self.keys(), ctx))?;
        if sh.spilled_runs.is_empty() {
            match prepare_ram_sort(
                &self.schema,
                &sh.staged,
                &self.order_by,
                self.offset,
                self.limit,
                ctx,
            ) {
                Ok(charged) => {
                    sh.clear();
                    self.spill_gate.release();
                    self.output.push_batches_checked(charged, ctx)?;
                    return self.output.seal_checked(ctx);
                }
                Err(Error::MemoryLimitExceeded { .. }) => self
                    .spill_gate
                    .drain(|| sh.flush(&self.schema, &self.keys(), ctx))?,
                Err(error) => return Err(error),
            }
        }
        self.spill_gate.release();
        if !sh.spilled_runs.is_empty() {
            if self.order_by.is_empty() {
                // Unordered LIMIT/OFFSET over spilled runs: stream via a bounded slice.
                let mut skipped = 0usize;
                let mut taken = 0usize;
                for r in &sh.spilled_runs {
                    for b in 0..r.block_count() {
                        if ctx.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        if taken >= self.limit {
                            break;
                        }
                        let mut eb = crate::exec::pipeline::pressure::read_block_with_relief(
                            r,
                            b,
                            "topk_run_read",
                            ctx,
                        )?;
                        let n = eb.num_rows();
                        if skipped + n <= self.offset {
                            skipped += n;
                            continue;
                        }
                        if skipped < self.offset {
                            let s = self.offset - skipped;
                            skipped = self.offset;
                            eb = eb.slice_owned(s, n - s).compact_sparse_views()?;
                        }
                        let rem = self.limit - taken;
                        if eb.num_rows() > rem {
                            eb = eb.slice_owned(0, rem).compact_sparse_views()?;
                        }
                        taken += eb.num_rows();
                        self.output.push_batch_checked(eb, ctx)?;
                    }
                }
                self.output.seal_checked(ctx)?;
                return Ok(());
            }
            let keys = self.keys();
            let dirs = keys.dirs();
            let reduced = reduce_sorted_runs(
                sh.spilled_runs,
                &self.schema,
                &dirs,
                MergeMode::RawSort,
                64,
                ctx.target_batch_size(),
                ctx.query_id(),
                ctx.memory_manager(),
                ctx.spill_manager(),
                ctx.stats,
                ctx.cancelled,
            )?;
            keys.validate_runs(&self.schema, &reduced, ctx)?;
            self.output.seal_sorted_merge(
                Arc::clone(&self.schema),
                reduced,
                self.offset,
                Some(self.limit),
            );
            return Ok(());
        }

        self.output.seal_checked(ctx)
    }
}
