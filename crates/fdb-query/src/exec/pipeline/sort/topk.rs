use super::*;

#[derive(Clone, Eq, PartialEq)]
pub(super) struct TopKEntry {
    pub(super) key: Vec<u8>,
    pub(super) batch_idx: u32,
    pub(super) row_idx: u32,
}

impl Ord for TopKEntry {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap on `key`: worst (largest) entry sits at `heap.peek()` for O(1) rejection.
        self.key
            .cmp(&other.key)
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
            full_sort,
        }
    }

    fn heap_bytes(&self) -> usize {
        self.heap.iter().fold(
            self.heap.capacity().saturating_mul(size_of::<TopKEntry>()),
            |bytes, entry| bytes.saturating_add(entry.key.capacity()),
        )
    }

    fn estimated_bytes(&self) -> usize {
        self.sort.staged_bytes.saturating_add(self.heap_bytes())
    }

    fn admit_gather(&self, ctx: &ExecContext<'_>) -> Result<MemoryReservation> {
        let mut memory = ctx.reserve_memory("topk_gather");
        let selected = self.heap.iter().fold(0usize, |total, entry| {
            let batch = self.sort.batches[entry.batch_idx as usize].batch();
            total.saturating_add(
                spill_gather_row_bytes(&batch.batch, entry.row_idx as usize)
                    .saturating_add(size_of::<i64>()),
            )
        });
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
                    .saturating_mul(size_of::<TopKEntry>() + size_of::<(usize, usize)>()),
            ),
        )?;
        Ok(memory)
    }

    /// Compact dead rows out of `self.sort.batches` so retained memory stays strictly O(k).
    fn compact(&mut self, schema: &SchemaRef, ctx: &ExecContext<'_>) -> Result<()> {
        let mut workspace = self.admit_gather(ctx)?;
        let mut entries: Vec<TopKEntry> = self.heap.drain().collect();
        // Keep equal-key entries in input order after renumbering their row indices.
        entries.sort_unstable_by_key(|entry| (entry.batch_idx, entry.row_idx));
        checked_row_count_u32(entries.len(), "top-k compact")?;
        let compacted = gather_entries_into_batch(schema, &self.sort.batches, &entries)?;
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
        for (new_row, mut entry) in entries.into_iter().enumerate() {
            entry.batch_idx = 0;
            entry.row_idx = checked_row_count_u32(new_row, "top-k compact")?;
            self.heap.push(entry);
        }
        self.sort.reservation.resize(self.heap_bytes())?;
        Ok(())
    }

    fn gather_survivors(&mut self, schema: &SchemaRef, ctx: &ExecContext<'_>) -> Result<()> {
        if self.heap.is_empty() {
            return Ok(());
        }
        let mut workspace = self.admit_gather(ctx)?;
        let mut entries: Vec<TopKEntry> = self.heap.drain().collect();
        entries.sort_unstable_by_key(|entry| (entry.batch_idx, entry.row_idx));
        let gathered = gather_entries_into_batch(schema, &self.sort.batches, &entries)?;
        self.sort.batches.clear();
        self.sort.staged_bytes = 0;
        self.retained_rows = 0;
        drop(entries);
        self.heap = BinaryHeap::new();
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

pub(super) fn gather_entries_into_batch(
    schema: &SchemaRef,
    batches: &[StagedBatch],
    entries: &[TopKEntry],
) -> Result<ExecBatch> {
    if entries.is_empty() {
        return Ok(ExecBatch::empty(Arc::clone(schema)));
    }
    if schema.fields().is_empty() && batches.iter().all(|b| b.batch().weights.is_none()) {
        return Ok(ExecBatch::new(zero_col_record_batch(
            Arc::clone(schema),
            entries.len(),
        )?));
    }
    if batches.len() == 1 {
        let idx = UInt32Array::from(entries.iter().map(|e| e.row_idx).collect::<Vec<_>>());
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
    let picks = entries
        .iter()
        .map(|entry| (entry.batch_idx as usize, entry.row_idx as usize))
        .collect::<Vec<_>>();
    let gather = |arrays: Vec<&dyn Array>| interleave(&arrays, &picks);
    let columns = (0..schema.fields().len())
        .map(|column| {
            gather(
                batches
                    .iter()
                    .map(|b| b.batch().batch.column(column).as_ref())
                    .collect(),
            )
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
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
            spill_gate: SpillGate::default(),
            shared: Mutex::new(SortShared::new()),
            output,
        }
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
            && row_keys.iter().all(|key| key >= &worst.key)
        {
            return Ok(true);
        }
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
        for (row_idx, key) in (0..n_u32).zip(row_keys) {
            if local.heap.len() < self.heap_cap {
                local.heap.push(TopKEntry {
                    key,
                    batch_idx,
                    row_idx,
                });
            } else if let Some(worst) = local.heap.peek()
                && key < worst.key
            {
                local.heap.pop();
                local.heap.push(TopKEntry {
                    key,
                    batch_idx,
                    row_idx,
                });
            }
        }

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

        Ok(true)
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
