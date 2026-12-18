use super::*;

pub struct DistinctLocal {
    /// A key's id is its row position across `kept_batches`.
    pub(super) index: GroupIndex,
    /// Net weight by id.
    pub(super) weights: Vec<i128>,
    pub(super) kept_batches: Vec<RecordBatch>,
    kept_bytes: usize,
    pub(super) reservation: Option<MemoryReservation>,
    pub(super) progress: Option<SpillWorkspace>,
}

impl DistinctLocal {
    pub(super) fn new(kind: KeyKind, reservation: Option<MemoryReservation>) -> Self {
        Self {
            index: GroupIndex::new(kind),
            weights: Vec::new(),
            kept_batches: Vec::new(),
            kept_bytes: 0,
            reservation,
            progress: None,
        }
    }

    #[cfg(test)]
    pub(in crate::exec::pipeline) fn retains_payload_at(&self, original: *const u8) -> bool {
        self.kept_batches.iter().any(|batch| {
            batch
                .column(1)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .data_buffers()[0]
                .as_ptr()
                == original
        })
    }

    pub(super) fn estimated_memory_bytes(&self) -> usize {
        self.kept_bytes
            .saturating_add(self.index.memory_bytes())
            .saturating_add(self.weights.capacity().saturating_mul(size_of::<i128>()))
    }

    /// Index, weight and batch-list slots for `rows` distinct rows.
    fn fixed_bytes(&self, rows: usize) -> usize {
        self.index.fixed_bytes(rows).saturating_add(
            id_capacity(rows).saturating_mul(size_of::<i128>() + size_of::<RecordBatch>()),
        )
    }

    pub(super) fn replay_batch(&mut self, batch: &ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        self.apply_batch(&mut Some(batch.clone()), ctx)
    }

    /// The full input stays in the slot on refusal. Unique, solely owned input can move
    /// into the table after admission without gathering a second copy of its payload.
    fn apply_batch(&mut self, input: &mut Option<ExecBatch>, ctx: &ExecContext<'_>) -> Result<()> {
        let batch = input.as_ref().expect("DISTINCT input");
        let _phase = crate::exec::spill::workspace::phase_scope("distinct_admit");
        checked_row_count_u32(batch.num_rows(), "distinct consume")?;
        let (keys, workspace) =
            replay_row_keys(&batch.batch, batch.num_columns(), self.index.kind(), ctx)?;
        let weights = batch.weights_slice();
        let mut count = 0usize;
        let mut key_bytes = 0usize;
        let mut widest = 0usize;
        let mut gather_bytes = 0usize;
        for (row, key) in keys.new_keys(
            |key| self.index.get(key).is_some(),
            |row| weights.is_none_or(|weights| weights[row] != 0),
        ) {
            count += 1;
            key_bytes = key_bytes.saturating_add(key.byte_len());
            widest = widest.max(key.byte_len());
            gather_bytes = gather_bytes.saturating_add(spill_gather_row_bytes(&batch.batch, row));
        }
        let reservation = self.reservation.as_ref().expect("DISTINCT reservation");
        let zero_copy = count == batch.num_rows()
            && batch.weights.is_none()
            && matches!(&batch.ownership, BatchOwnership::Charged(owner)
                if Arc::strong_count(owner) == 1
                   && Arc::ptr_eq(owner.manager(), reservation.manager()));
        if zero_copy {
            gather_bytes = 0;
        }
        if count > 0 && !zero_copy {
            // take() allocates descriptors and validity, then view compaction copies payload.
            gather_bytes = gather_bytes
                .saturating_mul(2)
                .saturating_add(batch.num_columns().saturating_add(1).saturating_mul(384));
        }
        let fixed = self.fixed_bytes(self.index.len());
        let next_fixed = self.fixed_bytes(self.index.len().saturating_add(count));
        // The previous allocation stays live through a geometric resize.
        let (fixed_growth, old_allocations) = if next_fixed > fixed {
            (next_fixed, fixed)
        } else {
            (0, 0)
        };
        self.reservation
            .as_mut()
            .expect("DISTINCT replay reservation")
            .try_grow(
                fixed_growth
                    .saturating_add(self.index.arena_growth(key_bytes, widest))
                    .saturating_add(gather_bytes),
            )?;
        if count > 0 {
            self.index.reserve(count, key_bytes, widest)?;
        }

        let rows = self.update_weights(batch, &keys)?;
        drop((keys, workspace));
        debug_assert_eq!(rows.len(), count);
        if !rows.is_empty() {
            let kept = if zero_copy {
                let mut owned = input.take().unwrap();
                let mut charge = owned
                    .take_exclusive_reservation()
                    .expect("sole DISTINCT owner");
                self.reservation.as_mut().unwrap().absorb(&mut charge);
                owned.batch
            } else if batch.num_columns() == 0 {
                zero_col_record_batch(batch.schema(), rows.len())?
            } else {
                let indices = UInt32Array::from(rows);
                compact_owned_byte_view_record_batch(take::take_record_batch(
                    &batch.batch,
                    &indices,
                )?)?
            };
            let live = record_batch_memory_bytes(&kept);
            debug_assert!(zero_copy || live <= gather_bytes);
            self.keep_batch(kept);
            self.reservation
                .as_mut()
                .unwrap()
                .shrink(old_allocations.saturating_add(gather_bytes.saturating_sub(live)));
        }
        Ok(())
    }

    fn keep_batch(&mut self, batch: RecordBatch) {
        self.kept_bytes = self
            .kept_bytes
            .saturating_add(record_batch_memory_bytes(&batch));
        self.kept_batches.push(batch);
    }

    /// Add one batch's weights. Returns the rows whose keys are new.
    fn update_weights(&mut self, batch: &ExecBatch, keys: &BatchKeys) -> Result<Vec<u32>> {
        let weights = batch.weights_slice();
        let mut new_rows = Vec::new();
        for row in 0..keys.len() {
            let weight = weights.map_or(1i64, |weights| weights[row]);
            if weight != 0 && self.add_weight(keys.key(row), i128::from(weight))? {
                new_rows.push(checked_row_count_u32(row, "distinct consume row")?);
            }
        }
        Ok(new_rows)
    }

    /// Add `weight` to `key`. Returns whether the key is new.
    fn add_weight(&mut self, key: KeyRef<'_>, weight: i128) -> Result<bool> {
        let (id, new) = self.index.insert(key)?;
        if new {
            self.weights.push(weight);
        } else {
            self.weights[id] = self.weights[id]
                .checked_add(weight)
                .ok_or_else(|| Error::SqlExec("Z-set weight overflow in DISTINCT".into()))?;
        }
        Ok(new)
    }

    pub(super) fn spill_weights(
        self,
        writer: &mut RadixPartitionWriter,
        key_type: Option<DataType>,
        hasher: PartitionHasher,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let DistinctLocal {
            mut index,
            weights,
            kept_batches,
            mut reservation,
            ..
        } = self;
        let mut retire = |bytes: usize| {
            if let Some(res) = reservation.as_mut() {
                res.shrink(bytes);
            }
        };
        retire(index.release_slots());
        let mut id = 0;
        let mut typed = Vec::with_capacity(9);
        let key_type = key_type.unwrap_or(DataType::VarBytes);
        let partitions = writer.num_partitions();
        let mut wrote = false;
        for batch in kept_batches {
            let mut chunk = DistinctWeightChunk::new(ctx);
            for row in 0..batch.num_rows() {
                if row.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                    check_aggregate_spill_cancellation(ctx)?;
                }
                let mut weight = weights[id];
                let key = index.key(id);
                let pid = hasher.partition_of(key.canonical(key_type, &mut typed), partitions);
                let pid = pid as u16;
                id += 1;
                retire(index.release_keys_before(id));
                let width = distinct_row_workspace(&batch, row);
                while weight != 0 {
                    if chunk.rows.should_flush(width, ctx) {
                        chunk.write(&batch, writer, ctx)?;
                        wrote = true;
                    }
                    if chunk.rows.reserve(&batch, width).is_err() {
                        if !chunk.rows.is_empty() {
                            chunk.write(&batch, writer, ctx)?;
                            wrote = true;
                        }
                        // Other workers may have used free memory since the last scatter.
                        // Retire this writer's staged inputs before rejecting a spill row.
                        check_aggregate_spill_cancellation(ctx)?;
                        writer.flush_all_staged(ctx.stats)?;
                        chunk.rows.reserve(&batch, width)?;
                    }
                    let piece = weight.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
                    weight -= i128::from(piece);
                    chunk.rows.push(row)?;
                    chunk.weights.push(piece);
                    chunk.partitions.push(pid);
                }
            }
            if !chunk.rows.is_empty() {
                chunk.write(&batch, writer, ctx)?;
                wrote = true;
            }
            let bytes = record_batch_memory_bytes(&batch);
            drop(batch);
            retire(bytes);
        }
        Ok(wrote)
    }

    fn emit_positive_to_spool(
        self,
        schema: &SchemaRef,
        output: &SpoolBuffer,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let DistinctLocal {
            index,
            weights,
            kept_batches,
            mut reservation,
            ..
        } = self;
        let mut retire = |bytes: usize| {
            if let Some(res) = reservation.as_mut() {
                res.shrink(bytes);
            }
        };
        // Emission reads rows and weights only.
        let bytes = index.memory_bytes();
        drop(index);
        retire(bytes);
        let mut weights = weights.iter();
        for batch in kept_batches {
            let mut chunk = DistinctRowChunk::new(ctx);
            for row in 0..batch.num_rows() {
                if row.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                    check_aggregate_spill_cancellation(ctx)?;
                }
                if *weights.next().expect("DISTINCT weights follow the rows") > 0 {
                    let width = distinct_row_workspace(&batch, row);
                    if chunk.should_flush(width, ctx) {
                        chunk.emit(&batch, schema, output, ctx)?;
                    }
                    if let Err(error) = chunk.reserve(&batch, width) {
                        if chunk.rows.is_empty() {
                            return Err(error);
                        }
                        chunk.emit(&batch, schema, output, ctx)?;
                        chunk.reserve(&batch, width)?;
                    }
                    chunk.push(row)?;
                }
            }
            if !chunk.rows.is_empty() {
                chunk.emit(&batch, schema, output, ctx)?;
            }
            let bytes = record_batch_memory_bytes(&batch);
            drop(batch);
            retire(bytes);
        }
        Ok(())
    }
}

pub(super) fn distinct_row_workspace(batch: &RecordBatch, row: usize) -> usize {
    spill_gather_row_bytes(batch, row)
        .saturating_mul(2)
        .saturating_add(32)
}

pub(super) struct DistinctRowChunk {
    rows: Vec<u32>,
    memory: MemoryReservation,
}

impl DistinctRowChunk {
    fn new(ctx: &ExecContext<'_>) -> Self {
        Self {
            rows: Vec::new(),
            memory: ctx.reserve_memory("distinct_gather"),
        }
    }

    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub(super) fn push(&mut self, row: usize) -> Result<()> {
        self.rows
            .push(checked_row_count_u32(row, "DISTINCT stored row")?);
        Ok(())
    }

    fn should_flush(&self, width: usize, ctx: &ExecContext<'_>) -> bool {
        !self.rows.is_empty()
            && (self.rows.len() >= ctx.target_batch_size().min(DISTINCT_STEP_ROWS)
                || self.memory.reserved().saturating_add(width) > self.memory.limit_bytes() / 32)
    }

    pub(super) fn reserve(&mut self, batch: &RecordBatch, width: usize) -> Result<()> {
        let overhead = if self.rows.is_empty() {
            batch.num_columns().saturating_add(1).saturating_mul(384)
        } else {
            0
        };
        self.memory.try_grow(width.saturating_add(overhead))?;
        Ok(())
    }

    fn take(&mut self, source: &RecordBatch) -> Result<RecordBatch> {
        let rows = UInt32Array::from(std::mem::take(&mut self.rows));
        if source.num_columns() == 0 {
            zero_col_record_batch(source.schema(), rows.len())
        } else {
            compact_owned_byte_view_record_batch(take::take_record_batch(source, &rows)?)
        }
    }

    fn emit(
        &mut self,
        source: &RecordBatch,
        schema: &SchemaRef,
        output: &SpoolBuffer,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        check_aggregate_spill_cancellation(ctx)?;
        let batch = self.take(source)?;
        let batch = if batch.schema_ref() == schema {
            batch
        } else if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), batch.num_rows())?
        } else {
            let (_, columns, _) = batch.into_parts();
            RecordBatch::try_new(Arc::clone(schema), columns)?
        };
        let live = record_batch_memory_bytes(&batch);
        let batch_res = self.memory.try_split_off(live, "distinct_emit_batch");
        self.memory.release_all();
        // Attach the batch's exact reservation so `SpoolBuffer` absorbs it with zero double-count
        // (`F-012`).
        output.push_batch_checked(ExecBatch::new(batch).attach_reservation(batch_res), ctx)?;
        Ok(())
    }
}

pub(super) struct DistinctWeightChunk {
    pub(super) rows: DistinctRowChunk,
    pub(super) weights: Vec<i64>,
    pub(super) partitions: Vec<u16>,
}

impl DistinctWeightChunk {
    pub(super) fn new(ctx: &ExecContext<'_>) -> Self {
        Self {
            rows: DistinctRowChunk::new(ctx),
            weights: Vec::new(),
            partitions: Vec::new(),
        }
    }

    pub(super) fn write(
        &mut self,
        source: &RecordBatch,
        writer: &mut RadixPartitionWriter,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        check_aggregate_spill_cancellation(ctx)?;
        let weights = Int64Array::from(std::mem::take(&mut self.weights));
        let batch = ExecBatch::with_weights(self.rows.take(source)?, weights)?;
        let partitions = std::mem::take(&mut self.partitions);
        let live = exec_batch_memory_bytes(&batch)
            .saturating_add(partitions.capacity().saturating_mul(size_of::<u16>()));
        let spare = self.rows.memory.reserved().saturating_sub(live);
        let max_row = (0..batch.num_rows())
            .map(|row| spill_gather_row_bytes(&batch.batch, row).saturating_add(8))
            .max()
            .unwrap_or(0);
        let headroom = spill_write_row_headroom(batch.num_columns(), max_row)
            .max(spill_schema_bytes(batch.batch.schema_ref()));
        // The gather's temporary indexes and buffers are gone. Reuse their charge
        // for the writer's indivisible-row workspace and release the rest.
        let workspace = self.rows.memory.split_off(spare.min(headroom));
        self.rows.memory.shrink(spare - workspace.reserved());
        writer.write_batch_by_partitions_with_workspace(
            &batch,
            &partitions,
            ctx.stats,
            workspace,
        )?;
        drop((batch, partitions));
        self.rows.memory.release_all();
        Ok(())
    }
}

/// Unified Z-set `Distinct` pipeline breaker with radix-partitioned Z-set spill:
/// - Unweighted inputs (`weights = None`) contribute `+1` per row (`SELECT DISTINCT`).
/// - Weighted inputs (`weights = Some(w)`, e.g., from `NegateOp`) contribute `w[i]` (`EXCEPT`).
/// - Emits every unique row whose consolidated net weight is `> 0` once into `output`.
pub struct DistinctSink {
    schema: SchemaRef,
    /// The only column's type, for a typed index to encode partition keys.
    key_type: Option<DataType>,
    key_kind: KeyKind,
    pub(super) hasher: PartitionHasher,
    pub(super) spilled: AtomicBool,
    pub(super) partitioner: Mutex<Option<RadixPartitionWriter>>,
    pub(super) global: Mutex<DistinctLocal>,
    output: Arc<SpoolBuffer>,
}

impl DistinctSink {
    pub fn new(schema: SchemaRef, output: Arc<SpoolBuffer>) -> Self {
        let key_type = match schema.fields().as_ref() {
            [field] => DataType::from_arrow_type(field.data_type()),
            _ => None,
        };
        let key_kind = KeyKind::for_types(key_type.as_slice());
        Self {
            schema,
            key_type,
            key_kind,
            hasher: PartitionHasher::random(),
            spilled: AtomicBool::new(false),
            partitioner: Mutex::new(None),
            global: Mutex::new(DistinctLocal::new(key_kind, None)),
            output,
        }
    }

    fn empty_table(&self, reservation: Option<MemoryReservation>) -> DistinctLocal {
        DistinctLocal::new(self.key_kind, reservation)
    }

    fn row_progress(&self, row_bytes: usize) -> usize {
        row_bytes
            .saturating_mul(7)
            .saturating_add(
                self.schema
                    .fields()
                    .len()
                    .saturating_add(1)
                    .saturating_mul(384),
            )
            .saturating_add(2048)
    }

    /// Radix staging can still own a loan from the previous drain. Flush
    /// that staging before rejecting the next row, even on an empty local.
    fn restore_progress(
        &self,
        progress: &mut SpillWorkspace,
        target: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if progress.ensure(target)? {
            return Ok(());
        }
        check_aggregate_spill_cancellation(ctx)?;
        if let Some(writer) = self.partitioner.lock().unwrap().as_mut() {
            writer.flush_all_staged(ctx.stats)?;
        }
        let missing = progress.shortfall(target);
        crate::exec::pipeline::pressure::admit_with_relief(
            ctx,
            "set_distinct_progress",
            missing,
            || {
                if progress.ensure(target)? {
                    Ok(())
                } else {
                    let manager = ctx.memory_manager();
                    Err(Error::MemoryLimitExceeded {
                        requested: manager
                            .used_bytes()
                            .saturating_add(progress.shortfall(target)),
                        limit: manager.limit_bytes(),
                    })
                }
            },
        )
    }

    pub(super) fn drain_local(
        &self,
        local: &mut DistinctLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let mut progress = local.progress.take().expect("set worker credit");
        let drained = std::mem::replace(
            local,
            self.empty_table(Some(ctx.reserve_memory("distinct_local"))),
        );
        let result = self.spill_local_to_partitioner(drained, Some(&mut progress), ctx);
        local.progress = Some(progress);
        result
    }

    /// Spill `local` on `progress`. The caller keeps the credit for later drains.
    fn spill_local_to_partitioner(
        &self,
        local: DistinctLocal,
        progress: Option<&mut SpillWorkspace>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        match progress {
            Some(progress) => use_distinct_progress(progress, "set_distinct_progress", ctx, || {
                self.write_partitioned(local, ctx)
            }),
            None => self.write_partitioned(local, ctx),
        }
    }

    /// A finished worker hands its credit to the global table. Finalize spends
    /// the largest one to spill that table and emit every replayed partition.
    fn retain_progress(&self, progress: Option<SpillWorkspace>) {
        keep_larger_progress(&mut self.global.lock().unwrap().progress, progress);
    }

    fn write_partitioned(&self, local: DistinctLocal, ctx: &ExecContext<'_>) -> Result<()> {
        let mut guard = self.partitioner.lock().unwrap();
        let budget = ctx.memory_manager().spill_trigger_bytes();
        let num_parts = choose_partition_count(budget);
        let pw = guard.get_or_insert_with(|| {
            RadixPartitionWriter::new(
                Arc::clone(&self.schema),
                true,
                num_parts,
                ctx.query_id(),
                Arc::clone(ctx.spill_manager()),
                ctx.reserve_memory("distinct_part"),
                budget / 2,
            )
            .with_coalesced_blocks()
        });
        if local.spill_weights(pw, self.key_type, self.hasher, ctx)? {
            self.spilled.store(true, AtomicOrdering::Release);
        }
        Ok(())
    }
}

impl PipelineSink for DistinctSink {
    type LocalState = DistinctLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        let reservation = ctx.reserve_memory("distinct_local");
        // The set writer needs more than the hash aggregate on the first
        // row. Fund fixed framing plus a bounded byte-view allowance before
        // workers start reading. Wider rows can request sibling relief.
        let columns = self.schema.fields();
        let variable = columns.iter().any(|f| {
            matches!(
                f.data_type(),
                arrow_schema::DataType::Utf8View | arrow_schema::DataType::BinaryView
            )
        });
        let base = crate::exec::spill::run_file::spill_gather_row_base_bytes(columns.len());
        let minimum = self.row_progress(base.saturating_add(if variable { 256 } else { 0 }));
        let progress = init_distinct_progress(&reservation, "set_distinct_progress", minimum, ctx)?;
        let mut local = self.empty_table(Some(reservation));
        local.progress = Some(progress);
        Ok(local)
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let _scope = crate::exec::spill::workspace::admission_scope("distinct", "consume");
        check_aggregate_spill_cancellation(ctx)?;
        if batch.is_empty() {
            return Ok(true);
        }
        // The high-water mark may include a wider previous batch or
        // startup headroom still lent to the radix writer's index. Only
        // this batch's drain credit is mandatory. Restore surplus lazily.
        let target = self
            .row_progress(spill_gather_max_row_bytes(&batch.batch))
            .max(distinct_progress_base_bytes(ctx));
        if !local.progress.as_mut().unwrap().ensure(target)? {
            if !local.index.is_empty() {
                self.drain_local(local, ctx)?;
            }
            self.restore_progress(local.progress.as_mut().unwrap(), target, ctx)?;
        }

        let n = batch.num_rows();
        let mut original = Some(batch);
        let mut start = 0;
        let mut chunk = AGG_REPLAY_ROWS;
        while start < n {
            check_aggregate_spill_cancellation(ctx)?;
            let rows = chunk.min(n - start);
            let mut input = if rows == n {
                original.take()
            } else {
                Some(original.as_ref().unwrap().slice(start, rows))
            };
            match local.apply_batch(&mut input, ctx) {
                Ok(()) => {}
                Err(Error::MemoryLimitExceeded { .. }) if rows > 1 => {
                    // Safe to retry: replay admits the keys and new rows before changing weights.
                    if rows == n {
                        original = input;
                    }
                    chunk = rows.div_ceil(2);
                    continue;
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    if !local.index.is_empty() {
                        self.drain_local(local, ctx)?;
                        if rows == n {
                            original = input;
                        }
                        continue;
                    }
                    self.restore_progress(local.progress.as_mut().unwrap(), target, ctx)?;
                    let mut progress = local.progress.take().unwrap();
                    let admitted =
                        use_distinct_progress(&mut progress, "set_distinct_progress", ctx, || {
                            local.apply_batch(&mut input, ctx)
                        });
                    local.progress = Some(progress);
                    if let Err(Error::MemoryLimitExceeded { .. }) = admitted {
                        return Err(distinct_progress_refusal(
                            "set_distinct_progress",
                            target,
                            ctx,
                        ));
                    }
                    admitted?;
                    // Return the singleton loan to the credit before accepting more input.
                    self.drain_local(local, ctx)?;
                }
                Err(err) => return Err(err),
            }
            start += rows;
            // Every step keeps its new rows as one batch, and a drain routes batch by batch, so
            // small steps end as small spill blocks. Grow back after a refusal.
            if rows == chunk {
                chunk = (chunk * 2).min(DISTINCT_STEP_ROWS);
            }
            if !local.index.is_empty() && ctx.memory_manager().should_spill() {
                self.drain_local(local, ctx)?;
            }
        }
        Ok(true)
    }

    /// This worker's retained rows and keys; the protected progress credit is not relievable.
    fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
        if local.index.is_empty() {
            0
        } else {
            local
                .reservation
                .as_ref()
                .map_or(0, MemoryReservation::reserved)
        }
    }

    /// Spill this worker's rows to the shared partitioner on its protected credit, as `consume`
    /// does when its own admission is refused.
    fn relieve_pressure(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        let released = self.relievable_bytes(local);
        if released == 0 {
            return Ok(0);
        }
        let _scope = crate::exec::spill::workspace::admission_scope("distinct", "relief");
        self.drain_local(local, ctx)?;
        Ok(released)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        let _scope = crate::exec::spill::workspace::admission_scope("distinct", "combine");
        if ctx.is_cancelled() {
            *self.global.lock().unwrap() = self.empty_table(None);
            return Err(Error::Cancelled);
        }
        if local.index.is_empty() {
            self.retain_progress(local.progress.take());
            return Ok(());
        }
        if self.spilled.load(AtomicOrdering::Acquire) {
            self.drain_local(&mut local, ctx)?;
            self.retain_progress(local.progress.take());
            return Ok(());
        }

        let mut global = self.global.lock().unwrap();
        let mut concat_res = ctx.reserve_memory("distinct_combine_concat");
        let local_bytes = local.estimated_memory_bytes();
        let table_growth = global
            .fixed_bytes(global.index.len().saturating_add(local.index.len()))
            .saturating_add(global.index.arena_merge_growth(&local.index));
        let gather = local.kept_bytes.saturating_mul(2).saturating_add(
            self.schema
                .fields()
                .len()
                .saturating_add(1)
                .saturating_mul(384),
        );
        let required = local_bytes
            .saturating_add(table_growth)
            .saturating_add(gather)
            .saturating_add(local.index.len().saturating_mul(size_of::<u32>()));
        if !matches!(concat_res.try_grow(required), Ok(MemoryPressure::Ok)) {
            drop(concat_res);
            drop(global);
            self.drain_local(&mut local, ctx)?;
            self.retain_progress(local.progress.take());
            return Ok(());
        }
        let DistinctLocal {
            index: mut local_index,
            weights: local_weights,
            kept_batches: local_kept_batches,
            reservation: mut local_res,
            progress,
            ..
        } = local;
        keep_larger_progress(&mut global.progress, progress);
        let local_rb = concat_record_batches(&self.schema, &local_kept_batches)?;
        drop(local_kept_batches);
        if let Some(res) = local_res.as_mut() {
            res.absorb(&mut concat_res);
        }
        checked_row_count_u32(local_rb.num_rows(), "distinct combine")?;

        if ctx.is_cancelled() {
            *global = self.empty_table(None);
            return Err(Error::Cancelled);
        }
        let mut new_indices: Vec<u32> = Vec::new();

        local_index.release_slots();
        for (row, weight) in local_weights.into_iter().enumerate() {
            if row & 1023 == 0 && ctx.is_cancelled() {
                *global = self.empty_table(None);
                return Err(Error::Cancelled);
            }
            if weight != 0 && global.add_weight(local_index.key(row), weight)? {
                new_indices.push(checked_row_count_u32(row, "distinct combine local row")?);
            }
        }
        drop(local_index);

        if !new_indices.is_empty() {
            let unique_rb = if self.schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(&self.schema), new_indices.len())?
            } else if new_indices.len() == local_rb.num_rows() {
                compact_sparse_byte_view_record_batch(local_rb)?
            } else {
                let idx_arr = UInt32Array::from(new_indices);
                compact_sparse_byte_view_record_batch(take::take_record_batch(
                    &local_rb, &idx_arr,
                )?)?
            };
            if ctx.is_cancelled() {
                *global = self.empty_table(None);
                return Err(Error::Cancelled);
            }
            global.kept_bytes = global
                .kept_bytes
                .saturating_add(record_batch_memory_bytes(&unique_rb));
            global.kept_batches.push(unique_rb);
        }

        let est = global.estimated_memory_bytes();
        let kept_bytes = global.kept_bytes;
        let res = global
            .reservation
            .get_or_insert_with(|| ctx.reserve_memory("distinct_global"));
        if let Some(mut lr) = local_res.take() {
            res.absorb(&mut lr);
        }
        res.absorb(&mut concat_res);
        let over_budget = match res.resize(est) {
            // Leave room under the hard cap to gather the surviving rows.
            Ok(MemoryPressure::Ok) => kept_bytes > res.available_bytes(),
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };
        if over_budget && !global.index.is_empty() {
            let mut drained = std::mem::replace(&mut *global, self.empty_table(None));
            drop(global);
            let mut progress = drained.progress.take();
            let spilled = self.spill_local_to_partitioner(drained, progress.as_mut(), ctx);
            self.retain_progress(progress);
            spilled?;
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let global = {
            let mut guard = self.global.lock().unwrap();
            std::mem::replace(&mut *guard, self.empty_table(None))
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        if self.spilled.load(AtomicOrdering::Acquire) {
            // Keep completed spill output off the memory budget of downstream set
            // breakers, whose replay reads and radix indexes can still need that space.
            self.output.spill_output();
            // Workers handed their credits to the global table. Keep one until the
            // last replayed partition reaches the spool.
            let mut global = global;
            let mut progress = global.progress.take();
            if !global.index.is_empty() {
                self.spill_local_to_partitioner(global, progress.as_mut(), ctx)?;
            } else {
                drop(global);
            }
            let pw = self.partitioner.lock().unwrap().take();
            let parts = match pw {
                Some(w) => w.finish(ctx.stats)?,
                None => Vec::new(),
            };
            let mut stack: Vec<_> = parts
                .into_iter()
                .flatten()
                .rev()
                .map(|r| (AggregateSpillDepth::Radix(0), r))
                .collect();

            while let Some((depth, reader)) = stack.pop() {
                check_aggregate_spill_cancellation(ctx)?;
                let mut part_tbl =
                    self.empty_table(Some(ctx.reserve_memory("distinct_part_merge")));
                let replay = replay_aggregate_partition(&reader, depth, ctx, |batch| {
                    aggregate_replay_chunks(batch, ctx, |chunk| {
                        part_tbl.replay_batch(&chunk, ctx)
                    })?;
                    Ok((
                        part_tbl.index.len(),
                        part_tbl.reservation.as_ref().unwrap().reserved(),
                    ))
                })?;
                if let AggregateReplay::Split(error) = replay {
                    let table_memory = part_tbl
                        .reservation
                        .take()
                        .unwrap_or_else(|| ctx.reserve_memory("distinct_part_merge"));
                    drop(part_tbl);
                    stack.extend(aggregate_spill_children(
                        &reader,
                        &self.schema,
                        AggregateSpillKey::Columns(self.schema.fields().len()),
                        self.hasher,
                        depth,
                        error,
                        table_memory,
                        ctx,
                    )?);
                    continue;
                }

                drop(reader);
                match progress.as_mut() {
                    Some(progress) => {
                        use_distinct_progress(progress, "set_distinct_progress", ctx, || {
                            part_tbl.emit_positive_to_spool(&self.schema, &self.output, ctx)
                        })?
                    }
                    None => part_tbl.emit_positive_to_spool(&self.schema, &self.output, ctx)?,
                }
            }
            drop(progress);

            check_aggregate_spill_cancellation(ctx)?;
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        // Keep the combine credit until the last retained row can be handed to the spool.
        let mut global = global;
        if let Some(mut progress) = global.progress.take() {
            use_distinct_progress(&mut progress, "set_distinct_progress", ctx, || {
                global.emit_positive_to_spool(&self.schema, &self.output, ctx)
            })?;
        } else {
            global.emit_positive_to_spool(&self.schema, &self.output, ctx)?;
        }
        self.output.seal_checked(ctx)?;
        Ok(())
    }
}
