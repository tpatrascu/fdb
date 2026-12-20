use super::*;

/// Vectorized `Window` pipeline breaker with external sort + partition-at-a-time streaming spill,
/// writing `[input_cols..., window_cols...]` into a [`SpoolBuffer`].
pub struct WindowSink {
    input_schema: SchemaRef,
    output_schema: SchemaRef,
    partition_by: Vec<VecExpr>,
    order_by: Vec<SortKeySpec>,
    order_families: Mutex<SpillKeyFamilies>,
    funcs: Vec<VecWindowFunc>,
    spill_gate: SpillGate,
    pub(super) shared: Mutex<SortShared>,
    pub(super) output: Arc<SpoolBuffer>,
}

impl WindowSink {
    pub fn new(
        input_schema: SchemaRef,
        output_schema: SchemaRef,
        partition_by: Vec<VecExpr>,
        order_by: Vec<SortKeySpec>,
        funcs: Vec<VecWindowFunc>,
        output: Arc<SpoolBuffer>,
    ) -> Self {
        Self {
            input_schema,
            output_schema,
            partition_by,
            order_families: Mutex::new(SpillKeyFamilies::new(order_by.len())),
            order_by,
            funcs,
            spill_gate: SpillGate::default(),
            shared: Mutex::new(SortShared::new()),
            output,
        }
    }

    fn keys(&self) -> SortRunKeys<'_> {
        SortRunKeys {
            tie_rows: self.funcs.iter().any(|wf| wf.frame.has_range_offset()),
            partition_by: &self.partition_by,
            order_by: &self.order_by,
            order_families: &self.order_families,
        }
    }

    fn validate_config(&self) -> Result<()> {
        validate_window_funcs(
            &self.input_schema,
            &self.output_schema,
            &self.funcs,
            &self.order_by,
        )
    }

    pub(super) fn evaluator(&self) -> WindowPartitionEvaluator<'_> {
        WindowPartitionEvaluator {
            input_schema: &self.input_schema,
            output_schema: &self.output_schema,
            order_by: &self.order_by,
            funcs: &self.funcs,
            centers: None,
        }
    }
}

impl WindowSink {
    #[cfg(test)]
    pub(super) fn prepare_ram_window(
        &self,
        batches: &[ExecBatch],
        already_sorted: bool,
        ctx: &ExecContext<'_>,
    ) -> Result<(ExecBatch, MemoryReservation)> {
        self.evaluator()
            .prepare_ram_window(batches, already_sorted, &self.partition_by, ctx)
    }

    fn prepare_ram_window_staged(
        &self,
        staged: &[StagedBatch],
        already_sorted: bool,
        ctx: &ExecContext<'_>,
    ) -> Result<(ExecBatch, MemoryReservation)> {
        self.evaluator()
            .prepare_ram_window_staged(staged, already_sorted, &self.partition_by, ctx)
    }

    pub(super) fn emit_ram_window(
        &self,
        batch: ExecBatch,
        memory: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.evaluator()
            .emit_ram_window(batch, memory, ctx, &mut |out| {
                self.output.push_batch_checked(out, ctx)
            })
    }

    #[cfg(test)]
    pub(super) fn eval_and_emit_spilled_partition(
        &self,
        readers: &[Arc<RunFileReader>],
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.evaluator()
            .eval_and_emit_spilled_partition(readers, ctx, &mut |out| {
                self.output.push_batch_checked(out, ctx)
            })
    }

    fn eval_and_emit_spilled_runs(
        &self,
        readers: &[Arc<RunFileReader>],
        states: &mut [StreamingWinState],
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.evaluator()
            .eval_and_emit_spilled_runs(readers, states, ctx, &mut |out| {
                self.output.push_batch_checked(out, ctx)
            })
    }

    fn finalize_spilled(&self, runs: Vec<Arc<RunFileReader>>, ctx: &ExecContext<'_>) -> Result<()> {
        let keys = self.keys();
        // The input merge and replay need headroom between batches. Keep completed window
        // output on disk while either of those readers is still active.
        self.output.spill_output();

        // With no sort keys, all rows are a single unsorted partition.
        if keys.is_empty() {
            let mut state_memory = ctx.reserve_memory("window_whole_states");
            state_memory.try_grow(
                self.funcs
                    .len()
                    .saturating_mul(size_of::<StreamingWinState>()),
            )?;
            if let Some(mut states) = self
                .funcs
                .iter()
                .map(|wf| StreamingWinState::whole_partition(wf, false))
                .collect::<Option<Vec<_>>>()
            {
                // The original runs already support both passes of a whole-partition aggregate.
                self.eval_and_emit_spilled_runs(&runs, &mut states, ctx)?;
                return self.output.seal_checked(ctx);
            }
            drop(state_memory);
            let mut partition = WindowPartition::new(ctx);
            for r in runs {
                for b_idx in 0..r.block_count() {
                    partition.spill_before_read(
                        r.retained_block_read_bytes(b_idx)?.unwrap_or_default(),
                        ctx,
                    )?;
                    let eb = crate::exec::pipeline::pressure::read_block_with_relief(
                        &r,
                        b_idx,
                        "window_run_read",
                        ctx,
                    )?;
                    partition.push(eb, ctx)?;
                }
            }
            partition.emit(self, ctx)?;
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        let dirs = keys.dirs();
        let reduced = reduce_sorted_runs(
            runs,
            &self.input_schema,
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

        let sources = reduced.into_iter().map(MergeRunSource::OnDisk).collect();
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.input_schema),
            sources,
            MergeMode::RawSort,
            ctx.target_batch_size(),
            ctx.reserve_memory("window_merge"),
        )?;

        // Only consume the prefix from this WindowSink's own sort runs.
        // Both sides use the same expression order, runtime types and
        // NULLS FIRST policy. Never include ORDER BY or row tie bytes.
        let prefix = crate::exec::keys::OrderedPrefix::partition(&self.partition_by, ctx.params);
        let mut retained_key = ctx.reserve_memory("window_partition_boundary");
        let mut key_validator = keys.validator(ctx)?;
        let mut cur_part_key: Option<Vec<u8>> = None;
        let mut partition = WindowPartition::new(ctx);

        loop {
            partition.spill_before_read(cursor.next_raw_batch_headroom()?, ctx)?;
            let (eb, encoded) = if self.partition_by.is_empty() || key_validator.is_some() {
                let Some(eb) = cursor.next_payload_batch(ctx.cancelled)? else {
                    break;
                };
                (eb, None)
            } else {
                let Some((eb, k)) = cursor.next_batch(ctx.cancelled)? else {
                    break;
                };
                (eb, Some(k))
            };
            let n = eb.num_rows();
            if n == 0 {
                continue;
            }
            let mut partition_key_memory = ctx.reserve_memory("window_partition_keys");
            let fallback = if !self.partition_by.is_empty() && encoded.is_none() {
                Some(encode_partition_keys(
                    &eb.batch,
                    &self.partition_by,
                    ctx.params,
                    Some(&mut partition_key_memory),
                )?)
            } else {
                None
            };
            if let Some(validator) = key_validator.as_mut() {
                validator.validate(&eb.batch, &self.order_by, fallback.as_deref(), ctx)?;
            }
            if self.partition_by.is_empty() {
                partition.push(eb, ctx)?;
                continue;
            }
            let mut start = 0;
            for i in 0..n {
                let part_key = if let Some(keys) = &encoded {
                    prefix.extract(keys.key_at(i))?
                } else {
                    fallback.as_ref().unwrap()[i].as_slice()
                };
                let changed = cur_part_key.as_deref().is_some_and(|pk| pk != part_key);
                if changed {
                    if i > start {
                        let sl = eb.slice(start, i - start).compact_sparse_views()?;
                        partition.push(sl, ctx)?;
                    }
                    partition.emit(self, ctx)?;
                    start = i;
                    retained_key.resize(part_key.len())?;
                    cur_part_key = Some(part_key.to_vec());
                } else if cur_part_key.is_none() {
                    retained_key.resize(part_key.len())?;
                    cur_part_key = Some(part_key.to_vec());
                }
            }
            if start < n {
                let sl = if start == 0 {
                    eb
                } else {
                    eb.slice_owned(start, n - start).compact_sparse_views()?
                };
                partition.push(sl, ctx)?;
            }
        }
        drop(cursor);
        drop(key_validator);

        partition.emit(self, ctx)?;
        self.output.seal_checked(ctx)?;
        Ok(())
    }
}

impl PipelineSink for WindowSink {
    type LocalState = WindowLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        self.validate_config()?;
        Ok(WindowLocal::new(ctx.reserve_memory("window_local")))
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
            checked_row_count_u32(batch.num_rows(), "window")?;
            local.consume(
                batch,
                &self.input_schema,
                &self.keys(),
                &self.spill_gate,
                ctx,
            )?;
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        let mut shared = self.shared.lock().unwrap();
        if ctx.is_cancelled() {
            shared.clear();
            return Err(Error::Cancelled);
        }
        shared.combine(
            local,
            &self.input_schema,
            &self.keys(),
            &self.spill_gate,
            ctx,
        )
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        self.validate_config()?;
        let mut shared = {
            let mut guard = self.shared.lock().unwrap();
            std::mem::replace(&mut *guard, SortShared::new())
        };
        if ctx.is_cancelled() {
            shared.clear();
            return Err(Error::Cancelled);
        }
        if shared.staged.is_empty() && shared.spilled_runs.is_empty() {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        shared.flush_if_needed(&self.input_schema, &self.keys(), ctx)?;
        if !shared.spilled_runs.is_empty() {
            return self.finalize_spilled(shared.spilled_runs, ctx);
        }

        match self.prepare_ram_window_staged(&shared.staged, false, ctx) {
            Ok((batch, memory)) => {
                shared.clear();
                self.emit_ram_window(batch, memory, ctx)?;
                self.output.seal_checked(ctx)
            }
            Err(Error::MemoryLimitExceeded { .. }) => {
                shared.flush(&self.input_schema, &self.keys(), ctx)?;
                self.finalize_spilled(shared.spilled_runs, ctx)
            }
            Err(error) => Err(error),
        }
    }
}
