use super::*;

/// Emit unmatched left rows for NULL join keys or empty build partitions without writing them to disk.
#[allow(clippy::too_many_arguments)]
pub(super) fn emit_unmatched_left_rows(
    left_batch: &ExecBatch,
    indices: &[u32],
    kind: JoinKind,
    right_num_cols: usize,
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    if indices.is_empty() {
        return Ok(true);
    }
    let rows = indices.iter().copied();
    match kind {
        JoinKind::Inner | JoinKind::Cross | JoinKind::Semi => Ok(true),
        JoinKind::Asof => unreachable!("ASOF join executes via TemporalJoinProbeOp"),
        JoinKind::Anti => for_each_left_index_chunk(left_batch, rows, chunk_size, ctx, |slice| {
            let out = if left_batch.num_columns() == 0 {
                ExecBatch::new(zero_col_record_batch(
                    Arc::clone(output_schema),
                    slice.len(),
                )?)
            } else {
                left_batch
                    .take(&UInt32Array::from(slice.to_vec()))?
                    .compact_sparse_views()?
            };
            emit(out)
        }),
        JoinKind::Left | JoinKind::Full | JoinKind::Single => {
            for_each_left_index_chunk(left_batch, rows, chunk_size, ctx, |slice| {
                let out =
                    build_null_padded_left(left_batch, slice, right_num_cols, output_schema, ctx)?
                        .compact_sparse_views()?;
                emit(out)
            })
        }
        JoinKind::Mark { .. } => {
            for_each_left_index_chunk(left_batch, rows, chunk_size, ctx, |slice| {
                let n = slice.len();
                let mut cols = Vec::with_capacity(output_schema.fields().len());
                if left_batch.num_columns() > 0 {
                    let idx_arr = UInt32Array::from(slice.to_vec());
                    let taken_l = take::take_record_batch(&left_batch.batch, &idx_arr)?;
                    cols.extend_from_slice(taken_l.columns());
                }
                cols.push(Arc::new(BooleanArray::new(
                    BooleanBuffer::new_unset(n),
                    None,
                )));
                let out = RecordBatch::try_new(Arc::clone(output_schema), cols)?;
                let out = finalize_derived_join_batch(out, &[left_batch], ctx, "join_mark_output")?
                    .compact_sparse_views()?;
                emit(out)
            })
        }
    }
}

enum HashJoinProbeLocalInner {
    InMemory {
        matched_right: Vec<u8>,
        matched_right_res: Option<MemoryReservation>,
        next_unmatched_right: usize,
    },
    Grace(Box<GraceProbeState>),
}

/// Per-worker local state for [`HashJoinProbeOp`].
pub struct HashJoinProbeLocal(HashJoinProbeLocalInner);

impl HashJoinProbeLocal {
    #[cfg(test)]
    pub(super) fn in_memory() -> Self {
        Self(HashJoinProbeLocalInner::InMemory {
            matched_right: Vec::new(),
            matched_right_res: None,
            next_unmatched_right: 0,
        })
    }
}

/// Probe-side vectorized streaming operator for `HashJoin` (in-memory parallel fast path +
/// incremental out-of-core Grace Hash Join with recursive re-partitioning and skew fallback).
pub struct HashJoinProbeOp {
    pub(super) state: Arc<HashJoinState>,
    pub(super) kind: JoinKind,
    pub(super) left_keys: Vec<VecExpr>,
    pub(super) residual_on: Option<VecExpr>,
    /// Combined `[left_cols..., right_cols...]` schema (used for residual evaluation and
    /// `Inner`/`Cross`/`Left`/`Single` output).
    pub(super) combined_schema: SchemaRef,
    /// Output schema of this join (differs from `combined_schema` for `Semi`/`Anti`/`Mark`).
    pub(super) output_schema: SchemaRef,
}

impl HashJoinProbeOp {
    pub fn new(
        state: Arc<HashJoinState>,
        kind: JoinKind,
        left_keys: Vec<VecExpr>,
        residual_on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            state,
            kind,
            left_keys,
            residual_on,
            combined_schema,
            output_schema,
        }
    }

    #[inline]
    fn validate_keys(&self) -> Result<()> {
        self.state.validate_build_keys()?;
        if self.left_keys.len() != self.state.right_keys.len() {
            return Err(Error::InvalidSchema(format!(
                "hash join left_keys length ({}) does not match right_keys length ({})",
                self.left_keys.len(),
                self.state.right_keys.len()
            )));
        }
        Ok(())
    }

    /// Probe one `left_batch` against the in-memory join table.
    fn probe_batch_against_table(
        &self,
        left_batch: &ExecBatch,
        tbl: &HashJoinTable,
        mut matched_right: Option<&mut [u8]>,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let n_left = left_batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        checked_row_count_u32(n_left, "hash join probe")?;
        let right_batch = &tbl.right_exec;
        let chunk_size = ctx.target_batch_size().max(1);

        if let JoinKeys::Fixed { build } = tbl.strategy {
            let probe = direct_fixed(&self.left_keys)
                .ok_or_else(|| Error::InvalidSchema("missing typed probe slot".into()))?;
            let keys = fixed_keys(&left_batch.batch, probe)?;
            let right = fixed_keys(&right_batch.batch, build)?;
            let mut heads = [EMPTY_SLOT; FIXED_PROBE_ROWS];
            for offset in (0..n_left).step_by(chunk_size) {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let len = (n_left - offset).min(chunk_size);
                let sub = left_batch.slice(offset, len);
                let mut eval = JoinStreamEvaluator::new(
                    &sub,
                    right_batch,
                    self.kind,
                    self.residual_on.as_ref(),
                    &self.combined_schema,
                    &self.output_schema,
                    ctx,
                )?
                .with_matched_right(matched_right.as_deref_mut());
                #[cfg(any(test, feature = "test-hooks"))]
                {
                    crate::exec::profile::event("typed_probe", 0);
                    crate::exec::profile::observe(|p| p.typed_rows += len);
                }
                for start in (0..len).step_by(FIXED_PROBE_ROWS) {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let heads = &mut heads[..(len - start).min(FIXED_PROBE_ROWS)];
                    with_fixed_keys!(keys, |keys| with_fixed_keys!(right, |right| {
                        fixed_heads(tbl, keys, right, offset + start, heads);
                        Ok(())
                    }))?;
                    for (i, &head) in heads.iter().enumerate() {
                        let matches = HashJoinMatchIter {
                            next: &tbl.next,
                            cur: head,
                        };
                        for r in matches {
                            match eval.push_candidate((start + i) as u32, r, emit)? {
                                ProbeAction::Continue => {}
                                ProbeAction::SkipLeftRow => break,
                                ProbeAction::StopPipeline => return Ok(false),
                            }
                        }
                    }
                }
                if !eval.finish(emit)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }

        let mut probe_cols = Vec::with_capacity(self.left_keys.len());
        let mut tmp_key = Vec::with_capacity(self.left_keys.len().saturating_mul(10));
        let mut probe_fams = Vec::with_capacity(self.left_keys.len());

        let mut offset = 0usize;
        while offset < n_left {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let take_l = (n_left - offset).min(chunk_size);
            let take_l_u32 = checked_row_count_u32(take_l, "hash join probe tile")?;
            let sub_left = left_batch.slice(offset, take_l);
            offset += take_l;

            probe_cols.clear();
            for k in &self.left_keys {
                probe_cols.push(k.eval(&sub_left.batch, ctx.params)?);
            }

            let mut eval = JoinStreamEvaluator::new(
                &sub_left,
                right_batch,
                self.kind,
                self.residual_on.as_ref(),
                &self.combined_schema,
                &self.output_schema,
                ctx,
            )?
            .with_matched_right(matched_right.as_deref_mut());

            for l_idx_u32 in 0..take_l_u32 {
                let l_idx = l_idx_u32 as usize;
                probe_fams.clear();
                if !encode_join_row_key(
                    &probe_cols,
                    &self.state.null_safe,
                    l_idx,
                    &mut tmp_key,
                    Some(&mut probe_fams),
                )? {
                    continue;
                }
                if tbl.mixed_families || !tbl.has_compatible_families(&probe_fams) {
                    match tbl.probe_fallback_each(
                        &probe_cols,
                        l_idx,
                        &self.state.null_safe,
                        ctx,
                        |r_idx| eval.push_candidate(l_idx_u32, r_idx, emit),
                    )? {
                        ProbeAction::Continue | ProbeAction::SkipLeftRow => {}
                        ProbeAction::StopPipeline => return Ok(false),
                    }
                } else {
                    for r_idx in tbl.probe_exact_iter(&tmp_key) {
                        match eval.push_candidate(l_idx_u32, r_idx, emit)? {
                            ProbeAction::Continue => {}
                            ProbeAction::SkipLeftRow => break,
                            ProbeAction::StopPipeline => return Ok(false),
                        }
                    }
                }
            }

            if !eval.finish(emit)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl VectorizedOp for HashJoinProbeOp {
    type LocalState = HashJoinProbeLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        self.validate_keys()?;
        if let Some(HashJoinMode::Spilled { readers, .. }) = self.state.mode.get() {
            Ok(HashJoinProbeLocal(HashJoinProbeLocalInner::Grace(
                Box::new(GraceProbeState::new(readers.acquire()?)),
            )))
        } else {
            Ok(HashJoinProbeLocal(HashJoinProbeLocalInner::InMemory {
                matched_right: Vec::new(),
                matched_right_res: None,
                next_unmatched_right: 0,
            }))
        }
    }

    fn supports_parallel(&self) -> bool {
        self.kind != JoinKind::Full
            && matches!(
                self.state.mode.get(),
                None | Some(HashJoinMode::InMemory { parallel: true, .. })
            )
    }

    fn process(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "HashJoinProbeOp does not support weighted Z-set batches".into(),
            ));
        }
        self.validate_keys()?;
        let mode = self.state.mode()?;
        let n_left = batch.num_rows();
        #[cfg(any(test, feature = "test-hooks"))]
        if self.state.recursive_build {
            crate::exec::profile::count("recursive_probe_rows", n_left);
        }
        if n_left == 0 {
            return Ok(true);
        }

        match mode {
            HashJoinMode::InMemory { table, .. } => {
                let HashJoinProbeLocalInner::InMemory {
                    matched_right,
                    matched_right_res,
                    ..
                } = &mut local.0
                else {
                    return Err(Error::SqlExec(
                        "in-memory hash join received Grace probe local state".into(),
                    ));
                };
                self.state.with_probe_credit(|| {
                    let mr_slice = if self.kind == JoinKind::Full {
                        let n_right = table.right_batch.num_rows();
                        if n_right > 0 && matched_right.is_empty() {
                            let bit_len = n_right.div_ceil(8);
                            let mut res = ctx.reserve_memory("join_matched_right");
                            res.try_grow(bit_len)?;
                            *matched_right = vec![0u8; bit_len];
                            *matched_right_res = Some(res);
                        }
                        (!matched_right.is_empty()).then_some(matched_right.as_mut_slice())
                    } else {
                        None
                    };
                    self.probe_batch_against_table(&batch, table, mr_slice, ctx, emit)
                })
            }
            HashJoinMode::Spilled {
                hasher,
                readers,
                right_families,
                mixed_families,
            } => {
                checked_row_count_u32(n_left, "grace hash join probe")?;
                if matches!(local.0, HashJoinProbeLocalInner::InMemory { .. }) {
                    local.0 = HashJoinProbeLocalInner::Grace(Box::new(GraceProbeState::new(
                        readers.acquire()?,
                    )));
                }
                let HashJoinProbeLocalInner::Grace(grace) = &mut local.0 else {
                    unreachable!()
                };
                let build_readers = grace.build_readers.as_ref().ok_or_else(|| {
                    Error::SqlExec("Grace hash join cannot accept input after flushing".into())
                })?;
                let num_partitions = build_readers.partitions.len();

                let _scope = admission_scope("hash_join", "probe_route");
                let template = ctx.reserve_memory("hash_join_probe_workspace");
                let mut workspace = grace
                    .write_workspace
                    .take()
                    .unwrap_or_else(|| SpillWorkspace::new(&template, template.label()));
                let route = n_left.saturating_mul(size_of::<u16>() + 4 * size_of::<u32>());
                let required =
                    grace_write_bytes(&batch.batch, self.left_keys.len(), num_partitions)
                        .saturating_add(route)
                        .max(workspace.required_bytes());
                if !workspace.ensure(required)? {
                    if let Some(writer) = grace.probe_partitioner.as_mut() {
                        writer.flush_all_staged(ctx.stats)?;
                    }
                    if !workspace.ensure(required)? {
                        return Err(grace_workspace_refusal(workspace.shortfall(required), ctx));
                    }
                }
                let result = workspace.drain(|| {
                    let mut routing = ctx.reserve_memory("hash_join_probe_route");
                    routing.try_grow(route)?;
                    let mut probe_cols = Vec::with_capacity(self.left_keys.len());
                    for k in &self.left_keys {
                        probe_cols.push(k.eval(&batch.batch, ctx.params)?);
                    }
                    let mut tmp_key = Vec::with_capacity(self.left_keys.len().saturating_mul(10));
                    let mut probe_fams = Vec::with_capacity(self.left_keys.len());
                    let mut part_ids = vec![u16::MAX; n_left];
                    let mut unmatched_indices: Vec<u32> = Vec::new();
                    let mut fallback_indices: Vec<u32> = Vec::new();

                    let mut encoder =
                        JoinRowEncoder::new(&probe_cols, &self.state.null_safe, &mut tmp_key);
                    for (l_idx, pid) in part_ids.iter_mut().enumerate().take(n_left) {
                        probe_fams.clear();
                        let Some(key) = encoder.encode(l_idx, Some(&mut probe_fams))? else {
                            unmatched_indices.push(l_idx as u32);
                            continue;
                        };
                        if *mixed_families || !families_compatible(&probe_fams, right_families) {
                            fallback_indices.push(l_idx as u32);
                            continue;
                        }
                        let p = hasher.partition_of(key, num_partitions);
                        if build_readers.partitions[p].is_none() {
                            unmatched_indices.push(l_idx as u32);
                        } else {
                            *pid = p as u16;
                        }
                    }

                    if !fallback_indices.is_empty() {
                        let build = build_readers.fallback_all_rows.as_ref().ok_or_else(|| {
                            Error::InvalidSchema(
                                "hash join probe key evaluated outside its fixed family".into(),
                            )
                        })?;
                        // Reserve the fallback read working set before writing any probe row.
                        // A block is bounded by the spool target, except for one wider row.
                        let _phase = crate::exec::spill::workspace::phase_scope("fund_fallback");
                        let block =
                            (ctx.memory_manager().limit_bytes() / 32).clamp(1024, 64 * 1024);
                        let row = spool_max_row_bytes(&batch);
                        let probe_read = block
                            .min(row.saturating_mul(fallback_indices.len()))
                            .max(row)
                            .saturating_mul(3)
                            .saturating_add(batch.num_columns().saturating_mul(384));
                        let matched_build_bytes = if self.kind == JoinKind::Full {
                            (build.row_count() as usize).div_ceil(8).saturating_add(
                                build.block_count().saturating_mul(size_of::<usize>()),
                            )
                        } else {
                            0
                        };
                        let required = build
                            .max_retained_block_read_bytes()
                            .saturating_add(probe_read)
                            .saturating_add(matched_build_bytes)
                            .saturating_add(4096);
                        let work = grace.fallback_workspace.get_or_insert_with(|| {
                            let template = ctx.reserve_memory("hash_join_fallback_workspace");
                            SpillWorkspace::new(&template, template.label())
                        });
                        if !work.ensure(required.max(work.required_bytes()))? {
                            return Err(grace_workspace_refusal(work.shortfall(required), ctx));
                        }
                    }

                    if !unmatched_indices.is_empty()
                        && !emit_unmatched_left_rows(
                            &batch,
                            &unmatched_indices,
                            self.kind,
                            self.state.right_schema.fields().len(),
                            &self.output_schema,
                            ctx.target_batch_size().max(1),
                            ctx,
                            emit,
                        )?
                    {
                        return Ok(false);
                    }

                    if !fallback_indices.is_empty() {
                        if grace.fallback_probe_writer.is_none() {
                            grace.fallback_probe_writer =
                                Some(RunFileWriter::create_budgeted_spill(
                                    ctx.spill_manager(),
                                    ctx.query_id(),
                                    batch.schema(),
                                    RunWriteOptions::unsorted(false),
                                    ctx.stats,
                                    ctx.reserve_memory("hash_join_probe_fallback_run"),
                                )?);
                        }
                        let writer = grace.fallback_probe_writer.as_mut().unwrap();
                        if fallback_indices.len() == n_left {
                            writer.append_spool_batch(&batch, ctx.stats)?;
                        } else {
                            let mut write = ctx.reserve_memory("hash_join_probe_fallback_row");
                            for row in fallback_indices {
                                if ctx.is_cancelled() {
                                    return Err(Error::Cancelled);
                                }
                                writer.append_borrowed_row(
                                    &batch,
                                    row as usize,
                                    ctx.stats,
                                    &mut write,
                                )?;
                            }
                        }
                    }

                    if part_ids.iter().any(|&pid| pid != u16::MAX) {
                        let budget = ctx.memory_manager().spill_trigger_bytes();
                        let pw = grace.probe_partitioner.get_or_insert_with(|| {
                            RadixPartitionWriter::new(
                                batch.schema(),
                                false,
                                num_partitions,
                                ctx.query_id(),
                                Arc::clone(ctx.spill_manager()),
                                ctx.reserve_memory("hash_join_probe_part"),
                                budget / 2,
                            )
                        });
                        pw.write_batch_by_partitions(&batch, &part_ids, ctx.stats)?;
                    }
                    Ok(true)
                });
                let _ = workspace.restore()?;
                grace.write_workspace = Some(workspace);
                if matches!(result, Ok(false)) {
                    grace.clear_all();
                }
                result
            }
        }
    }

    fn flush_next(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        if matches!(local.0, HashJoinProbeLocalInner::InMemory { .. })
            && let Some(HashJoinMode::Spilled { readers, .. }) = self.state.mode.get()
        {
            local.0 =
                HashJoinProbeLocalInner::Grace(Box::new(GraceProbeState::new(readers.acquire()?)));
        }
        match &mut local.0 {
            HashJoinProbeLocalInner::InMemory {
                matched_right,
                matched_right_res,
                next_unmatched_right,
            } => {
                if self.kind != JoinKind::Full {
                    return Ok(FlushStatus::Done);
                }
                let HashJoinMode::InMemory { table, .. } = self.state.mode()? else {
                    return Ok(FlushStatus::Done);
                };
                let left_width = self
                    .output_schema
                    .fields()
                    .len()
                    .saturating_sub(table.right_exec.num_columns());
                let chunk_size = ctx.target_batch_size().max(1);
                let status = self.state.with_probe_credit(|| {
                    step_unmatched_right_batch(
                        &table.right_exec,
                        matched_right,
                        0,
                        next_unmatched_right,
                        left_width,
                        &self.output_schema,
                        chunk_size,
                        ctx,
                        emit,
                    )
                });
                if !matches!(status, Ok(FlushStatus::More)) {
                    *matched_right = Vec::new();
                    *matched_right_res = None;
                }
                status
            }
            HashJoinProbeLocalInner::Grace(grace) => {
                let result = self.step_grace(grace, ctx, emit);
                if matches!(result, Err(_) | Ok(FlushStatus::Stopped)) {
                    grace.clear_all();
                }
                result
            }
        }
    }

    fn can_amplify(&self) -> bool {
        true
    }

    fn has_flush_output(&self, local: &Self::LocalState) -> bool {
        match &local.0 {
            HashJoinProbeLocalInner::Grace(_) => true,
            HashJoinProbeLocalInner::InMemory { .. } => {
                self.kind == JoinKind::Full
                    || matches!(self.state.mode.get(), Some(HashJoinMode::Spilled { .. }))
            }
        }
    }
}
