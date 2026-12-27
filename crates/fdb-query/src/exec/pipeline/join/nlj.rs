use super::*;

pub(super) enum NestedLoopJoinMode {
    /// Materialized build side carrying its own reservation, so escaping probe outputs that
    /// alias its buffers keep the charge alive (`F-003`).
    InMemory {
        batch: ExecBatch,
    },
    Spilled(Arc<RunFileReader>),
}

/// Shared materialized right-side batch (or spilled `.run` file) for `NestedLoopJoin`.
pub struct NestedLoopJoinState {
    right_schema: SchemaRef,
    /// Batches combined from workers, each holding its exact admitted reservation.
    pub(super) staged: Mutex<Vec<StagedBatch>>,
    spilled_flag: AtomicBool,
    spill_runs: Mutex<SequentialSpillRuns>,
    pub(super) mode: OnceLock<NestedLoopJoinMode>,
}

impl NestedLoopJoinState {
    pub fn new(right_schema: SchemaRef) -> Self {
        Self {
            right_schema,
            staged: Mutex::new(Vec::new()),
            spilled_flag: AtomicBool::new(false),
            spill_runs: Mutex::new(SequentialSpillRuns::default()),
            mode: OnceLock::new(),
        }
    }

    #[inline]
    pub(super) fn mode(&self) -> Result<&NestedLoopJoinMode> {
        self.mode.get().ok_or_else(|| {
            Error::SqlExec(
                "NestedLoopJoinBuildSink::finalize must run before NestedLoopJoinProbeOp".into(),
            )
        })
    }

    pub(super) fn spill_batches(
        &self,
        batches: &[RecordBatch],
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let mut runs = lock_staged(&self.spill_runs, "NestedLoopJoinState::spill_runs")?;
        for rb in batches {
            if rb.num_rows() > 0 {
                runs.append(&ExecBatch::new(rb.clone()), "nlj_build_index", ctx)?;
            }
        }
        self.spilled_flag.store(true, AtomicOrdering::Release);
        Ok(())
    }

    /// Spill staged batches one at a time, dropping each with its reservation after writing.
    fn spill_staged(&self, staged: Vec<StagedBatch>, ctx: &ExecContext<'_>) -> Result<()> {
        for existing in staged {
            self.spill_batches(std::slice::from_ref(&existing.batch().batch), ctx)?;
            drop(existing);
        }
        Ok(())
    }

    fn finish_spilled(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let runs = std::mem::take(&mut *lock_staged(
            &self.spill_runs,
            "NestedLoopJoinState::spill_runs",
        )?);
        let mut readers = runs.finish(ctx)?;
        debug_assert_eq!(readers.len(), 1);
        let reader = readers
            .pop()
            .ok_or_else(|| Error::SqlExec("nested loop join spill run missing".into()))?;
        self.mode
            .set(NestedLoopJoinMode::Spilled(reader))
            .map_err(|_| Error::SqlExec("NestedLoopJoinState already finalized".into()))
    }
}

pub struct NestedLoopJoinBuildLocal {
    /// Retained build batches, each with its exact admitted reservation (`F-005`).
    pub(super) staged: Vec<StagedBatch>,
    pub(super) staged_bytes: usize,
    pub(super) template: MemoryReservation,
}

pub struct NestedLoopJoinBuildSink {
    state: Arc<NestedLoopJoinState>,
}

impl NestedLoopJoinBuildSink {
    pub fn new(state: Arc<NestedLoopJoinState>) -> Self {
        Self { state }
    }
}

impl PipelineSink for NestedLoopJoinBuildSink {
    type LocalState = NestedLoopJoinBuildLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(NestedLoopJoinBuildLocal {
            staged: Vec::new(),
            staged_bytes: 0,
            template: ctx.reserve_memory("nlj_build_local"),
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
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "NestedLoopJoinBuildSink does not support weighted Z-set batches".into(),
            ));
        }
        if batch.is_empty() {
            return Ok(true);
        }
        let _scope = admission_scope("nested_loop_join", "build");
        let fund = || -> Result<bool> {
            lock_staged(&self.state.spill_runs, "NestedLoopJoinState::spill_runs")?
                .ensure_for(&batch, ctx)
        };
        if !fund()? {
            self.relieve_pressure(local, ctx)?;
            if !fund()? {
                return Err(lock_staged(
                    &self.state.spill_runs,
                    "NestedLoopJoinState::spill_runs",
                )?
                .refusal(&batch, ctx));
            }
        }
        if self.state.spilled_flag.load(AtomicOrdering::Acquire) {
            self.state
                .spill_staged(std::mem::take(&mut local.staged), ctx)?;
            local.staged_bytes = 0;
            self.state
                .spill_batches(std::slice::from_ref(&batch.batch), ctx)?;
            return Ok(true);
        }
        let trigger = ctx.memory_manager().spill_trigger_bytes();
        let incoming = record_batch_memory_bytes(&batch.batch);
        if ctx.memory_manager().used_bytes().saturating_add(incoming) > trigger {
            // Release the staged batches before this one is admitted: it stays with its
            // upstream owner meanwhile, so the spill never starts above the trigger.
            self.state
                .spill_staged(std::mem::take(&mut local.staged), ctx)?;
            local.staged_bytes = 0;
            self.state
                .spill_batches(std::slice::from_ref(&batch.batch), ctx)?;
            return Ok(true);
        }
        let half_trigger = trigger / 2;
        let pending_batch = match StagedBatch::prepare(
            batch,
            &local.template,
            local.staged_bytes,
            Some(half_trigger.saturating_sub(1)),
        )? {
            PrepareStage::Ready { staged, pressure } => {
                let next_bytes = local.staged_bytes.saturating_add(staged.reserved_bytes());
                if pressure == MemoryPressure::Ok && next_bytes < half_trigger {
                    local.staged_bytes = next_bytes;
                    local.staged.push(staged);
                    return Ok(true);
                }
                // Keep the admitted charge on the pending batch while earlier batches spill.
                staged.into_charged_batch()
            }
            PrepareStage::NeedCapacity {
                batch: returned, ..
            } => returned,
        };
        self.state
            .spill_staged(std::mem::take(&mut local.staged), ctx)?;
        local.staged_bytes = 0;
        self.state
            .spill_batches(std::slice::from_ref(&pending_batch.batch), ctx)?;
        drop(pending_batch);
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
        let released = std::mem::take(&mut local.staged_bytes);
        self.state
            .spill_staged(std::mem::take(&mut local.staged), ctx)?;
        Ok(released)
    }

    fn combine(&self, local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            lock_staged(&self.state.staged, "NestedLoopJoinState::staged")?.clear();
            return Err(Error::Cancelled);
        }
        if local.staged.is_empty() {
            return Ok(());
        }
        if self.state.spilled_flag.load(AtomicOrdering::Acquire) {
            return self.state.spill_staged(local.staged, ctx);
        }
        let mut staged = lock_staged(&self.state.staged, "NestedLoopJoinState::staged")?;
        staged.extend(local.staged);
        let total_bytes: usize = staged.iter().map(StagedBatch::reserved_bytes).sum();
        if total_bytes >= ctx.memory_manager().spill_trigger_bytes() / 2
            || ctx.memory_manager().should_spill()
        {
            let to_spill = std::mem::take(&mut *staged);
            drop(staged);
            self.state.spill_staged(to_spill, ctx)?;
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            lock_staged(&self.state.staged, "NestedLoopJoinState::staged")?.clear();
            return Err(Error::Cancelled);
        }
        if self.state.mode.get().is_some() {
            return Err(Error::SqlExec(
                "NestedLoopJoinState already finalized".into(),
            ));
        }
        let mut staged = std::mem::take(&mut *lock_staged(
            &self.state.staged,
            "NestedLoopJoinState::staged",
        )?);

        if self.state.spilled_flag.load(AtomicOrdering::Acquire) {
            self.state.spill_staged(staged, ctx)?;
            return self.state.finish_spilled(ctx);
        }

        let mut res = ctx.reserve_memory("nlj_build_final");
        let batch = if staged.len() <= 1 {
            match staged.pop() {
                Some(single) => {
                    let (eb, _) = single.absorb_into(&mut res);
                    eb
                }
                None => ExecBatch::empty(Arc::clone(&self.state.right_schema)),
            }
        } else {
            // Pre-admit the concatenation copy so it never spikes uncharged above the cap.
            let raw_bytes: usize = staged.iter().map(StagedBatch::reserved_bytes).sum();
            if res.try_admit(raw_bytes).is_none() {
                drop(res);
                self.state.spill_staged(staged, ctx)?;
                return self.state.finish_spilled(ctx);
            }
            let batches: Vec<RecordBatch> =
                staged.iter().map(|s| s.batch().batch.clone()).collect();
            let rb = concat_record_batches(&self.state.right_schema, &batches)?;
            drop(batches);
            // The originals (and their reservations) retire; `res` keeps the concatenation.
            drop(staged);
            res.resize(record_batch_memory_bytes(&rb))?;
            ExecBatch::new(rb)
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        *lock_staged(&self.state.spill_runs, "NestedLoopJoinState::spill_runs")? =
            SequentialSpillRuns::default();
        checked_row_count_u32(batch.num_rows(), "nested loop join build")?;
        self.state
            .mode
            .set(NestedLoopJoinMode::InMemory {
                batch: batch.attach_reservation(res),
            })
            .map_err(|_| Error::SqlExec("NestedLoopJoinState already finalized".into()))?;
        Ok(())
    }
}

/// Tiled vectorized probe operator for `NestedLoopJoin` (all 7 `JoinKind`s, in-memory & spilled).
pub struct NestedLoopJoinProbeOp {
    state: Arc<NestedLoopJoinState>,
    kind: JoinKind,
    on: Option<VecExpr>,
    combined_schema: SchemaRef,
    output_schema: SchemaRef,
}

impl NestedLoopJoinProbeOp {
    pub fn new(
        state: Arc<NestedLoopJoinState>,
        kind: JoinKind,
        on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            state,
            kind,
            on,
            combined_schema,
            output_schema,
        }
    }

    fn probe_spilled_single(
        &self,
        left: &ExecBatch,
        reader: &RunFileReader,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let chunk_size = ctx.target_batch_size().max(1);
        for offset in (0..left.num_rows()).step_by(chunk_size) {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let n_left = (left.num_rows() - offset).min(chunk_size);
            let n_left_u32 = checked_row_count_u32(n_left, "spilled nlj probe tile")?;
            let sub_left = left.slice(offset, n_left);
            let mut matches = SpilledSingleMatches::new(n_left, ctx)?;
            for block in 0..reader.block_count() {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let right = read_spilled_single_build(reader, block, ctx)?;
                let n_right = checked_row_count_u32(right.num_rows(), "spilled nlj right block")?;
                let flush = |matches: &mut SpilledSingleMatches| {
                    matches.flush(
                        &sub_left.batch,
                        &right.batch,
                        self.on.as_ref(),
                        &self.combined_schema,
                        ctx,
                        |row| Ok(SpilledSingleMatch { block, row }),
                    )
                };
                for l in 0..n_left_u32 {
                    for r in 0..n_right {
                        matches.push(l, r, chunk_size, flush)?;
                    }
                }
                flush(&mut matches)?;
            }
            while !matches.done() {
                if !matches.emit_next(&sub_left, reader, &self.output_schema, ctx, emit)? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

/// Per-worker local state for [`NestedLoopJoinProbeOp`] (tracks matched right rows for
/// `JoinKind::Full`).
#[derive(Default)]
pub struct NestedLoopJoinProbeLocal {
    matched_right: Vec<u8>,
    matched_right_res: Option<MemoryReservation>,
    build_block_offsets: Vec<usize>,
    next_unmatched_right: usize,
    spilled_unmatched: Option<(usize, Option<(ExecBatch, usize)>)>,
}

impl VectorizedOp for NestedLoopJoinProbeOp {
    type LocalState = NestedLoopJoinProbeLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(NestedLoopJoinProbeLocal::default())
    }

    fn supports_parallel(&self) -> bool {
        self.kind != JoinKind::Full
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
                "NestedLoopJoinProbeOp does not support weighted Z-set batches".into(),
            ));
        }
        let mode = self.state.mode()?;
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        checked_row_count_u32(n_left, "nested loop join probe left")?;
        let chunk_size = ctx.target_batch_size().max(1);

        match mode {
            NestedLoopJoinMode::InMemory {
                batch: right_batch, ..
            } => {
                let n_right = right_batch.num_rows();
                let n_right_u32 = checked_row_count_u32(n_right, "nested loop join probe right")?;
                if self.kind == JoinKind::Full && n_right > 0 && local.matched_right.is_empty() {
                    let bit_len = n_right.div_ceil(8);
                    let mut res = ctx.reserve_memory("nlj_matched_right");
                    res.try_grow(bit_len)?;
                    local.matched_right = vec![0u8; bit_len];
                    local.matched_right_res = Some(res);
                }
                let mut offset = 0usize;
                while offset < n_left {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let take_l = (n_left - offset).min(chunk_size);
                    let take_l_u32 = checked_row_count_u32(take_l, "nested loop join tile")?;
                    let sub_left = batch.slice(offset, take_l);
                    offset += take_l;

                    let mut eval = JoinStreamEvaluator::new(
                        &sub_left,
                        right_batch,
                        self.kind,
                        self.on.as_ref(),
                        &self.combined_schema,
                        &self.output_schema,
                        ctx,
                    )?
                    .with_matched_right(
                        (!local.matched_right.is_empty())
                            .then_some(local.matched_right.as_mut_slice()),
                    );
                    if n_right > 0 {
                        for l_idx_u32 in 0..take_l_u32 {
                            for r_idx_u32 in 0..n_right_u32 {
                                match eval.push_candidate(l_idx_u32, r_idx_u32, emit)? {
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
            NestedLoopJoinMode::Spilled(right_reader) if self.kind == JoinKind::Single => {
                self.probe_spilled_single(&batch, right_reader, ctx, emit)
            }
            NestedLoopJoinMode::Spilled(right_reader) => {
                if self.kind == JoinKind::Full && local.matched_right.is_empty() {
                    let mut offsets = Vec::with_capacity(right_reader.block_count());
                    let mut total_right = 0usize;
                    for b in 0..right_reader.block_count() {
                        offsets.push(total_right);
                        total_right = total_right.saturating_add(
                            right_reader.block_row_count(b)?.unwrap_or_default() as usize,
                        );
                    }
                    if total_right > 0 {
                        let bit_len = total_right.div_ceil(8);
                        let res_bytes = bit_len
                            .saturating_add(offsets.len().saturating_mul(size_of::<usize>()));
                        let mut res = ctx.reserve_memory("nlj_matched_right");
                        res.try_grow(res_bytes)?;
                        local.matched_right = vec![0u8; bit_len];
                        local.build_block_offsets = offsets;
                        local.matched_right_res = Some(res);
                    }
                }
                let mut offset = 0usize;
                while offset < n_left {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let take_l = (n_left - offset).min(chunk_size);
                    let take_l_u32 = checked_row_count_u32(take_l, "nested loop join tile")?;
                    let sub_left = batch.slice(offset, take_l);
                    offset += take_l;

                    let mut matched = vec![false; take_l];
                    let mut saw_null = vec![false; take_l];

                    for b_idx in 0..right_reader.block_count() {
                        if ctx.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        let right_block_offset = if !local.matched_right.is_empty() {
                            local.build_block_offsets[b_idx]
                        } else {
                            0
                        };
                        let r_eb =
                            read_block_with_relief(right_reader, b_idx, "nlj_build_block", ctx)?;
                        let right_batch = &r_eb.batch;
                        let left_sizer = BatchRowSizer::from_exec_batch(&sub_left);
                        let right_sizer = BatchRowSizer::from_exec_batch(&r_eb);
                        let byte_budget = join_byte_budget(ctx);
                        let mut cand_bytes = 0usize;
                        let n_right_u32 = checked_row_count_u32(
                            right_batch.num_rows(),
                            "spilled nlj right block",
                        )?;
                        if n_right_u32 == 0 {
                            continue;
                        }
                        let mut cand_l = Vec::new();
                        let mut cand_r = Vec::new();
                        let flush_nlj = |cand_l: &mut Vec<u32>,
                                         cand_r: &mut Vec<u32>,
                                         matched: &mut [bool],
                                         saw_null: &mut [bool],
                                         matched_right: &mut [u8],
                                         emit: &mut dyn FnMut(ExecBatch) -> Result<bool>|
                         -> Result<bool> {
                            if cand_l.is_empty() {
                                return Ok(true);
                            }
                            let res = match self.kind {
                                JoinKind::Asof => {
                                    unreachable!("ASOF join executes via TemporalJoinProbeOp")
                                }
                                JoinKind::Inner | JoinKind::Cross => {
                                    let combined = build_combined_batch(
                                        &sub_left,
                                        &r_eb,
                                        cand_l,
                                        cand_r,
                                        &self.output_schema,
                                        ctx,
                                    )?;
                                    let out = match self.on.as_ref() {
                                        Some(pred) => {
                                            let mask =
                                                pred.eval_bool_mask(&combined.batch, ctx.params)?;
                                            combined.into_filtered(&mask)?
                                        }
                                        None => combined,
                                    };
                                    if !out.is_empty() { emit(out) } else { Ok(true) }
                                }
                                JoinKind::Left | JoinKind::Full => {
                                    let combined = build_combined_batch(
                                        &sub_left,
                                        &r_eb,
                                        cand_l,
                                        cand_r,
                                        &self.output_schema,
                                        ctx,
                                    )?;
                                    let out = match self.on.as_ref() {
                                        Some(pred) => {
                                            let mask =
                                                pred.eval_bool_mask(&combined.batch, ctx.params)?;
                                            for (pos, (&l, &r)) in
                                                cand_l.iter().zip(cand_r.iter()).enumerate()
                                            {
                                                if mask.value(pos) {
                                                    matched[l as usize] = true;
                                                    if !matched_right.is_empty() {
                                                        bit_set(
                                                            matched_right,
                                                            right_block_offset + r as usize,
                                                        );
                                                    }
                                                }
                                            }
                                            combined.into_filtered(&mask)?
                                        }
                                        None => {
                                            for (&l, &r) in cand_l.iter().zip(cand_r.iter()) {
                                                matched[l as usize] = true;
                                                if !matched_right.is_empty() {
                                                    bit_set(
                                                        matched_right,
                                                        right_block_offset + r as usize,
                                                    );
                                                }
                                            }
                                            combined
                                        }
                                    };
                                    if !out.is_empty() { emit(out) } else { Ok(true) }
                                }
                                JoinKind::Semi
                                | JoinKind::Anti
                                | JoinKind::Mark { is_in: false } => {
                                    match self.on.as_ref() {
                                        Some(pred) => {
                                            let combined = build_combined_batch_raw(
                                                &sub_left.batch,
                                                right_batch,
                                                cand_l,
                                                cand_r,
                                                &self.combined_schema,
                                            )?;
                                            let mask =
                                                pred.eval_bool_mask(&combined, ctx.params)?;
                                            for (pos, &l) in cand_l.iter().enumerate() {
                                                if mask.value(pos) {
                                                    matched[l as usize] = true;
                                                }
                                            }
                                        }
                                        None => {
                                            for &l in cand_l.iter() {
                                                matched[l as usize] = true;
                                            }
                                        }
                                    }
                                    Ok(true)
                                }
                                JoinKind::Mark { is_in: true } => {
                                    match self.on.as_ref() {
                                        Some(pred) => {
                                            let combined = build_combined_batch_raw(
                                                &sub_left.batch,
                                                right_batch,
                                                cand_l,
                                                cand_r,
                                                &self.combined_schema,
                                            )?;
                                            let b3 = pred.eval_bool_3vl(&combined, ctx.params)?;
                                            for (pos, &l) in cand_l.iter().enumerate() {
                                                if b3.is_null(pos) {
                                                    saw_null[l as usize] = true;
                                                } else if b3.value(pos) {
                                                    matched[l as usize] = true;
                                                }
                                            }
                                        }
                                        None => {
                                            for &l in cand_l.iter() {
                                                matched[l as usize] = true;
                                            }
                                        }
                                    }
                                    Ok(true)
                                }
                                JoinKind::Single => unreachable!(),
                            };
                            cand_l.clear();
                            cand_r.clear();
                            res
                        };

                        for l_idx_u32 in 0..take_l_u32 {
                            if matches!(
                                self.kind,
                                JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. }
                            ) && matched[l_idx_u32 as usize]
                            {
                                continue;
                            }
                            for r_idx_u32 in 0..n_right_u32 {
                                cand_l.push(l_idx_u32);
                                cand_r.push(r_idx_u32);
                                cand_bytes = cand_bytes
                                    .saturating_add(left_sizer.row_bytes(l_idx_u32 as usize))
                                    .saturating_add(right_sizer.row_bytes(r_idx_u32 as usize));
                                if cand_l.len() >= chunk_size || cand_bytes >= byte_budget {
                                    cand_bytes = 0;
                                    if !flush_nlj(
                                        &mut cand_l,
                                        &mut cand_r,
                                        &mut matched,
                                        &mut saw_null,
                                        &mut local.matched_right,
                                        emit,
                                    )? {
                                        return Ok(false);
                                    }
                                    if matches!(
                                        self.kind,
                                        JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. }
                                    ) && matched[l_idx_u32 as usize]
                                    {
                                        break;
                                    }
                                }
                            }
                        }
                        if !flush_nlj(
                            &mut cand_l,
                            &mut cand_r,
                            &mut matched,
                            &mut saw_null,
                            &mut local.matched_right,
                            emit,
                        )? {
                            return Ok(false);
                        }
                    }

                    // Finalize unmatched/mark rows for this left tile.
                    match self.kind {
                        JoinKind::Inner | JoinKind::Cross => {}
                        JoinKind::Single | JoinKind::Asof => unreachable!(),
                        JoinKind::Left | JoinKind::Full => {
                            if !emit_left_unmatched_chunks(
                                &sub_left,
                                take_l_u32,
                                &matched,
                                self.state.right_schema.fields().len(),
                                &self.output_schema,
                                chunk_size,
                                ctx,
                                emit,
                            )? {
                                return Ok(false);
                            }
                        }
                        JoinKind::Semi | JoinKind::Anti => {
                            if !emit_semi_anti_chunks(
                                &sub_left,
                                take_l_u32,
                                &matched,
                                self.kind == JoinKind::Semi,
                                chunk_size,
                                ctx,
                                emit,
                            )? {
                                return Ok(false);
                            }
                        }
                        JoinKind::Mark { is_in: false } => {
                            if !emit_mark_exists_chunks(
                                &sub_left,
                                &matched,
                                &self.output_schema,
                                chunk_size,
                                ctx,
                                emit,
                            )? {
                                return Ok(false);
                            }
                        }
                        JoinKind::Mark { is_in: true } => {
                            if !emit_mark_in_chunks(
                                &sub_left,
                                &matched,
                                &saw_null,
                                &self.output_schema,
                                chunk_size,
                                ctx,
                                emit,
                            )? {
                                return Ok(false);
                            }
                        }
                    }
                }
                Ok(true)
            }
        }
    }

    fn flush_next(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        if self.kind != JoinKind::Full {
            return Ok(FlushStatus::Done);
        }
        let chunk_size = ctx.target_batch_size().max(1);
        match self.state.mode()? {
            NestedLoopJoinMode::InMemory {
                batch: right_batch, ..
            } => {
                let left_width = self
                    .output_schema
                    .fields()
                    .len()
                    .saturating_sub(right_batch.num_columns());
                let status = step_unmatched_right_batch(
                    right_batch,
                    &local.matched_right,
                    0,
                    &mut local.next_unmatched_right,
                    left_width,
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                );
                if !matches!(status, Ok(FlushStatus::More)) {
                    local.matched_right = Vec::new();
                    local.matched_right_res = None;
                }
                status
            }
            NestedLoopJoinMode::Spilled(right_reader) => {
                let left_width = self
                    .output_schema
                    .fields()
                    .len()
                    .saturating_sub(self.state.right_schema.fields().len());
                let (next_block, current) = local.spilled_unmatched.get_or_insert((0, None));
                if current.is_none() {
                    if *next_block == right_reader.block_count() {
                        local.matched_right = Vec::new();
                        local.matched_right_res = None;
                        local.spilled_unmatched = None;
                        return Ok(FlushStatus::Done);
                    }
                    let batch = read_block_with_relief(
                        right_reader,
                        *next_block,
                        "nlj_unmatched_right",
                        ctx,
                    )?;
                    *current = Some((batch, 0));
                }
                let block_idx = *next_block;
                let (batch, cursor) = current.as_mut().expect("nlj build block loaded");
                let bit_offset = if !local.matched_right.is_empty() {
                    local.build_block_offsets[block_idx]
                } else {
                    0
                };
                match step_unmatched_right_batch(
                    batch,
                    &local.matched_right,
                    bit_offset,
                    cursor,
                    left_width,
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                ) {
                    Ok(FlushStatus::More) => Ok(FlushStatus::More),
                    Ok(FlushStatus::Done) => {
                        *current = None;
                        *next_block += 1;
                        Ok(FlushStatus::More)
                    }
                    other => {
                        local.matched_right = Vec::new();
                        local.matched_right_res = None;
                        local.spilled_unmatched = None;
                        other
                    }
                }
            }
        }
    }

    fn can_amplify(&self) -> bool {
        true
    }

    fn has_flush_output(&self, _local: &Self::LocalState) -> bool {
        self.kind == JoinKind::Full
    }
}

// =========================================================================
// Shared Streaming Vectorized Join Candidate Evaluator (All 7 JoinKinds)
// =========================================================================
