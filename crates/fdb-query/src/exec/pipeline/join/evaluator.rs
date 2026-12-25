use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ProbeAction {
    /// Keep probing additional right rows for the current left row.
    Continue,
    /// Current left row is already decided (`Semi`/`Anti`/`Mark` matched); advance to next left row.
    SkipLeftRow,
    /// Downstream `emit` returned `Ok(false)`; stop the probe pipeline immediately.
    StopPipeline,
}

#[derive(Clone, Copy)]
pub(super) struct SpilledSingleMatch {
    pub(super) block: usize,
    pub(super) row: u32,
}

/// Candidate indices and first qualifying matches for one bounded probe tile.
/// Only run coordinates survive a build chunk, so output cannot retain earlier chunks.
pub(super) struct SpilledSingleMatches {
    cand_l: Vec<u32>,
    cand_r: Vec<u32>,
    matches: Vec<Option<SpilledSingleMatch>>,
    next_output: usize,
    reservation: MemoryReservation,
}

impl SpilledSingleMatches {
    const CANDIDATE_BYTES: usize = 2 * size_of::<u32>();

    pub(super) fn new(rows: usize, ctx: &ExecContext<'_>) -> Result<Self> {
        let mut reservation = ctx.reserve_memory("spilled_single_matches");
        // Keep room for at least one pair before a build block or table reserves memory.
        reservation.try_grow(Self::match_bytes(rows).saturating_add(Self::CANDIDATE_BYTES))?;
        Ok(Self {
            cand_l: Vec::with_capacity(1),
            cand_r: Vec::with_capacity(1),
            matches: vec![None; rows],
            next_output: 0,
            reservation,
        })
    }

    fn match_bytes(rows: usize) -> usize {
        rows.saturating_mul(size_of::<Option<SpilledSingleMatch>>())
    }

    pub(super) fn push(
        &mut self,
        l: u32,
        r: u32,
        chunk_size: usize,
        flush: impl Fn(&mut Self) -> Result<()>,
    ) -> Result<()> {
        let len = self.cand_l.len();
        if len == self.cand_l.capacity() {
            let available = self.reservation.available_bytes() / Self::CANDIDATE_BYTES;
            let extra = len.min(chunk_size - len).min(available);
            let growth =
                (extra != 0).then(|| self.reservation.try_grow(extra * Self::CANDIDATE_BYTES));
            match growth {
                Some(Ok(_)) => {
                    self.cand_l.reserve_exact(extra);
                    self.cand_r.reserve_exact(extra);
                }
                // Another worker can claim the headroom before try_grow. The existing
                // reservation can still process a smaller residual batch.
                None | Some(Err(Error::MemoryLimitExceeded { .. })) => flush(self)?,
                Some(Err(error)) => return Err(error),
            }
        }
        self.cand_l.push(l);
        self.cand_r.push(r);
        if self.cand_l.len() == chunk_size {
            flush(self)?;
        }
        Ok(())
    }

    pub(super) fn flush(
        &mut self,
        left: &RecordBatch,
        right: &RecordBatch,
        on: Option<&VecExpr>,
        combined_schema: &SchemaRef,
        ctx: &ExecContext<'_>,
        locate: impl Fn(u32) -> Result<SpilledSingleMatch>,
    ) -> Result<()> {
        if self.cand_l.is_empty() {
            return Ok(());
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mask = if let Some(pred) = on {
            let combined =
                build_combined_batch_raw(left, right, &self.cand_l, &self.cand_r, combined_schema)?;
            Some(pred.eval_bool_mask(&combined, ctx.params)?)
        } else {
            None
        };
        for (i, (&l, &r)) in self.cand_l.iter().zip(&self.cand_r).enumerate() {
            if mask.as_ref().is_none_or(|mask| mask.value(i)) {
                let slot = &mut self.matches[l as usize];
                if slot.is_some() {
                    return Err(Error::SqlExec(
                        "scalar subquery produced more than one row".into(),
                    ));
                }
                *slot = Some(locate(r)?);
            }
        }
        self.cand_l.clear();
        self.cand_r.clear();
        Ok(())
    }

    pub(super) fn done(&self) -> bool {
        self.next_output == self.matches.len()
    }

    pub(super) fn emit_next(
        &mut self,
        left: &ExecBatch,
        reader: &RunFileReader,
        output_schema: &SchemaRef,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.next_output == 0 {
            self.cand_l = Vec::new();
            self.cand_r = Vec::new();
            self.reservation
                .resize(Self::match_bytes(self.matches.len()))?;
        }
        let remaining = &self.matches[self.next_output..];
        let Some(first) = remaining.first() else {
            return Ok(true);
        };
        // Keep probe order, load at most one right block for each output batch, and bound the
        // left slice by actual row widths (`F-014`).
        let (max_rows, _) = BatchRowSizer::from_exec_batch(left).next_chunk(
            self.next_output,
            ctx.target_batch_size().max(1),
            join_byte_budget(ctx),
        );
        let block = first.map(|hit| hit.block);
        let rows: Vec<_> = remaining
            .iter()
            .take(max_rows)
            .take_while(|hit| hit.map(|hit| hit.block) == block)
            .map(|hit| hit.map(|hit| hit.row))
            .collect();
        let right = match block {
            Some(block) => read_spilled_single_build(reader, block, ctx)?,
            None => ExecBatch::empty(Arc::clone(reader.schema())),
        };
        // The output keeps the right block's owner while it aliases its buffers (`F-003`).
        let out = build_single_join_batch(
            &left.slice(self.next_output, rows.len()),
            &right,
            &rows,
            output_schema,
            ctx,
        )?;
        drop(right);
        self.next_output += rows.len();
        emit(out)
    }
}

pub(super) fn read_spilled_single_build(
    reader: &RunFileReader,
    block: usize,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    read_block_with_relief(reader, block, "spilled_single_build_block", ctx)
}

pub(super) enum JoinAccState {
    InnerOrCross,
    Left {
        matched: Vec<bool>,
    },
    SemiOrAnti {
        matched: Vec<bool>,
    },
    Single {
        first_match: Vec<Option<u32>>,
    },
    MarkExists {
        matched: Vec<bool>,
    },
    MarkIn {
        saw_true: Vec<bool>,
        saw_null: Vec<bool>,
    },
}

pub(super) struct JoinAccumulator {
    pub(super) cand_l: Vec<u32>,
    pub(super) cand_r: Vec<u32>,
    pub(super) state: JoinAccState,
}

impl Default for JoinAccumulator {
    fn default() -> Self {
        Self::new(JoinKind::Inner, 0)
    }
}

impl JoinAccumulator {
    pub(super) fn new(kind: JoinKind, n_left: usize) -> Self {
        let state = match kind {
            JoinKind::Asof => unreachable!("ASOF join executes via TemporalJoinProbeOp"),
            JoinKind::Inner | JoinKind::Cross => JoinAccState::InnerOrCross,
            JoinKind::Left | JoinKind::Full => JoinAccState::Left {
                matched: vec![false; n_left],
            },
            JoinKind::Semi | JoinKind::Anti => JoinAccState::SemiOrAnti {
                matched: vec![false; n_left],
            },
            JoinKind::Single => JoinAccState::Single {
                first_match: vec![None; n_left],
            },
            JoinKind::Mark { is_in: false } => JoinAccState::MarkExists {
                matched: vec![false; n_left],
            },
            JoinKind::Mark { is_in: true } => JoinAccState::MarkIn {
                saw_true: vec![false; n_left],
                saw_null: vec![false; n_left],
            },
        };

        Self {
            cand_l: Vec::new(),
            cand_r: Vec::new(),
            state,
        }
    }

    pub(super) fn is_left_row_decided(&self, l_idx: usize) -> bool {
        match &self.state {
            JoinAccState::SemiOrAnti { matched } | JoinAccState::MarkExists { matched } => {
                matched[l_idx]
            }
            JoinAccState::MarkIn { saw_true, .. } => saw_true[l_idx],
            _ => false,
        }
    }
}

/// Incremental bounded-chunk join evaluator shared by `HashJoinProbeOp` and
/// `NestedLoopJoinProbeOp`. Buffers at most `chunk_size` candidate `(l_idx, r_idx)` pairs before
/// evaluating `residual_on` and emitting, keeping working memory strictly `O(chunk_size + n_left)`
/// and honoring downstream early-stop immediately.
pub(super) struct JoinStreamEvaluator<'a, 'c> {
    left_batch: &'a ExecBatch,
    right_batch: &'a ExecBatch,
    left_sizer: BatchRowSizer<'a>,
    right_sizer: BatchRowSizer<'a>,
    /// Flush buffered candidates once their output bytes reach this budget (`F-014`).
    byte_budget: usize,
    cand_bytes: usize,
    kind: JoinKind,
    residual_on: Option<&'a VecExpr>,
    combined_schema: &'a SchemaRef,
    output_schema: &'a SchemaRef,
    ctx: &'a ExecContext<'c>,
    pub(super) chunk_size: usize,
    n_left_u32: u32,
    matched_right: Option<&'a mut [u8]>,
    pub(super) acc: JoinAccumulator,
}

impl<'a, 'c> JoinStreamEvaluator<'a, 'c> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        left_batch: &'a ExecBatch,
        right_batch: &'a ExecBatch,
        kind: JoinKind,
        residual_on: Option<&'a VecExpr>,
        combined_schema: &'a SchemaRef,
        output_schema: &'a SchemaRef,
        ctx: &'a ExecContext<'c>,
    ) -> Result<Self> {
        let n_left = left_batch.num_rows();
        let n_left_u32 = checked_row_count_u32(n_left, "join output left")?;
        checked_row_count_u32(right_batch.num_rows(), "join output right")?;
        let chunk_size = ctx.target_batch_size().max(1);

        let acc = JoinAccumulator::new(kind, n_left);

        Ok(Self {
            left_sizer: BatchRowSizer::from_exec_batch(left_batch),
            right_sizer: BatchRowSizer::from_exec_batch(right_batch),
            byte_budget: join_byte_budget(ctx),
            cand_bytes: 0,
            left_batch,
            right_batch,
            kind,
            residual_on,
            combined_schema,
            output_schema,
            ctx,
            chunk_size,
            n_left_u32,
            matched_right: None,
            acc,
        })
    }

    /// Continue a tile whose candidate accumulator was parked between pipeline steps,
    /// recomputing the buffered candidates' byte total.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn resume(
        left_batch: &'a ExecBatch,
        right_batch: &'a ExecBatch,
        kind: JoinKind,
        residual_on: Option<&'a VecExpr>,
        combined_schema: &'a SchemaRef,
        output_schema: &'a SchemaRef,
        ctx: &'a ExecContext<'c>,
        n_left_u32: u32,
        acc: JoinAccumulator,
    ) -> Self {
        let left_sizer = BatchRowSizer::from_exec_batch(left_batch);
        let right_sizer = BatchRowSizer::from_exec_batch(right_batch);
        let cand_bytes = acc
            .cand_l
            .iter()
            .zip(&acc.cand_r)
            .fold(0usize, |total, (&l, &r)| {
                total
                    .saturating_add(left_sizer.row_bytes(l as usize))
                    .saturating_add(right_sizer.row_bytes(r as usize))
            });
        Self {
            left_batch,
            right_batch,
            left_sizer,
            right_sizer,
            byte_budget: join_byte_budget(ctx),
            cand_bytes,
            kind,
            residual_on,
            combined_schema,
            output_schema,
            ctx,
            chunk_size: ctx.target_batch_size().max(1),
            n_left_u32,
            matched_right: None,
            acc,
        }
    }

    pub(super) fn with_matched_right(mut self, matched_right: Option<&'a mut [u8]>) -> Self {
        self.matched_right = matched_right;
        self
    }

    /// Buffer one candidate pair; returns `true` once the buffer reaches the row or byte budget.
    #[inline]
    pub(super) fn push_pair(&mut self, l_idx: u32, r_idx: u32) -> bool {
        self.acc.cand_l.push(l_idx);
        self.acc.cand_r.push(r_idx);
        self.cand_bytes = self
            .cand_bytes
            .saturating_add(self.left_sizer.row_bytes(l_idx as usize))
            .saturating_add(self.right_sizer.row_bytes(r_idx as usize));
        self.acc.cand_l.len() >= self.chunk_size || self.cand_bytes >= self.byte_budget
    }

    pub(super) fn push_candidate(
        &mut self,
        l_idx: u32,
        r_idx: u32,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<ProbeAction> {
        match &mut self.acc.state {
            JoinAccState::InnerOrCross | JoinAccState::Left { .. } => {
                if self.push_pair(l_idx, r_idx) && !self.flush_candidates(emit)? {
                    return Ok(ProbeAction::StopPipeline);
                }
                Ok(ProbeAction::Continue)
            }
            JoinAccState::SemiOrAnti { matched } | JoinAccState::MarkExists { matched } => {
                if matched[l_idx as usize] {
                    return Ok(ProbeAction::SkipLeftRow);
                }
                if self.residual_on.is_none() {
                    matched[l_idx as usize] = true;
                    return Ok(ProbeAction::SkipLeftRow);
                }
                if self.push_pair(l_idx, r_idx) {
                    self.flush_candidates(emit)?;
                    if self.acc.is_left_row_decided(l_idx as usize) {
                        return Ok(ProbeAction::SkipLeftRow);
                    }
                }
                Ok(ProbeAction::Continue)
            }
            JoinAccState::MarkIn { saw_true, .. } => {
                if saw_true[l_idx as usize] {
                    return Ok(ProbeAction::SkipLeftRow);
                }
                if self.residual_on.is_none() {
                    saw_true[l_idx as usize] = true;
                    return Ok(ProbeAction::SkipLeftRow);
                }
                if self.push_pair(l_idx, r_idx) {
                    self.flush_candidates(emit)?;
                    if self.acc.is_left_row_decided(l_idx as usize) {
                        return Ok(ProbeAction::SkipLeftRow);
                    }
                }
                Ok(ProbeAction::Continue)
            }
            JoinAccState::Single { first_match } => {
                if self.residual_on.is_none() {
                    let slot = &mut first_match[l_idx as usize];
                    if slot.is_some() {
                        return Err(Error::SqlExec(
                            "scalar subquery produced more than one row".into(),
                        ));
                    }
                    *slot = Some(r_idx);
                    return Ok(ProbeAction::Continue);
                }
                if self.push_pair(l_idx, r_idx) {
                    self.flush_candidates(emit)?;
                }
                Ok(ProbeAction::Continue)
            }
        }
    }

    pub(super) fn flush_candidates(
        &mut self,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if self.acc.cand_l.is_empty() {
            return Ok(true);
        }
        if self.ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let res = match &mut self.acc.state {
            JoinAccState::InnerOrCross => {
                let combined = build_combined_batch(
                    self.left_batch,
                    self.right_batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.output_schema,
                    self.ctx,
                )?;
                let out = match self.residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, self.ctx.params)?;
                        combined.into_filtered(&mask)?
                    }
                    None => combined,
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            JoinAccState::Left { matched } => {
                let combined = build_combined_batch(
                    self.left_batch,
                    self.right_batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.output_schema,
                    self.ctx,
                )?;
                let out = match self.residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, self.ctx.params)?;
                        for (pos, (&l_idx, &r_idx)) in self
                            .acc
                            .cand_l
                            .iter()
                            .zip(self.acc.cand_r.iter())
                            .enumerate()
                        {
                            if mask.value(pos) {
                                matched[l_idx as usize] = true;
                                if let Some(mr) = self.matched_right.as_deref_mut() {
                                    bit_set(mr, r_idx as usize);
                                }
                            }
                        }
                        combined.into_filtered(&mask)?
                    }
                    None => {
                        for (&l_idx, &r_idx) in self.acc.cand_l.iter().zip(self.acc.cand_r.iter()) {
                            matched[l_idx as usize] = true;
                            if let Some(mr) = self.matched_right.as_deref_mut() {
                                bit_set(mr, r_idx as usize);
                            }
                        }
                        combined
                    }
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            JoinAccState::SemiOrAnti { matched } | JoinAccState::MarkExists { matched } => {
                let pred = self
                    .residual_on
                    .expect("candidates are buffered only when residual_on is Some");
                let combined = build_combined_batch_raw(
                    &self.left_batch.batch,
                    &self.right_batch.batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.combined_schema,
                )?;
                let mask = pred.eval_bool_mask(&combined, self.ctx.params)?;
                for (pos, &l_idx) in self.acc.cand_l.iter().enumerate() {
                    if mask.value(pos) {
                        matched[l_idx as usize] = true;
                    }
                }
                Ok(true)
            }
            JoinAccState::MarkIn { saw_true, saw_null } => {
                let pred = self
                    .residual_on
                    .expect("candidates are buffered only when residual_on is Some");
                let combined = build_combined_batch_raw(
                    &self.left_batch.batch,
                    &self.right_batch.batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.combined_schema,
                )?;
                let b3 = pred.eval_bool_3vl(&combined, self.ctx.params)?;
                for (pos, &l_idx) in self.acc.cand_l.iter().enumerate() {
                    if b3.is_null(pos) {
                        saw_null[l_idx as usize] = true;
                    } else if b3.value(pos) {
                        saw_true[l_idx as usize] = true;
                    }
                }
                Ok(true)
            }
            JoinAccState::Single { first_match } => {
                let pred = self
                    .residual_on
                    .expect("candidates are buffered only when residual_on is Some");
                let combined = build_combined_batch_raw(
                    &self.left_batch.batch,
                    &self.right_batch.batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.combined_schema,
                )?;
                let mask = pred.eval_bool_mask(&combined, self.ctx.params)?;
                for (pos, (&l, &r)) in self
                    .acc
                    .cand_l
                    .iter()
                    .zip(self.acc.cand_r.iter())
                    .enumerate()
                {
                    if mask.value(pos) {
                        let slot = &mut first_match[l as usize];
                        if slot.is_some() {
                            self.acc.cand_l.clear();
                            self.acc.cand_r.clear();
                            self.cand_bytes = 0;
                            return Err(Error::SqlExec(
                                "scalar subquery produced more than one row".into(),
                            ));
                        }
                        *slot = Some(r);
                    }
                }
                Ok(true)
            }
        };

        self.acc.cand_l.clear();
        self.acc.cand_r.clear();
        self.cand_bytes = 0;
        res
    }

    pub(super) fn finish(
        mut self,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if !self.flush_candidates(emit)? {
            return Ok(false);
        }
        match self.acc.state {
            JoinAccState::InnerOrCross => Ok(true),
            JoinAccState::Left { matched } => emit_left_unmatched_chunks(
                self.left_batch,
                self.n_left_u32,
                &matched,
                self.right_batch.num_columns(),
                self.output_schema,
                self.chunk_size,
                self.ctx,
                emit,
            ),
            JoinAccState::SemiOrAnti { matched } => emit_semi_anti_chunks(
                self.left_batch,
                self.n_left_u32,
                &matched,
                self.kind == JoinKind::Semi,
                self.chunk_size,
                self.ctx,
                emit,
            ),
            JoinAccState::Single { first_match } => emit_single_chunks(
                self.left_batch,
                self.right_batch,
                &first_match,
                self.output_schema,
                self.chunk_size,
                self.ctx,
                emit,
            ),
            JoinAccState::MarkExists { matched } => emit_mark_exists_chunks(
                self.left_batch,
                &matched,
                self.output_schema,
                self.chunk_size,
                self.ctx,
                emit,
            ),
            JoinAccState::MarkIn { saw_true, saw_null } => emit_mark_in_chunks(
                self.left_batch,
                &saw_true,
                &saw_null,
                self.output_schema,
                self.chunk_size,
                self.ctx,
                emit,
            ),
        }
    }
}

/// Per-chunk byte budget for join outputs (`F-014`): bounded by both `target_batch_bytes` and
/// a quarter of the hard memory cap.
#[inline]
#[doc(hidden)]
pub fn join_byte_budget(ctx: &ExecContext<'_>) -> usize {
    ctx.op_context().chunk_budget_bytes(4)
}

/// Drive `flush` over `rows` (left row indices) in chunks bounded by `chunk_size` rows and the
/// join byte budget measured from the actual left row widths.
pub(super) fn for_each_left_index_chunk(
    left_batch: &ExecBatch,
    rows: impl Iterator<Item = u32>,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    mut flush: impl FnMut(&[u32]) -> Result<bool>,
) -> Result<bool> {
    let sizer = BatchRowSizer::from_exec_batch(left_batch);
    let budget = join_byte_budget(ctx);
    let mut chunk = Vec::with_capacity(chunk_size.min(left_batch.num_rows()));
    let mut bytes = 0usize;
    for row in rows {
        chunk.push(row);
        bytes = bytes.saturating_add(sizer.row_bytes(row as usize));
        if chunk.len() >= chunk_size || bytes >= budget {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if !flush(&chunk)? {
                return Ok(false);
            }
            chunk.clear();
            bytes = 0;
        }
    }
    if !chunk.is_empty() {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        return flush(&chunk);
    }
    Ok(true)
}

/// Drive `emit_slice(start, len)` over contiguous left row ranges bounded by `chunk_size` rows
/// and the join byte budget measured from actual left row widths.
fn for_each_left_slice(
    left_batch: &ExecBatch,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    mut emit_slice: impl FnMut(usize, usize) -> Result<bool>,
) -> Result<bool> {
    let sizer = BatchRowSizer::from_exec_batch(left_batch);
    let budget = join_byte_budget(ctx);
    let n_left = left_batch.num_rows();
    let mut start = 0usize;
    while start < n_left {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let (len, _) = sizer.next_chunk(start, chunk_size, budget);
        if !emit_slice(start, len)? {
            return Ok(false);
        }
        start += len;
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn emit_left_unmatched_chunks(
    left_batch: &ExecBatch,
    n_left_u32: u32,
    matched: &[bool],
    right_width: usize,
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    let unmatched = (0..n_left_u32).filter(|&l| !matched[l as usize]);
    for_each_left_index_chunk(left_batch, unmatched, chunk_size, ctx, |chunk| {
        let padded = build_null_padded_left(left_batch, chunk, right_width, output_schema, ctx)?;
        emit(padded)
    })
}

#[doc(hidden)]
pub fn emit_semi_anti_chunks(
    left_batch: &ExecBatch,
    n_left_u32: u32,
    matched: &[bool],
    keep_matched: bool,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    let kept = (0..n_left_u32).filter(|&l| matched[l as usize] == keep_matched);
    for_each_left_index_chunk(left_batch, kept, chunk_size, ctx, |chunk| {
        let idx = UInt32Array::from(chunk.to_vec());
        // `ExecBatch::take` keeps only the left owner groups the output still aliases.
        emit(left_batch.take(&idx)?)
    })
}

#[doc(hidden)]
pub fn emit_single_chunks(
    left_batch: &ExecBatch,
    right_batch: &ExecBatch,
    first_match: &[Option<u32>],
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    for_each_left_slice(left_batch, chunk_size, ctx, |start, len| {
        let out = build_single_join_batch(
            &left_batch.slice(start, len),
            right_batch,
            &first_match[start..start + len],
            output_schema,
            ctx,
        )?;
        emit(out)
    })
}

/// Escaping `left[start..start + len] ++ mark` output keeping the left owner.
fn build_mark_batch(
    left_batch: &ExecBatch,
    start: usize,
    len: usize,
    mark_col: ArrayRef,
    output_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    let left_slice = left_batch.slice(start, len);
    let mut cols = left_slice.batch.columns().to_vec();
    cols.push(mark_col);
    let out = RecordBatch::try_new(Arc::clone(output_schema), cols)?;
    finalize_derived_join_batch(out, &[&left_slice], ctx, "join_mark_output")
}

#[doc(hidden)]
pub fn emit_mark_exists_chunks(
    left_batch: &ExecBatch,
    matched: &[bool],
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    for_each_left_slice(left_batch, chunk_size, ctx, |start, len| {
        let mark_col: ArrayRef = Arc::new(BooleanArray::new(
            BooleanBuffer::collect_bool(len, |i| matched[start + i]),
            None,
        ));
        emit(build_mark_batch(
            left_batch,
            start,
            len,
            mark_col,
            output_schema,
            ctx,
        )?)
    })
}

pub(super) fn emit_mark_in_chunks(
    left_batch: &ExecBatch,
    saw_true: &[bool],
    saw_null: &[bool],
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    for_each_left_slice(left_batch, chunk_size, ctx, |start, len| {
        let marks: Vec<Option<bool>> = (start..start + len)
            .map(|i| {
                if saw_true[i] {
                    Some(true)
                } else if saw_null[i] {
                    None
                } else {
                    Some(false)
                }
            })
            .collect();
        let mark_col: ArrayRef = Arc::new(BooleanArray::from(marks));
        emit(build_mark_batch(
            left_batch,
            start,
            len,
            mark_col,
            output_schema,
            ctx,
        )?)
    })
}

// =========================================================================
// IndexNestedLoopJoinOp (Streaming Secondary-Index Probe Fast Path)
// =========================================================================
