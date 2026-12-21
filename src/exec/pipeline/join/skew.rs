use super::*;

impl HashJoinProbeOp {
    pub(super) fn new_grace_tile(
        &self,
        batch: ExecBatch,
        row_offset: usize,
        kind: JoinKind,
        ctx: &ExecContext<'_>,
    ) -> Result<GraceProbeTile> {
        let num_rows = checked_row_count_u32(batch.num_rows(), "Grace hash join probe")?;
        let keys = self.eval_grace_probe_keys(&batch.batch, ctx)?;
        Ok(GraceProbeTile {
            batch,
            row_offset,
            rows: GraceProbeRows::new(keys, num_rows),
            acc: JoinAccumulator::new(kind, num_rows as usize),
        })
    }

    pub(super) fn eval_grace_probe_keys(
        &self,
        batch: &RecordBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<Arc<[ColumnarValue]>> {
        self.left_keys
            .iter()
            .map(|key| key.eval(batch, ctx.params))
            .collect()
    }

    /// The candidate loop and final output are separate steps. Each loop step
    /// advances at most one batch worth of candidates, so at most one candidate
    /// batch can be emitted even if a single key matches an entire build table.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn step_grace_tile(
        &self,
        tile: &mut GraceProbeTile,
        table: &HashJoinTable,
        lookup: GraceLookup,
        kind: JoinKind,
        matched_right: Option<&mut [u8]>,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let mut eval = JoinStreamEvaluator::resume(
            &tile.batch,
            &table.right_exec,
            kind,
            self.residual_on.as_ref(),
            &self.combined_schema,
            &self.output_schema,
            ctx,
            tile.rows.num_rows,
            std::mem::take(&mut tile.acc),
        )
        .with_matched_right(matched_right);
        let keep = if !tile.rows.done() {
            tile.rows.step(
                table,
                &self.state.null_safe,
                lookup,
                eval.chunk_size,
                |event| match event {
                    GraceProbeEvent::Match(l, r) => eval.push_candidate(l, r, emit),
                    GraceProbeEvent::StartRow(_) => Ok(ProbeAction::Continue),
                },
            )?
        } else if !eval.acc.cand_l.is_empty() {
            eval.flush_candidates(emit)?
        } else {
            // Normal and inner-skew tiles are at most one output batch wide.
            return Ok(if eval.finish(emit)? {
                FlushStatus::Done
            } else {
                FlushStatus::Stopped
            });
        };
        tile.acc = eval.acc;
        Ok(if keep {
            FlushStatus::More
        } else {
            FlushStatus::Stopped
        })
    }

    pub(super) fn step_skew_single(
        &self,
        task: &mut GraceSkewSingle,
        part_budget: usize,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let chunk_size = ctx.target_batch_size().max(1);
        if task.tile.is_none() {
            let Some((left, _)) =
                task.input
                    .next_with(&task.probe_reader, chunk_size, |index| {
                        read_block_with_relief(
                            &task.probe_reader,
                            index,
                            "grace_skew_single_probe_block",
                            ctx,
                        )
                    })?
            else {
                return Ok(FlushStatus::Done);
            };
            let n_left = checked_row_count_u32(left.num_rows(), "Grace skew Single probe tile")?;
            let rows = GraceProbeRows::new(self.eval_grace_probe_keys(&left.batch, ctx)?, n_left);
            task.tile = Some(Box::new(GraceSkewSingleTile {
                left,
                rows,
                matches: SpilledSingleMatches::new(n_left as usize, ctx)?,
                next_build: GraceBuildPosition::default(),
                chunk: None,
            }));
        }
        let tile = task.tile.as_mut().expect("skew Single probe tile loaded");
        let reader = &task.build_reader;
        let Some(chunk) = &tile.chunk else {
            let first = tile.next_build;
            if first.block == reader.block_count() {
                let keep =
                    tile.matches
                        .emit_next(&tile.left, reader, &self.output_schema, ctx, emit)?;
                if tile.matches.done() {
                    task.tile = None;
                }
                return Ok(if keep {
                    FlushStatus::More
                } else {
                    FlushStatus::Stopped
                });
            }
            let (table, table_res) =
                self.load_skew_chunk(reader, &mut tile.next_build, part_budget, None, ctx)?;
            tile.chunk = Some(GraceSkewSingleChunk {
                table,
                _table_res: table_res,
                first,
            });
            return Ok(FlushStatus::More);
        };

        let flush = |matches: &mut SpilledSingleMatches| {
            matches.flush(
                &tile.left.batch,
                &chunk.table.right_batch,
                self.residual_on.as_ref(),
                &self.combined_schema,
                ctx,
                |row| chunk.locate(row, reader),
            )
        };
        if tile.rows.done() {
            flush(&mut tile.matches)?;
            tile.chunk = None;
            tile.rows.row = 0;
        } else {
            tile.rows.step(
                &chunk.table,
                &self.state.null_safe,
                GraceLookup::Exact,
                chunk_size,
                |event| {
                    if let GraceProbeEvent::Match(l, r) = event {
                        tile.matches.push(l, r, chunk_size, flush)?;
                    }
                    Ok(ProbeAction::Continue)
                },
            )?;
        }
        Ok(FlushStatus::More)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn step_skew_tile(
        &self,
        tile: &mut GraceProbeTile,
        table: &HashJoinTable,
        matched_bits: &mut [u8],
        saw_null_bits: &mut [u8],
        mut matched_right: Option<&mut [u8]>,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let chunk_size = ctx.target_batch_size().max(1);
        let row_offset = tile.row_offset;
        let left_batch = &tile.batch;
        let left_sizer = BatchRowSizer::from_exec_batch(left_batch);
        let right_sizer = BatchRowSizer::from_exec_batch(&table.right_exec);
        let byte_budget = join_byte_budget(ctx);
        let cand_l = &mut tile.acc.cand_l;
        let cand_r = &mut tile.acc.cand_r;
        // Candidates parked between steps count toward the byte budget (`F-014`).
        let mut cand_bytes = cand_l
            .iter()
            .zip(cand_r.iter())
            .fold(0usize, |total, (&l, &r)| {
                total
                    .saturating_add(left_sizer.row_bytes(l as usize))
                    .saturating_add(right_sizer.row_bytes(r as usize))
            });
        let tracks_existence = matches!(
            self.kind,
            JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. }
        );
        let mut flush = |cand_l: &mut Vec<u32>, cand_r: &mut Vec<u32>, matched_bits: &mut [u8]| {
            self.flush_skew_candidates(
                left_batch,
                row_offset,
                table,
                cand_l,
                cand_r,
                matched_bits,
                saw_null_bits,
                matched_right.as_deref_mut(),
                ctx,
                emit,
            )
        };
        if tile.rows.done() {
            return Ok(if flush(cand_l, cand_r, matched_bits)? {
                FlushStatus::Done
            } else {
                FlushStatus::Stopped
            });
        }
        let keep = tile.rows.step(
            table,
            &self.state.null_safe,
            GraceLookup::Exact,
            chunk_size,
            |event| {
                match event {
                    GraceProbeEvent::StartRow(l) => {
                        if tracks_existence && bit_get(matched_bits, row_offset + l as usize) {
                            return Ok(ProbeAction::SkipLeftRow);
                        }
                    }
                    GraceProbeEvent::Match(l, r) => {
                        let global = row_offset + l as usize;
                        if tracks_existence && self.residual_on.is_none() {
                            bit_set(matched_bits, global);
                            return Ok(ProbeAction::SkipLeftRow);
                        }
                        cand_l.push(l);
                        cand_r.push(r);
                        cand_bytes = cand_bytes
                            .saturating_add(left_sizer.row_bytes(l as usize))
                            .saturating_add(right_sizer.row_bytes(r as usize));
                        if cand_l.len() >= chunk_size || cand_bytes >= byte_budget {
                            cand_bytes = 0;
                            if !flush(cand_l, cand_r, matched_bits)? {
                                return Ok(ProbeAction::StopPipeline);
                            }
                            if tracks_existence && bit_get(matched_bits, global) {
                                return Ok(ProbeAction::SkipLeftRow);
                            }
                        }
                    }
                }
                Ok(ProbeAction::Continue)
            },
        )?;
        Ok(if keep {
            FlushStatus::More
        } else {
            FlushStatus::Stopped
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn flush_skew_candidates(
        &self,
        left_batch: &ExecBatch,
        global_row_offset: usize,
        tbl: &HashJoinTable,
        cand_l: &mut Vec<u32>,
        cand_r: &mut Vec<u32>,
        matched_bits: &mut [u8],
        saw_null_bits: &mut [u8],
        mut matched_right: Option<&mut [u8]>,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if cand_l.is_empty() {
            return Ok(true);
        }
        let res = match self.kind {
            JoinKind::Left | JoinKind::Full => {
                let combined = build_combined_batch(
                    left_batch,
                    &tbl.right_exec,
                    cand_l,
                    cand_r,
                    &self.output_schema,
                    ctx,
                )?;
                let out = match self.residual_on.as_ref() {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, ctx.params)?;
                        for (pos, (&l, &r)) in cand_l.iter().zip(cand_r.iter()).enumerate() {
                            if mask.value(pos) {
                                bit_set(matched_bits, global_row_offset + l as usize);
                                if let Some(mr) = matched_right.as_deref_mut() {
                                    bit_set(mr, r as usize);
                                }
                            }
                        }
                        combined.into_filtered(&mask)?
                    }
                    None => {
                        for (&l, &r) in cand_l.iter().zip(cand_r.iter()) {
                            bit_set(matched_bits, global_row_offset + l as usize);
                            if let Some(mr) = matched_right.as_deref_mut() {
                                bit_set(mr, r as usize);
                            }
                        }
                        combined
                    }
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { is_in: false } => {
                let pred = self.residual_on.as_ref().expect("residual_on required");
                let combined = build_combined_batch_raw(
                    &left_batch.batch,
                    &tbl.right_batch,
                    cand_l,
                    cand_r,
                    &self.combined_schema,
                )?;
                let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                for (pos, &l) in cand_l.iter().enumerate() {
                    if mask.value(pos) {
                        bit_set(matched_bits, global_row_offset + l as usize);
                    }
                }
                Ok(true)
            }
            JoinKind::Mark { is_in: true } => {
                let pred = self.residual_on.as_ref().expect("residual_on required");
                let combined = build_combined_batch_raw(
                    &left_batch.batch,
                    &tbl.right_batch,
                    cand_l,
                    cand_r,
                    &self.combined_schema,
                )?;
                let b3 = pred.eval_bool_3vl(&combined, ctx.params)?;
                for (pos, &l) in cand_l.iter().enumerate() {
                    let g = global_row_offset + l as usize;
                    if b3.is_null(pos) {
                        bit_set(saw_null_bits, g);
                    } else if b3.value(pos) {
                        bit_set(matched_bits, g);
                    }
                }
                Ok(true)
            }
            JoinKind::Inner | JoinKind::Cross | JoinKind::Single | JoinKind::Asof => unreachable!(),
        };
        cand_l.clear();
        cand_r.clear();
        res
    }

    pub(super) fn emit_skew_final_block(
        &self,
        left_batch: &ExecBatch,
        global_row_offset: usize,
        matched_bits: &[u8],
        saw_null_bits: &[u8],
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let n_left = left_batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        let n_left_u32 = checked_row_count_u32(n_left, "skew final")?;
        let chunk_size = ctx.target_batch_size().max(1);
        match self.kind {
            JoinKind::Inner | JoinKind::Cross => Ok(true),
            JoinKind::Single | JoinKind::Asof => unreachable!(),
            JoinKind::Left | JoinKind::Full => {
                let mut unmatched = Vec::new();
                for i in 0..n_left_u32 {
                    if !bit_get(matched_bits, global_row_offset + i as usize) {
                        unmatched.push(i);
                    }
                }
                emit_unmatched_left_rows(
                    left_batch,
                    &unmatched,
                    self.kind,
                    self.state.right_schema.fields().len(),
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
            JoinKind::Semi | JoinKind::Anti => {
                let matched: Vec<bool> = (0..n_left)
                    .map(|i| bit_get(matched_bits, global_row_offset + i))
                    .collect();
                emit_semi_anti_chunks(
                    left_batch,
                    n_left_u32,
                    &matched,
                    self.kind == JoinKind::Semi,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
            JoinKind::Mark { is_in: false } => {
                let matched: Vec<bool> = (0..n_left)
                    .map(|i| bit_get(matched_bits, global_row_offset + i))
                    .collect();
                emit_mark_exists_chunks(
                    left_batch,
                    &matched,
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
            JoinKind::Mark { is_in: true } => {
                let saw_true: Vec<bool> = (0..n_left)
                    .map(|i| bit_get(matched_bits, global_row_offset + i))
                    .collect();
                let saw_null: Vec<bool> = (0..n_left)
                    .map(|i| bit_get(saw_null_bits, global_row_offset + i))
                    .collect();
                emit_mark_in_chunks(
                    left_batch,
                    &saw_true,
                    &saw_null,
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
        }
    }
}
