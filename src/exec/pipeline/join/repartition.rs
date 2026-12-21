use super::*;

impl HashJoinProbeOp {
    /// Repartition the build side first. Skewed build partitions skip probe repartitioning.
    pub(super) fn start_grace_repartition(
        &self,
        task: &GracePartitionTask,
        repart_budget: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<GraceRepartition>> {
        let sub_hasher = task.hasher.next_depth(task.depth + 1);
        let sub_p = choose_partition_count(repart_budget);
        let mut build_pw = RadixPartitionWriter::new(
            Arc::clone(&self.state.right_schema),
            false,
            sub_p,
            ctx.query_id(),
            Arc::clone(ctx.spill_manager()),
            ctx.reserve_memory("grace_repart_build"),
            repart_budget / 2,
        );
        let p_count = build_pw.num_partitions();
        let mut key_cols = Vec::with_capacity(self.state.right_keys.len());
        let mut tmp_key = Vec::with_capacity(self.state.right_keys.len().saturating_mul(10));

        for b_idx in 0..task.build_reader.block_count() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let eb = match task
                .build_reader
                .read_batch_retained(b_idx, ctx.reserve_memory("grace_repartition_build_read"))
            {
                Ok(eb) => eb,
                Err(Error::MemoryLimitExceeded { .. }) => {
                    build_pw.flush_all_staged(ctx.stats)?;
                    read_block_with_relief(
                        &task.build_reader,
                        b_idx,
                        "grace_repartition_build_read",
                        ctx,
                    )?
                }
                Err(error) => return Err(error),
            };
            let _scope = admission_scope("hash_join", "repartition_build");
            let template = ctx.reserve_memory("grace_repartition_build_workspace");
            let mut workspace = SpillWorkspace::new(&template, template.label());
            let route = eb.num_rows().saturating_mul(size_of::<u16>());
            let required = grace_write_bytes(&eb.batch, self.state.right_keys.len(), p_count)
                .saturating_add(route);
            if !workspace.ensure(required)? {
                return Ok(None);
            }
            workspace.drain(|| {
                let mut routing = ctx.reserve_memory("grace_repartition_build_route");
                routing.try_grow(route)?;
                let n = eb.num_rows();
                key_cols.clear();
                for k in &self.state.right_keys {
                    key_cols.push(k.eval(&eb.batch, ctx.params)?);
                }
                let mut pids = vec![u16::MAX; n];
                let mut encoder =
                    JoinRowEncoder::new(&key_cols, &self.state.null_safe, &mut tmp_key);
                for (r, pid) in pids.iter_mut().enumerate().take(n) {
                    if let Some(key) = encoder.encode(r, None)? {
                        *pid = sub_hasher.partition_of(key, p_count) as u16;
                    }
                }
                build_pw.write_batch_by_partitions(&eb, &pids, ctx.stats)?;
                Ok::<_, Error>(())
            })?;
        }
        let child_builds = build_pw.finish(ctx.stats)?;
        let max_child_rows = child_builds
            .iter()
            .flatten()
            .map(|r| r.row_count())
            .max()
            .unwrap_or(0);
        // Require at least 10% reduction in largest child partition; otherwise it's single-key skew.
        if max_child_rows.saturating_mul(10) >= task.build_reader.row_count().saturating_mul(9) {
            return Ok(None);
        }

        // Partition probe side with the exact same hasher and partition count.
        let probe_writer = RadixPartitionWriter::new(
            Arc::clone(task.probe_reader.schema()),
            false,
            p_count,
            ctx.query_id(),
            Arc::clone(ctx.spill_manager()),
            ctx.reserve_memory("grace_repart_probe"),
            repart_budget / 2,
        );
        Ok(Some(GraceRepartition {
            depth: task.depth + 1,
            hasher: sub_hasher,
            child_builds,
            probe_reader: Arc::clone(&task.probe_reader),
            probe_writer,
            next_probe_block: 0,
            block: None,
        }))
    }

    fn repartition_probe_block(
        &self,
        task: &GraceRepartition,
        batch: ExecBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<GraceRepartitionBlock> {
        checked_row_count_u32(batch.num_rows(), "Grace repartition probe")?;
        probe_repartition_point!(ProbeRepartitionPoint::BeforeFunding);
        let _scope = admission_scope("hash_join", "repartition_probe_route");
        let template = ctx.reserve_memory("grace_repartition_probe_workspace");
        let mut workspace = SpillWorkspace::new(&template, template.label());
        let route = batch
            .num_rows()
            .saturating_mul(size_of::<u16>() + 2 * size_of::<u32>());
        let required =
            grace_write_bytes(&batch.batch, self.left_keys.len(), task.child_builds.len())
                .saturating_add(route);
        if !workspace.ensure(required)? {
            return Err(grace_workspace_refusal(workspace.shortfall(required), ctx));
        }
        let (partitions, unmatched, routing) = workspace.drain(|| {
            let mut routing = ctx.reserve_memory("grace_repartition_probe_route");
            routing.try_grow(route)?;
            let key_cols = self
                .left_keys
                .iter()
                .map(|key| key.eval(&batch.batch, ctx.params))
                .collect::<Result<Vec<_>>>()?;
            let mut partitions = vec![u16::MAX; batch.num_rows()];
            let mut unmatched = Vec::new();
            let mut tmp_key = Vec::with_capacity(self.left_keys.len().saturating_mul(10));
            let mut encoder = JoinRowEncoder::new(&key_cols, &self.state.null_safe, &mut tmp_key);
            for (row, pid) in partitions.iter_mut().enumerate() {
                if let Some(key) = encoder.encode(row, None)? {
                    let p = task.hasher.partition_of(key, task.child_builds.len());
                    if task.child_builds[p].is_some() {
                        *pid = p as u16;
                        continue;
                    }
                }
                if !matches!(
                    self.kind,
                    JoinKind::Inner | JoinKind::Cross | JoinKind::Semi
                ) {
                    unmatched.push(row as u32);
                }
            }
            Ok::<_, Error>((partitions, unmatched, routing))
        })?;
        probe_repartition_point!(ProbeRepartitionPoint::Funded);
        Ok(GraceRepartitionBlock {
            batch,
            workspace,
            _routing: routing,
            partitions,
            unmatched,
            next_unmatched: 0,
        })
    }

    pub(super) fn step_grace_repartition(
        &self,
        task: &mut GraceRepartition,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        if task.block.is_none() {
            if task.next_probe_block == task.probe_reader.block_count() {
                return Ok(FlushStatus::Done);
            }
            let batch = match task.probe_reader.read_batch_retained(
                task.next_probe_block,
                ctx.reserve_memory("grace_repartition_probe_read"),
            ) {
                Ok(batch) => batch,
                Err(Error::MemoryLimitExceeded { .. }) => {
                    task.probe_writer.flush_all_staged(ctx.stats)?;
                    read_block_with_relief(
                        &task.probe_reader,
                        task.next_probe_block,
                        "grace_repartition_probe_read",
                        ctx,
                    )?
                }
                Err(error) => return Err(error),
            };
            task.next_probe_block += 1;
            task.block = Some(self.repartition_probe_block(task, batch, ctx)?);
        }
        let block = task.block.as_mut().expect("repartition probe block loaded");
        let chunk_size = ctx.target_batch_size().max(1);
        let end = block
            .next_unmatched
            .saturating_add(chunk_size)
            .min(block.unmatched.len());
        if !emit_unmatched_left_rows(
            &block.batch,
            &block.unmatched[block.next_unmatched..end],
            self.kind,
            self.state.right_schema.fields().len(),
            &self.output_schema,
            chunk_size,
            ctx,
            emit,
        )? {
            return Ok(FlushStatus::Stopped);
        }
        block.next_unmatched = end;
        if end == block.unmatched.len() {
            let block = task.block.take().expect("repartition probe block loaded");
            let _scope = admission_scope("hash_join", "repartition_probe_scatter");
            block.workspace.drain(|| {
                task.probe_writer.write_batch_by_partitions(
                    &block.batch,
                    &block.partitions,
                    ctx.stats,
                )
            })?;
            probe_repartition_point!(ProbeRepartitionPoint::Scattered);
        }
        Ok(FlushStatus::More)
    }

    pub(super) fn step_grace_fallback(
        &self,
        task: &mut GraceFallback,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let _scope = admission_scope("hash_join", "fallback");
        let workspace = task
            .workspace
            .take()
            .expect("fallback read workspace funded at seal");
        let result = workspace.drain_for(
            &[
                "hash_join_fallback_probe_block",
                "hash_join_fallback_build_block",
                "hash_join_fallback_tile",
                "hash_join_fallback_candidates",
                "join_right_padded_output",
            ],
            || self.step_grace_fallback_funded(task, ctx, emit),
        );
        task.workspace = Some(workspace);
        result
    }

    fn step_grace_fallback_funded(
        &self,
        task: &mut GraceFallback,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let chunk_size = ctx.target_batch_size().max(1);
        if let Some((next_block, current)) = task.unmatched_build.as_mut() {
            if current.is_none() {
                if *next_block == task.build_reader.block_count() {
                    task.matched_build = Vec::new();
                    task._matched_build_res = None;
                    return Ok(FlushStatus::Done);
                }
                let batch = Self::read_fallback_build(&task.build_reader, *next_block, ctx)?;
                *current = Some((batch, 0));
            }
            let block_idx = *next_block;
            let (batch, cursor) = current.as_mut().expect("fallback build block loaded");
            let left_width = self
                .output_schema
                .fields()
                .len()
                .saturating_sub(self.state.right_schema.fields().len());
            let bit_offset = task.build_block_offsets[block_idx];
            match step_unmatched_right_batch(
                batch,
                &task.matched_build,
                bit_offset,
                cursor,
                left_width,
                &self.output_schema,
                chunk_size,
                ctx,
                emit,
            )? {
                FlushStatus::Stopped => return Ok(FlushStatus::Stopped),
                FlushStatus::Done => {
                    *current = None;
                    *next_block += 1;
                    return Ok(FlushStatus::More);
                }
                FlushStatus::More => return Ok(FlushStatus::More),
            }
        }
        if task.tile.is_none() {
            let Some((left, _)) =
                task.input
                    .next_with(&task.probe_reader, chunk_size, |index| {
                        read_block_with_relief(
                            &task.probe_reader,
                            index,
                            "hash_join_fallback_probe_block",
                            ctx,
                        )
                    })?
            else {
                if self.kind == JoinKind::Full {
                    task.unmatched_build = Some((0, None));
                    return Ok(FlushStatus::More);
                }
                return Ok(FlushStatus::Done);
            };
            checked_row_count_u32(left.num_rows(), "Grace fallback probe tile")?;
            let n_left = left.num_rows();
            let mut reservation = ctx.reserve_memory("hash_join_fallback_tile");
            let row_state_bytes = match self.kind {
                JoinKind::Inner | JoinKind::Cross => 0,
                JoinKind::Single => size_of::<Option<u32>>() + size_of::<Option<usize>>(),
                JoinKind::Mark { is_in: true } => 2 * size_of::<bool>(),
                _ => size_of::<bool>(),
            };
            reservation.try_grow(n_left.saturating_mul(row_state_bytes))?;
            let single_match_blocks = if self.kind == JoinKind::Single {
                vec![None; n_left]
            } else {
                Vec::new()
            };
            task.tile = Some(Box::new(GraceFallbackTile {
                left_keys: self.eval_grace_probe_keys(&left.batch, ctx)?,
                left,
                left_row: 0,
                probe_values: Vec::new(),
                build_block: 0,
                build_row: 0,
                build: None,
                candidates: Vec::new(),
                acc: JoinAccumulator::new(self.kind, n_left),
                single_match_blocks,
                final_row: 0,
                _reservation: reservation,
            }));
        }
        let tile = task.tile.as_mut().expect("fallback probe tile loaded");
        let reader = &task.build_reader;
        let matched_build = &mut task.matched_build;
        let build_block_offsets = &task.build_block_offsets;
        if tile.left_row as usize == tile.left.num_rows() {
            if !tile.candidates.is_empty() {
                return self.flush_fallback_candidates(
                    tile,
                    reader,
                    matched_build,
                    build_block_offsets,
                    ctx,
                    emit,
                );
            }
            if self.kind == JoinKind::Single {
                let keep = self.emit_fallback_single(tile, reader, ctx, emit)?;
                if tile.final_row == tile.left.num_rows() {
                    task.tile = None;
                }
                return Ok(if keep {
                    FlushStatus::More
                } else {
                    FlushStatus::Stopped
                });
            }
            let right = ExecBatch::empty(Arc::clone(&self.state.right_schema));
            let keep = self
                .fallback_evaluator(&tile.left, &right, std::mem::take(&mut tile.acc), ctx)
                .finish(emit)?;
            task.tile = None;
            return Ok(if keep {
                FlushStatus::More
            } else {
                FlushStatus::Stopped
            });
        }

        // The build cursor advances inside each probe row. Keep partial candidate
        // batches across build blocks so key comparison errors and residual evaluation
        // reach the same early-stop points as the in-memory evaluator.
        for _ in 0..chunk_size {
            let l = tile.left_row;
            if l as usize == tile.left.num_rows() {
                break;
            }
            if tile.acc.is_left_row_decided(l as usize) || tile.build_block == reader.block_count()
            {
                tile.advance_left();
                continue;
            }
            if tile.probe_values.is_empty() {
                tile.probe_values = tile
                    .left_keys
                    .iter()
                    .map(|column| column.value_at(l as usize))
                    .collect::<Result<_>>()?;
            }
            let index = tile.build_block;
            if tile.build.as_ref().is_none_or(|build| build.index != index) {
                tile.build = None;
                let batch = Self::read_fallback_build(reader, index, ctx)?;
                checked_row_count_u32(batch.num_rows(), "Grace fallback build block")?;
                let keys = self
                    .state
                    .right_keys
                    .iter()
                    .map(|key| key.eval(&batch.batch, ctx.params))
                    .collect::<Result<_>>()?;
                tile.build = Some(GraceFallbackBuildBlock { index, batch, keys });
                return Ok(FlushStatus::More);
            }
            let build = tile.build.as_ref().unwrap();
            let r = tile.build_row;
            if r as usize == build.batch.num_rows() {
                tile.build_block += 1;
                tile.build_row = 0;
                continue;
            }
            tile.build_row += 1;
            if !fallback_keys_equal(
                &tile.probe_values,
                &build.keys,
                r as usize,
                &self.state.null_safe,
            )? {
                continue;
            }

            if self.residual_on.is_none()
                && matches!(
                    self.kind,
                    JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. } | JoinKind::Single
                )
            {
                let mut eval = self.fallback_evaluator(
                    &tile.left,
                    &build.batch,
                    std::mem::take(&mut tile.acc),
                    ctx,
                );
                let action = eval.push_candidate(l, r, emit)?;
                tile.acc = eval.acc;
                if self.kind == JoinKind::Single {
                    tile.single_match_blocks[l as usize] = Some(index);
                }
                if action == ProbeAction::SkipLeftRow {
                    tile.advance_left();
                }
                continue;
            }

            if tile.candidates.len() == tile.candidates.capacity() {
                let extra = tile
                    .candidates
                    .len()
                    .max(1)
                    .min(chunk_size - tile.candidates.len());
                tile._reservation.try_grow(extra.saturating_mul(
                    size_of::<(u32, GraceFallbackMatch)>() + 2 * size_of::<u32>(),
                ))?;
                tile.candidates.reserve_exact(extra);
            }
            tile.candidates.push((
                l,
                GraceFallbackMatch {
                    block: index,
                    row: r,
                },
            ));
            if tile.candidates.len() == chunk_size {
                return self.flush_fallback_candidates(
                    tile,
                    reader,
                    matched_build,
                    build_block_offsets,
                    ctx,
                    emit,
                );
            }
        }
        Ok(FlushStatus::More)
    }

    fn read_fallback_build(
        reader: &RunFileReader,
        index: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<ExecBatch> {
        read_block_with_relief(reader, index, "hash_join_fallback_build_block", ctx)
    }

    fn fallback_evaluator<'a, 'c>(
        &'a self,
        left: &'a ExecBatch,
        right: &'a ExecBatch,
        acc: JoinAccumulator,
        ctx: &'a ExecContext<'c>,
    ) -> JoinStreamEvaluator<'a, 'c> {
        JoinStreamEvaluator::resume(
            left,
            right,
            self.kind,
            self.residual_on.as_ref(),
            &self.combined_schema,
            &self.output_schema,
            ctx,
            left.num_rows() as u32,
            acc,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn flush_fallback_candidates(
        &self,
        tile: &mut GraceFallbackTile,
        reader: &RunFileReader,
        matched_build: &mut [u8],
        build_block_offsets: &[usize],
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let candidates = &tile.candidates;
        let load = |index| match tile.build.as_ref() {
            Some(build) if build.index == index => Ok(build.batch.clone()),
            _ => Self::read_fallback_build(reader, index, ctx),
        };
        let first = candidates[0].1.block;
        let same_block = candidates.iter().all(|(_, hit)| hit.block == first);
        let mut gathered_memory = ctx.reserve_memory("hash_join_fallback_candidates");
        let right = if same_block {
            load(first)?
        } else {
            let mut gathered = Vec::new();
            for group in candidates.chunk_by(|a, b| a.1.block == b.1.block) {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let indices = UInt32Array::from_iter_values(group.iter().map(|(_, hit)| hit.row));
                let loaded = load(group[0].1.block)?;
                let right = loaded.take(&indices)?.compact_views()?;
                gathered_memory.try_grow(record_batch_memory_bytes(&right.batch))?;
                gathered.push(right.batch);
            }
            let right = concat_record_batches(&self.state.right_schema, &gathered)?;
            drop(gathered);
            gathered_memory.resize(record_batch_memory_bytes(&right))?;
            // Outputs aliasing the gathered build rows keep their charge (`F-003`).
            ExecBatch::new(right).attach_reservation(gathered_memory)
        };
        let mut matched_local = if self.kind == JoinKind::Full && !matched_build.is_empty() {
            vec![0u8; right.num_rows().div_ceil(8)]
        } else {
            Vec::new()
        };
        let mut eval = self
            .fallback_evaluator(&tile.left, &right, std::mem::take(&mut tile.acc), ctx)
            .with_matched_right(
                (!matched_local.is_empty()).then_some(matched_local.as_mut_slice()),
            );
        let mut keep = true;
        for (index, &(left, hit)) in candidates.iter().enumerate() {
            let r = if same_block { hit.row } else { index as u32 };
            // Flush at the row or byte budget (`F-014`).
            if eval.push_pair(left, r) {
                keep = eval.flush_candidates(emit)?;
                if !keep {
                    break;
                }
            }
        }
        if keep {
            keep = eval.flush_candidates(emit)?;
        }
        let mut acc = eval.acc;
        if !matched_local.is_empty() {
            for (index, &(_, hit)) in candidates.iter().enumerate() {
                let local_r = if same_block { hit.row as usize } else { index };
                if bit_get(&matched_local, local_r) {
                    bit_set(
                        matched_build,
                        build_block_offsets[hit.block] + hit.row as usize,
                    );
                }
            }
        }
        if let JoinAccState::Single { first_match } = &mut acc.state {
            for (index, &(left, hit)) in candidates.iter().enumerate() {
                let slot = &mut first_match[left as usize];
                let block_slot = &mut tile.single_match_blocks[left as usize];
                let candidate_row = if same_block { hit.row } else { index as u32 };
                if block_slot.is_none() && *slot == Some(candidate_row) {
                    *block_slot = Some(hit.block);
                    *slot = Some(hit.row);
                }
            }
        }
        tile.acc = acc;
        tile.candidates.clear();
        Ok(if keep {
            FlushStatus::More
        } else {
            FlushStatus::Stopped
        })
    }

    fn emit_fallback_single(
        &self,
        tile: &mut GraceFallbackTile,
        reader: &RunFileReader,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let JoinAccState::Single { first_match } = &tile.acc.state else {
            unreachable!()
        };
        let start = tile.final_row;
        let blocks = &tile.single_match_blocks[start..];
        let index = blocks[0];
        let (max_rows, _) = BatchRowSizer::from_exec_batch(&tile.left).next_chunk(
            start,
            ctx.target_batch_size().max(1),
            join_byte_budget(ctx),
        );
        let rows = blocks
            .iter()
            .take(max_rows)
            .take_while(|block| **block == index)
            .count();
        let right = match index {
            Some(index) => match tile.build.as_ref() {
                Some(build) if build.index == index => build.batch.clone(),
                _ => Self::read_fallback_build(reader, index, ctx)?,
            },
            None => ExecBatch::empty(Arc::clone(&self.state.right_schema)),
        };
        let left = tile.left.slice(start, rows);
        let out = build_single_join_batch(
            &left,
            &right,
            &first_match[start..start + rows],
            &self.output_schema,
            ctx,
        )?;
        tile.final_row += rows;
        emit(out)
    }
}
