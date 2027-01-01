use super::*;

impl WindowPartitionEvaluator<'_> {
    pub(super) fn prepare_ram_window_staged(
        &self,
        staged: &[StagedBatch],
        already_sorted: bool,
        partition_by: &[VecExpr],
        ctx: &ExecContext<'_>,
    ) -> Result<(ExecBatch, MemoryReservation)> {
        let mut memory = ctx.reserve_memory("window_in_memory");
        memory.try_grow(staged_total_bytes(staged))?;
        let input = concat_staged_batches(self.input_schema, staged)?;
        self.prepare_ram_window_input(input, memory, already_sorted, partition_by, ctx)
    }

    #[cfg(test)]
    pub(super) fn prepare_ram_window(
        &self,
        batches: &[ExecBatch],
        already_sorted: bool,
        partition_by: &[VecExpr],
        ctx: &ExecContext<'_>,
    ) -> Result<(ExecBatch, MemoryReservation)> {
        let mut memory = ctx.reserve_memory("window_in_memory");
        memory.try_grow(crate::exec::pipeline::sort::batch_bytes(batches))?;
        let input = crate::exec::pipeline::join::concat_exec_batches(self.input_schema, batches)?;
        self.prepare_ram_window_input(input, memory, already_sorted, partition_by, ctx)
    }

    fn prepare_ram_window_input(
        &self,
        input: ExecBatch,
        mut memory: MemoryReservation,
        already_sorted: bool,
        partition_by: &[VecExpr],
        ctx: &ExecContext<'_>,
    ) -> Result<(ExecBatch, MemoryReservation)> {
        let n = input.num_rows();
        checked_row_count_u32(n, "window partition")?;
        let mut peer_memory = ctx.reserve_memory("window_peer_workspace");
        peer_memory.try_grow(n.saturating_mul(
            2 * size_of::<usize>() + size_of::<i64>() + 2 * size_of::<PartitionSpan>(),
        ))?;
        let (sorted, partitions, peer_start, peer_end, dense_ranks) = if already_sorted {
            let (start, end, ranks) =
                compute_single_partition_peers(&input.batch, self.order_by, ctx)?;
            (
                input,
                vec![PartitionSpan { start: 0, end: n }],
                start,
                end,
                ranks,
            )
        } else {
            memory.try_grow(exec_batch_memory_bytes(&input))?;
            let result = partition_and_sort(
                &input,
                partition_by,
                self.order_by,
                ctx.params,
                Some(ctx),
                self.funcs.iter().any(|f| f.frame.has_range_offset()),
            )?;
            drop(input);
            memory.resize(exec_batch_memory_bytes(&result.0))?;
            result
        };

        let mut frames = std::collections::HashMap::new();
        let mut out_cols = sorted.batch.columns().to_vec();
        out_cols.reserve(self.funcs.len());
        for wf in self.funcs {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let mut workspace = ctx.reserve_memory("window_function_workspace");
            let row_bytes = match wf.func {
                WindowFuncKind::RowNumber
                | WindowFuncKind::Rank
                | WindowFuncKind::DenseRank
                | WindowFuncKind::CountStar => 8,
                _ => 3 * size_of::<Value>() + 2 * size_of::<usize>(),
            };
            let mut bytes = n.saturating_mul(row_bytes).saturating_add(384);
            if matches!(wf.output_type, DataType::VarChar | DataType::VarBytes) {
                let params = ctx.params.iter().map(value_payload_bytes);
                let mut max_payload = params.max().unwrap_or_default();
                let mut poller = Poller::default();
                for row in 0..n {
                    poller.spend(16)?;
                    let bytes =
                        crate::exec::spill::run_file::spill_gather_row_bytes(&sorted.batch, row);
                    max_payload = max_payload.max(bytes);
                }
                bytes =
                    bytes.saturating_add(window_view_output_bound(n.saturating_mul(max_payload)));
            }
            workspace.try_grow(bytes)?;
            let (starts, ends) = if wf.frame.has_range_offset()
                && !matches!(
                    wf.func,
                    WindowFuncKind::Rank
                        | WindowFuncKind::DenseRank
                        | WindowFuncKind::RowNumber
                        | WindowFuncKind::Lead
                        | WindowFuncKind::Lag
                ) {
                if let std::collections::hash_map::Entry::Vacant(entry) = frames.entry(wf.frame) {
                    peer_memory.try_grow(n.saturating_mul(2 * size_of::<usize>()))?;
                    let order = &self.order_by[0];
                    let values = order.expr.eval(&sorted.batch, ctx.params)?;
                    let (mut starts, mut ends) = (vec![n; n], vec![0; n]);
                    for span in &partitions {
                        let mut cur = range::RangeCursor::default();
                        let mut g = span.start;
                        while g < span.end {
                            let end = peer_end[g] + 1;
                            if self.centers.as_ref().is_none_or(|c| c.contains(&g)) {
                                cur.advance(
                                    wf.frame,
                                    order,
                                    peer_start[g]..end,
                                    span.end - span.start,
                                    |p| values.value_at(p + span.start),
                                )?;
                                if let Some((lo, hi)) = cur.bounds {
                                    starts[g..span.start + end].fill(lo);
                                    ends[g..span.start + end].fill(hi);
                                }
                            }
                            g = span.start + end;
                        }
                    }
                    entry.insert((starts, ends));
                }
                let (l, h) = &frames[&wf.frame];
                (l, h)
            } else {
                (&peer_start, &peer_end)
            };
            let column = eval_window_column(
                wf,
                &sorted.batch,
                &partitions,
                starts,
                ends,
                &dense_ranks,
                ctx.params,
            )?;
            workspace.resize(crate::exec::pipeline::sort::owned_column_bytes(
                &ColumnarValue::Array(Arc::clone(&column)),
                &sorted.batch,
            ))?;
            memory.absorb(&mut workspace);
            out_cols.push(column);
        }
        let batch = if self.output_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(self.output_schema), n)?
        } else {
            RecordBatch::try_new(Arc::clone(self.output_schema), out_cols)?
        };
        Ok((
            ExecBatch::from_parts(batch, sorted.weights, sorted.ownership),
            memory,
        ))
    }

    pub(super) fn emit_ram_window(
        &self,
        batch: ExecBatch,
        mut memory: MemoryReservation,
        ctx: &ExecContext<'_>,
        emit: &mut impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        let batch = if let Some(c) = &self.centers {
            batch.slice(c.start, c.len())
        } else {
            batch
        };
        let total_rows = batch.num_rows();
        if total_rows == 0 {
            return Ok(());
        }
        let target = ctx.target_batch_size().max(1);
        let byte_budget = ctx.op_context().chunk_budget_bytes(4);
        if total_rows <= target && exec_batch_memory_bytes(&batch) <= byte_budget {
            let bytes = exec_batch_memory_bytes(&batch);
            let part = memory.try_split_off(bytes, "window_ram_output");
            drop(memory);
            return emit(batch.attach_reservation(part));
        }
        let sizer = BatchRowSizer::from_exec_batch(&batch);
        let mut offset = 0usize;
        while offset < total_rows {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (mut len, _) = sizer.next_chunk(offset, target, byte_budget);
            len = len.max(1);
            // Pre-admit each detached chunk before allocating its independent buffers (`F-009`).
            let (chunk, chunk_res) = loop {
                let peak = batch.exact_detached_peak_bytes(offset, len);
                let mut res = ctx.reserve_memory("window_ram_output_chunk");
                match res.try_grow(peak) {
                    Ok(_) => {
                        let detached = batch.detach_rows(offset, len)?;
                        res.resize(exec_batch_memory_bytes(&detached))?;
                        break (detached, res);
                    }
                    Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                        len = (len / 2).max(1);
                    }
                    Err(err) => return Err(err),
                }
            };
            emit(chunk.attach_reservation(chunk_res))?;
            offset += len;
        }
        drop(batch);
        drop(memory);
        Ok(())
    }

    /// Streaming evaluator for a single oversized partition spilled to sequential runs.
    pub(super) fn eval_and_emit_spilled_partition(
        &self,
        readers: &[Arc<RunFileReader>],
        ctx: &ExecContext<'_>,
        emit: &mut impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        if readers.is_empty() {
            return Ok(());
        }

        let mut state_memory = ctx.reserve_memory("window_stream_states");
        state_memory.try_grow(
            self.funcs
                .len()
                .saturating_mul(size_of::<StreamingWinState>()),
        )?;
        let mut states: Vec<StreamingWinState> = Vec::with_capacity(self.funcs.len());
        for wf in self.funcs {
            let st = StreamingWinState::try_new(wf, !self.order_by.is_empty(), ctx);
            let st =
                st.ok_or_else(|| Error::InvalidSchema("invalid window aggregate or frame".into()))?;
            states.push(st);
        }
        self.eval_and_emit_spilled_runs(readers, &mut states, ctx, emit)
    }

    pub(super) fn eval_and_emit_spilled_runs(
        &self,
        readers: &[Arc<RunFileReader>],
        states: &mut [StreamingWinState],
        ctx: &ExecContext<'_>,
        emit: &mut impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        let blocks = || {
            readers.iter().flat_map(|reader| {
                (0..reader.block_count()).map(move |block_idx| (reader, block_idx))
            })
        };
        let needs_peer_group_buffering = self.funcs.iter().zip(states.iter()).any(|(wf, state)| {
            wf.frame.units != WindowFrameUnits::Rows
                && matches!(
                    state,
                    StreamingWinState::PrefixRange(_) | StreamingWinState::Replay(_)
                )
        });

        let mut replay = SpilledWindowRows::new(
            readers,
            needs_peer_group_buffering
                || states
                    .iter()
                    .zip(self.funcs)
                    .any(|(state, wf)| state.needs_row_access(wf.func)),
            self.funcs.iter().any(|wf| wf.frame.has_range_offset()),
            ctx,
        )?;
        if states.iter().any(StreamingWinState::needs_prepass) {
            let mut end = 0;
            for (reader, b_idx) in blocks() {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let DecodedRunBlock {
                    batch: eb,
                    reservation: _read_memory,
                    ..
                } = reader
                    .read_block_reserved(b_idx, ctx.reserve_memory("window_partition_read"))?;
                end += eb.num_rows();
                for (wf, st) in self.funcs.iter().zip(states.iter_mut()) {
                    st.prepass_batch(wf, &eb.batch, end == replay.len, ctx.params)?;
                }
            }
        }

        let mut block_start = 0usize;
        let mut peer_start = 0usize;
        let mut dense_rank = 0i64;
        let mut rank = 1i64;
        let mut previous_key: Option<Vec<u8>> = None;
        let mut previous_key_memory = ctx.reserve_memory("window_previous_peer");
        for (reader, index) in blocks() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let decoded = match reader
                .read_block_reserved(index, ctx.reserve_memory("window_partition_read"))
            {
                Err(Error::MemoryLimitExceeded { .. }) if !replay.cache.is_empty() => {
                    replay.clear_cache();
                    reader
                        .read_block_reserved(index, ctx.reserve_memory("window_partition_read"))?
                }
                result => result?,
            };
            let batch = &decoded.batch;
            let rows = batch.num_rows();
            if rows == 0 {
                continue;
            }

            let mut key_memory = ctx.reserve_memory("window_peer_keys");
            let keys = if self.order_by.is_empty() {
                None
            } else {
                Some(encode_order_keys(
                    &batch.batch,
                    self.order_by,
                    ctx.params,
                    Some(&mut key_memory),
                )?)
            };
            let same_peer = |row: usize| {
                let Some(keys) = &keys else {
                    return block_start + row > 0;
                };
                match row {
                    0 => previous_key.as_deref() == Some(keys.key_at(0)),
                    _ => keys.key_at(row - 1) == keys.key_at(row),
                }
            };
            if needs_peer_group_buffering {
                let mut start = 0;
                for row in 0..rows {
                    if same_peer(row) {
                        continue;
                    }
                    if row > start {
                        self.absorb_peer_slice(
                            states,
                            &batch.batch.slice(start, row - start),
                            ctx,
                        )?;
                    }
                    let end = block_start + row;
                    if end > peer_start {
                        self.emit_spilled_peer(
                            states,
                            &mut replay,
                            batch,
                            block_start,
                            peer_start..end,
                            dense_rank,
                            ctx,
                            emit,
                        )?;
                    }
                    dense_rank += 1;
                    peer_start = end;
                    start = row;
                }
                self.absorb_peer_slice(states, &batch.batch.slice(start, rows - start), ctx)?;
            } else {
                let mut ranks_memory = ctx.reserve_memory("window_batch_ranks");
                ranks_memory.try_grow(rows.saturating_mul(2 * size_of::<i64>()))?;
                let mut ranks = Vec::with_capacity(rows);
                let mut dense_ranks = Vec::with_capacity(rows);
                for row in 0..rows {
                    if !same_peer(row) {
                        dense_rank += 1;
                        rank = (block_start + row) as i64 + 1;
                    }
                    ranks.push(rank);
                    dense_ranks.push(dense_rank);
                }
                self.emit_spilled_window_batch(
                    states,
                    &mut replay,
                    batch,
                    block_start,
                    rank,
                    dense_rank,
                    Some((&ranks, &dense_ranks)),
                    ctx,
                    emit,
                )?;
            }
            previous_key = keys.as_ref().map(|keys| keys.key_at(rows - 1).to_vec());
            drop(keys);
            previous_key_memory.release_all();
            if let Some(key) = &previous_key {
                key_memory.resize(key.capacity())?;
                previous_key_memory.absorb(&mut key_memory);
            }
            block_start += rows;
        }
        if needs_peer_group_buffering && peer_start < block_start {
            let empty = ExecBatch::empty(Arc::clone(self.input_schema));
            self.emit_spilled_peer(
                states,
                &mut replay,
                &empty,
                block_start,
                peer_start..block_start,
                dense_rank,
                ctx,
                emit,
            )?;
        }
        Ok(())
    }

    fn absorb_peer_slice(
        &self,
        states: &mut [StreamingWinState],
        batch: &RecordBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        for (wf, state) in self.funcs.iter().zip(states) {
            if wf.func != WindowFuncKind::LastValue {
                state.absorb_peer_group(wf, batch, ctx.params)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_spilled_peer(
        &self,
        states: &mut [StreamingWinState],
        replay: &mut SpilledWindowRows<'_>,
        current: &ExecBatch,
        current_start: usize,
        peer: std::ops::Range<usize>,
        dense_rank: i64,
        ctx: &ExecContext<'_>,
        emit: &mut impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        if self.funcs.iter().zip(states.iter()).any(|(wf, state)| {
            wf.func == WindowFuncKind::LastValue
                && matches!(state, StreamingWinState::PrefixRange(_))
        }) {
            let (batch, row) = replay.batch_at(peer.end - 1, &current.batch, current_start, ctx)?;
            let last = batch.slice(row, 1);
            for (wf, state) in self.funcs.iter().zip(states.iter_mut()) {
                if wf.func == WindowFuncKind::LastValue {
                    state.absorb_peer_group(wf, &last, ctx.params)?;
                }
            }
        }
        if self
            .centers
            .as_ref()
            .is_some_and(|c| !c.contains(&peer.start))
        {
            return Ok(());
        }
        let mut ranges = std::mem::take(&mut replay.ranges);
        for wf in self.funcs.iter().filter(|wf| wf.frame.has_range_offset()) {
            let (last, cursor) = ranges
                .entry(wf.frame)
                .or_insert_with(|| (usize::MAX, range::RangeCursor::default()));
            if *last == peer.start {
                continue;
            }
            *last = peer.start;
            let order = &self.order_by[0];
            cursor.advance(wf.frame, order, peer.clone(), replay.len, |p| {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let (batch, i) = replay.batch_at(p, &current.batch, current_start, ctx)?;
                order.expr.eval(&batch.slice(i, 1), ctx.params)?.value_at(0)
            })?;
        }
        replay.ranges = ranges;
        replay.peer = peer.clone();
        let mut pos = peer.start;
        while pos < peer.end {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let decoded;
            let (batch, local) = if pos >= current_start {
                (current, pos - current_start)
            } else {
                let block = replay.blocks.partition_point(|entry| entry.end <= pos);
                decoded = replay.read_peer_block(block, ctx)?;
                let start = replay.blocks[block].end - decoded.batch.num_rows();
                (&decoded.batch, pos - start)
            };
            let len = (peer.end - pos)
                .min(batch.num_rows() - local)
                .min(ctx.target_batch_size());
            self.emit_spilled_window_batch(
                states,
                replay,
                &batch.slice(local, len),
                pos,
                peer.start as i64 + 1,
                dense_rank,
                None,
                ctx,
                emit,
            )?;
            pos += len;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_spilled_window_batch(
        &self,
        states: &mut [StreamingWinState],
        replay: &mut SpilledWindowRows<'_>,
        batch: &ExecBatch,
        pos: usize,
        rank: i64,
        dense_rank: i64,
        row_ranks: Option<(&[i64], &[i64])>,
        ctx: &ExecContext<'_>,
        emit: &mut impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        let n = batch.num_rows();
        let mut memory = ctx.reserve_memory("window_output_columns");
        let mut columns = batch.batch.columns().to_vec();
        columns.reserve(self.funcs.len());
        for (wf, state) in self.funcs.iter().zip(states) {
            let array = state.emit_batch(
                wf,
                &batch.batch,
                pos,
                rank,
                dense_rank,
                row_ranks,
                replay,
                ctx,
                &mut memory,
            )?;
            columns.push(array);
        }
        let out = if self.output_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(self.output_schema), n)?
        } else {
            RecordBatch::try_new(Arc::clone(self.output_schema), columns)?
        };
        let output = ExecBatch::from_derived(out, batch.weights.clone(), &[batch], Some(memory));
        emit(output)
    }
}

#[derive(Debug, Clone)]
pub(super) enum StreamAggAcc {
    CountStar(i64),
    Count(i64),
    SumI64 {
        sum: i128,
        seen: i64,
    },
    SumU64 {
        sum: i128,
        seen: i64,
    },
    SumF64 {
        sum: RetractableFloatSum,
        seen: i64,
    },
    Avg {
        int_sum: i128,
        float_sum: RetractableFloatSum,
        count: i64,
    },
    Min(Option<Value>),
    Max(Option<Value>),
    FirstValue {
        val: Option<Value>,
        seen: bool,
    },
    LastValue(Option<Value>),
}

impl StreamAggAcc {
    pub(super) fn new(kind: WindowFuncKind, output_type: DataType) -> Option<Self> {
        Some(match kind {
            WindowFuncKind::CountStar => Self::CountStar(0),
            WindowFuncKind::Count => Self::Count(0),
            WindowFuncKind::Sum => match output_type {
                DataType::Int32 | DataType::Int64 => Self::SumI64 { sum: 0, seen: 0 },
                DataType::UInt64 => Self::SumU64 { sum: 0, seen: 0 },
                DataType::Float32 | DataType::Float64 => Self::SumF64 {
                    sum: RetractableFloatSum::default(),
                    seen: 0,
                },
                _ => return None,
            },
            WindowFuncKind::Avg => Self::Avg {
                int_sum: 0,
                float_sum: RetractableFloatSum::default(),
                count: 0,
            },
            WindowFuncKind::Min => Self::Min(None),
            WindowFuncKind::Max => Self::Max(None),
            WindowFuncKind::FirstValue => Self::FirstValue {
                val: None,
                seen: false,
            },
            WindowFuncKind::LastValue => Self::LastValue(None),
            _ => return None,
        })
    }

    pub(super) fn payload_bytes(&self) -> usize {
        match self {
            Self::Min(Some(v))
            | Self::Max(Some(v))
            | Self::FirstValue { val: Some(v), .. }
            | Self::LastValue(Some(v)) => value_payload_bytes(v),
            _ => 0,
        }
    }

    pub(super) fn update(&mut self, v: Value, output_type: DataType) -> Result<()> {
        self.apply(v, output_type, 1)
    }

    pub(super) fn apply(&mut self, v: Value, output_type: DataType, sign: i64) -> Result<()> {
        match self {
            Self::CountStar(c) => *c += sign,
            Self::Count(c) => {
                if !matches!(v, Value::Null) {
                    *c += sign;
                }
            }
            Self::SumI64 { sum, seen } => {
                if !matches!(v, Value::Null) {
                    let Value::Int64(x) = coerce_implicitly(v, DataType::Int64)? else {
                        unreachable!()
                    };
                    *sum = sum
                        .checked_add(i128::from(x) * i128::from(sign))
                        .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    *seen += sign;
                }
            }
            Self::SumU64 { sum, seen } => {
                if !matches!(v, Value::Null) {
                    let Value::UInt64(x) = coerce_implicitly(v, DataType::UInt64)? else {
                        unreachable!()
                    };
                    *sum = sum
                        .checked_add(i128::from(x) * i128::from(sign))
                        .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                    *seen += sign;
                }
            }
            Self::SumF64 { sum, seen } => {
                if !matches!(v, Value::Null) {
                    let Value::Float64(x) = coerce_value(v, DataType::Float64)? else {
                        unreachable!()
                    };
                    sum.add_weighted(x, i128::from(sign))?;
                    *seen += sign;
                }
            }
            Self::Avg {
                int_sum,
                float_sum,
                count,
            } => match v {
                Value::Null => {}
                Value::Int32(x) => {
                    *int_sum += i128::from(x) * i128::from(sign);
                    *count += sign;
                }
                Value::Int64(x) => {
                    *int_sum += i128::from(x) * i128::from(sign);
                    *count += sign;
                }
                Value::UInt64(x) => {
                    *int_sum += i128::from(x) * i128::from(sign);
                    *count += sign;
                }
                other => {
                    let Value::Float64(x) = coerce_value(other, DataType::Float64)? else {
                        unreachable!()
                    };
                    float_sum.add_weighted(x, i128::from(sign))?;
                    *count += sign;
                }
            },
            Self::Min(cur) => {
                if !matches!(v, Value::Null) {
                    let v = coerce_implicitly(v, output_type)?;
                    if cur
                        .as_ref()
                        .is_none_or(|c| OrdValue(v.clone()) < OrdValue(c.clone()))
                    {
                        *cur = Some(v);
                    }
                }
            }
            Self::Max(cur) => {
                if !matches!(v, Value::Null) {
                    let v = coerce_implicitly(v, output_type)?;
                    if cur
                        .as_ref()
                        .is_none_or(|c| OrdValue(v.clone()) > OrdValue(c.clone()))
                    {
                        *cur = Some(v);
                    }
                }
            }
            Self::FirstValue { val, seen } => {
                if !*seen {
                    *val = Some(coerce_implicitly(v, output_type)?);
                    *seen = true;
                }
            }
            Self::LastValue(cur) => {
                *cur = Some(coerce_implicitly(v, output_type)?);
            }
        }
        Ok(())
    }

    pub(super) fn current_value(&self) -> Result<Value> {
        Ok(match self {
            Self::CountStar(c) | Self::Count(c) => Value::Int64(*c),
            Self::SumI64 { sum, seen } => {
                if *seen > 0 {
                    Value::Int64(
                        i64::try_from(*sum)
                            .map_err(|_| Error::SqlExec("SUM(INT64) overflow".into()))?,
                    )
                } else {
                    Value::Null
                }
            }
            Self::SumU64 { sum, seen } => {
                if *seen > 0 {
                    Value::UInt64(
                        u64::try_from(*sum)
                            .map_err(|_| Error::SqlExec("SUM(UINT64) overflow".into()))?,
                    )
                } else {
                    Value::Null
                }
            }
            Self::SumF64 { sum, seen } => {
                if *seen > 0 {
                    Value::Float64(sum.finalize())
                } else {
                    Value::Null
                }
            }
            Self::Avg {
                int_sum,
                float_sum,
                count,
            } => {
                if *count == 0 {
                    Value::Null
                } else {
                    Value::Float64((*int_sum as f64 + float_sum.finalize()) / (*count as f64))
                }
            }
            Self::Min(v) | Self::Max(v) | Self::LastValue(v) => v.clone().unwrap_or(Value::Null),
            Self::FirstValue { val, .. } => val.clone().unwrap_or(Value::Null),
        })
    }
}

pub(super) struct WindowReplayBlock<'a> {
    reader: &'a RunFileReader,
    block_idx: usize,
    pub(super) end: usize,
}

/// Positional access to spill rows. Sequential targets, including fixed offsets, reuse a
/// decoded block across rows and across runs. Unused rows between the output and the target
/// do not have to remain resident.
pub(super) struct SpilledWindowRows<'a> {
    pub(super) ranges: std::collections::HashMap<WindowFrameSpec, (usize, range::RangeCursor)>,
    pub(super) peer: std::ops::Range<usize>,
    pub(super) len: usize,
    pub(super) blocks: Vec<WindowReplayBlock<'a>>,
    // Independently advancing low/high endpoints and entering/leaving rows
    // can occupy different blocks. Keep their charged heads across peers.
    cache: Vec<(usize, DecodedRunBlock)>,
    _memory: MemoryReservation,
}

impl<'a> SpilledWindowRows<'a> {
    fn new(
        readers: &'a [Arc<RunFileReader>],
        indexed: bool,
        rolling: bool,
        ctx: &ExecContext<'_>,
    ) -> Result<Self> {
        let len = readers
            .iter()
            .try_fold(0usize, |total, reader| {
                total.checked_add(usize::try_from(reader.row_count()).ok()?)
            })
            .ok_or_else(|| Error::SqlExec("window partition row count overflow".into()))?;
        let mut memory = ctx.reserve_memory("window_replay_index");
        let mut blocks = Vec::new();
        if indexed {
            let count: usize = readers.iter().map(|r| r.block_count()).sum();
            memory.try_grow(count.saturating_mul(size_of::<WindowReplayBlock<'_>>()))?;
            blocks.reserve_exact(count);
            let mut end = 0;
            for reader in readers {
                for block_idx in 0..reader.block_count() {
                    end += reader.block_row_count(block_idx)?.unwrap_or_default() as usize;
                    blocks.push(WindowReplayBlock {
                        reader,
                        block_idx,
                        end,
                    });
                }
            }
        }
        let heads = if !indexed {
            0
        } else if rolling {
            4
        } else {
            1
        };
        memory.try_grow(heads * size_of::<(usize, DecodedRunBlock)>())?;
        Ok(Self {
            len,
            ranges: Default::default(),
            peer: 0..len,
            blocks,
            cache: Vec::with_capacity(heads),
            _memory: memory,
        })
    }

    fn clear_cache(&mut self) {
        self.cache.clear();
    }

    fn read_peer_block(&mut self, block: usize, ctx: &ExecContext<'_>) -> Result<DecodedRunBlock> {
        let entry = &self.blocks[block];
        let reader = entry.reader;
        let index = entry.block_idx;
        let read = || reader.read_block_reserved(index, ctx.reserve_memory("window_peer_replay"));
        match read() {
            Err(Error::MemoryLimitExceeded { .. }) if !self.cache.is_empty() => {
                self.clear_cache();
                read()
            }
            result => result,
        }
    }

    fn batch_at<'b>(
        &'b mut self,
        pos: usize,
        current: &'b RecordBatch,
        current_start: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<(&'b RecordBatch, usize)> {
        if let Some(local) = pos.checked_sub(current_start)
            && local < current.num_rows()
        {
            return Ok((current, local));
        }
        self.block_at(pos, ctx)
    }

    pub(super) fn block_at(
        &mut self,
        pos: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<(&RecordBatch, usize)> {
        let block = self.blocks.partition_point(|entry| entry.end <= pos);
        if let Some(slot) = self.cache.iter().position(|(idx, _)| *idx == block) {
            self.cache[slot..].rotate_left(1);
        } else {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if self.cache.len() == self.cache.capacity() {
                self.cache.remove(0);
            }
            let entry = &self.blocks[block];
            let read = || {
                entry
                    .reader
                    .read_block_reserved(entry.block_idx, ctx.reserve_memory("window_frame_read"))
            };
            let decoded = loop {
                match read() {
                    Err(Error::MemoryLimitExceeded { .. }) if !self.cache.is_empty() => {
                        self.cache.remove(0);
                    }
                    result => break result?,
                }
            };
            // Leave room for peer and output assembly on a tight budget.
            if self._memory.available_bytes() < self._memory.limit_bytes() / 4 {
                self.cache.clear();
            }
            self.cache.push((block, decoded));
        }
        let batch = &self.cache.last().unwrap().1.batch.batch;
        Ok((batch, pos - (self.blocks[block].end - batch.num_rows())))
    }
}

pub(super) fn value_payload_bytes(value: &Value) -> usize {
    match value {
        Value::VarChar(s) => s.capacity(),
        Value::VarBytes(b) => b.capacity(),
        _ => 0,
    }
}

/// The active interval of a bounded ROWS aggregate. Values enter in partition order and
/// leave as the lower bound advances. Keeping the original order preserves floating-point
/// reduction semantics, including frames that cancel large positive and negative inputs.
pub(super) struct SlidingWindowRows {
    start: usize,
    values: VecDeque<Value>,
    memory: MemoryReservation,
}

impl SlidingWindowRows {
    fn new(ctx: &ExecContext<'_>) -> Self {
        Self {
            start: 0,
            values: VecDeque::new(),
            memory: ctx.reserve_memory("window_active_frame"),
        }
    }

    fn discard_before(&mut self, lo: usize) {
        let expired = (lo - self.start).min(self.values.len());
        for value in self.values.drain(..expired) {
            let bytes = value_payload_bytes(&value);
            drop(value);
            self.memory.shrink(bytes);
        }
        self.start = lo;
    }

    fn push(&mut self, value: Value) -> Result<()> {
        let payload = value_payload_bytes(&value);
        let capacity = self.values.capacity();
        if self.values.len() == capacity {
            let extra = capacity.max(1);
            let charged = extra
                .saturating_mul(size_of::<Value>())
                .saturating_add(payload);
            let extra = if self.memory.try_grow(charged).is_ok() {
                extra
            } else {
                self.memory
                    .try_grow(size_of::<Value>().saturating_add(payload))?;
                1
            };
            self.values.reserve_exact(extra);
        } else {
            self.memory.try_grow(payload)?;
        }
        self.values.push_back(value);
        Ok(())
    }

    fn aggregate(
        &mut self,
        wf: &VecWindowFunc,
        current: &RecordBatch,
        current_start: usize,
        (lo, hi): (usize, usize),
        replay: &mut SpilledWindowRows<'_>,
        ctx: &ExecContext<'_>,
    ) -> Result<Value> {
        self.discard_before(lo);
        let mut next = self.start + self.values.len();
        while next <= hi {
            let (batch, local) = replay.batch_at(next, current, current_start, ctx)?;
            let len = (hi - next + 1).min(batch.num_rows() - local);
            let batch = batch.slice(local, len);
            let args = eval_window_aggregate_arg(wf, &batch, ctx.params)?;
            for i in 0..len {
                self.push(args.value_at(i)?)?;
            }
            next += len;
        }
        let mut acc = StreamAggAcc::new(wf.func, wf.output_type).unwrap();
        for value in &self.values {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            acc.update(value.clone(), wf.output_type)?;
        }
        acc.current_value()
    }
}

#[derive(Clone, Copy)]
enum OffsetTarget {
    Null,
    Default,
    Row(usize),
}

/// Evaluate each contiguous target slice once. A fixed lag or lead ordinarily requires
/// only a few slices per output block, even when the target is in a different spill run.
fn emit_spilled_offset(
    wf: &VecWindowFunc,
    batch: &RecordBatch,
    start: usize,
    replay: &mut SpilledWindowRows<'_>,
    ctx: &ExecContext<'_>,
    output: &mut MemoryReservation,
) -> Result<ArrayRef> {
    let n = batch.num_rows();
    let mut memory = ctx.reserve_memory("window_offset_targets");
    memory.try_grow(n.saturating_mul(size_of::<OffsetTarget>() + size_of::<Value>()))?;
    let offsets = wf
        .args
        .get(1)
        .map(|expr| expr.eval(batch, ctx.params))
        .transpose()?;
    let is_lag = wf.func == WindowFuncKind::Lag;
    let mut targets = Vec::with_capacity(n);
    for i in 0..n {
        let offset = match &offsets {
            Some(values) => window_offset(values.value_at(i)?)?,
            None => Some(1),
        };
        let target = match offset {
            Some(offset) => offset_target(is_lag, start + i, offset, replay.len)
                .map_or(OffsetTarget::Default, OffsetTarget::Row),
            None => OffsetTarget::Null,
        };
        targets.push(target);
    }

    let mut values = Vec::with_capacity(n);
    for group in targets.chunk_by(|lhs, rhs| match (*lhs, *rhs) {
        (OffsetTarget::Null, OffsetTarget::Null)
        | (OffsetTarget::Default, OffsetTarget::Default) => true,
        (OffsetTarget::Row(left), OffsetTarget::Row(right)) => left.checked_add(1) == Some(right),
        _ => false,
    }) {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        match group[0] {
            OffsetTarget::Default if wf.args.len() == 3 => {
                let source = batch.slice(values.len(), group.len());
                let arr = wf.args[2].eval_array(&source, ctx.params, wf.output_type)?;
                append_window_values(&arr, &mut values, &mut memory)?;
            }
            OffsetTarget::Row(mut pos) => {
                let mut remaining = group.len();
                while remaining > 0 {
                    let (source, local) = replay.batch_at(pos, batch, start, ctx)?;
                    let count = if pos < start {
                        (start - pos).min(remaining)
                    } else {
                        remaining
                    };
                    let len = count.min(source.num_rows() - local);
                    let source = source.slice(local, len);
                    let arr = wf.args[0].eval_array(&source, ctx.params, wf.output_type)?;
                    append_window_values(&arr, &mut values, &mut memory)?;
                    remaining -= len;
                    pos += len;
                }
            }
            OffsetTarget::Null | OffsetTarget::Default => {
                values.resize(values.len() + group.len(), Value::Null);
            }
        }
    }
    window_values_to_array(&values, wf.output_type, output)
}

fn append_window_values(
    arr: &ArrayRef,
    values: &mut Vec<Value>,
    memory: &mut MemoryReservation,
) -> Result<()> {
    let reader = ColumnReader::from_array(arr.as_ref())?;
    for i in 0..arr.len() {
        let value = reader.get(i);
        memory.try_grow(value_payload_bytes(&value))?;
        values.push(value);
    }
    Ok(())
}

fn emit_bounded_rows(
    wf: &VecWindowFunc,
    batch: &RecordBatch,
    start: usize,
    sliding: &mut Option<SlidingWindowRows>,
    replay: &mut SpilledWindowRows<'_>,
    ctx: &ExecContext<'_>,
    output: &mut MemoryReservation,
) -> Result<ArrayRef> {
    let n = batch.num_rows();
    let mut memory = ctx.reserve_memory("window_frame_output");
    memory.try_grow(n.saturating_mul(size_of::<Value>()))?;
    let mut values = Vec::with_capacity(n);
    for pos in start..start + n {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let value = if let Some((lo, hi)) = resolve_frame_bounds(wf.frame, pos, replay.len, 0, 0) {
            match wf.func {
                WindowFuncKind::CountStar => Value::Int64((hi - lo + 1) as i64),
                WindowFuncKind::FirstValue | WindowFuncKind::LastValue => {
                    let target = if wf.func == WindowFuncKind::FirstValue {
                        lo
                    } else {
                        hi
                    };
                    let (source, local) = replay.batch_at(target, batch, start, ctx)?;
                    eval_window_row(wf, source, local, ctx.params)?
                }
                _ => {
                    sliding
                        .as_mut()
                        .unwrap()
                        .aggregate(wf, batch, start, (lo, hi), replay, ctx)?
                }
            }
        } else if matches!(wf.func, WindowFuncKind::CountStar | WindowFuncKind::Count) {
            Value::Int64(0)
        } else {
            Value::Null
        };
        memory.try_grow(value_payload_bytes(&value))?;
        values.push(value);
    }
    if start + n == replay.len {
        *sliding = None;
    }
    window_values_to_array(&values, wf.output_type, output)
}

pub(super) fn window_values_to_array(
    values: &[Value],
    output_type: DataType,
    memory: &mut MemoryReservation,
) -> Result<ArrayRef> {
    let payload = values.iter().fold(0usize, |total, value| {
        total.saturating_add(value_payload_bytes(value))
    });
    memory.try_grow(window_view_output_bound(payload))?;
    values_slice_to_array(values, output_type)
}

fn window_view_output_bound(payload: usize) -> usize {
    if payload == 0 {
        0
    } else {
        payload.saturating_mul(2).saturating_add(4096)
    }
}

pub(super) fn eval_window_row(
    wf: &VecWindowFunc,
    batch: &RecordBatch,
    row: usize,
    params: &[Value],
) -> Result<Value> {
    if let VecExpr::Column { index, .. } = &wf.args[0]
        && let Some(column) = batch.columns().get(*index)
        && *column.data_type() == wf.output_type.to_arrow_type()
    {
        return Ok(ColumnReader::from_array(column.as_ref())?.get(row));
    }
    let arr = wf.args[0].eval_array(&batch.slice(row, 1), params, wf.output_type)?;
    Ok(ColumnReader::from_array(arr.as_ref())?.get(0))
}

pub(super) fn eval_window_aggregate_arg(
    wf: &VecWindowFunc,
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    if matches!(wf.func, WindowFuncKind::Count | WindowFuncKind::Avg) {
        wf.args[0].eval(batch, params)
    } else {
        Ok(ColumnarValue::Array(wf.args[0].eval_array(
            batch,
            params,
            wf.output_type,
        )?))
    }
}

pub(super) enum StreamingWinState {
    RowNumber,
    Rank,
    DenseRank,
    /// `UNBOUNDED PRECEDING .. CURRENT ROW` (ROWS mode, updates per row).
    PrefixRows(StreamAggAcc),
    /// `UNBOUNDED PRECEDING .. CURRENT ROW` (RANGE mode, updates once per peer group).
    PrefixRange(StreamAggAcc),
    /// `UNBOUNDED PRECEDING .. UNBOUNDED FOLLOWING` (2-pass whole-partition reduction).
    WholePartition(StreamAggAcc),
    Offset,
    BoundedRows(Option<SlidingWindowRows>),
    Replay(ReplayFrame),
}

impl StreamingWinState {
    pub(super) fn whole_partition(wf: &VecWindowFunc, has_order_by: bool) -> Option<Self> {
        let whole_frame = wf.frame.start == WindowFrameBoundSpec::UnboundedPreceding
            && (wf.frame.end == WindowFrameBoundSpec::UnboundedFollowing
                || (!has_order_by
                    && wf.frame.units == WindowFrameUnits::Range
                    && wf.frame.end == WindowFrameBoundSpec::CurrentRow));
        if whole_frame {
            StreamAggAcc::new(wf.func, wf.output_type).map(Self::WholePartition)
        } else {
            None
        }
    }

    fn try_new(wf: &VecWindowFunc, has_order_by: bool, ctx: &ExecContext<'_>) -> Option<Self> {
        match wf.func {
            WindowFuncKind::RowNumber => return Some(Self::RowNumber),
            WindowFuncKind::Rank => return Some(Self::Rank),
            WindowFuncKind::DenseRank => return Some(Self::DenseRank),
            WindowFuncKind::Lag | WindowFuncKind::Lead => return Some(Self::Offset),
            // The target row depends on the frame of each row. The accumulator is unused.
            WindowFuncKind::NthValue => {
                let acc = StreamAggAcc::CountStar(0);
                return Some(Self::Replay(ReplayFrame::new(acc, ctx)));
            }
            _ => {}
        }

        if let Some(state) = Self::whole_partition(wf, has_order_by) {
            return Some(state);
        }
        let acc = StreamAggAcc::new(wf.func, wf.output_type)?;
        use WindowFrameBoundSpec::{CurrentRow, Following, Preceding, UnboundedPreceding};
        match (wf.frame.units, wf.frame.start, wf.frame.end) {
            (WindowFrameUnits::Rows, UnboundedPreceding, CurrentRow) => Some(Self::PrefixRows(acc)),
            (WindowFrameUnits::Range, UnboundedPreceding, CurrentRow) => {
                if wf.func == WindowFuncKind::FirstValue {
                    // The first row is the same for every prefix, regardless of peer boundaries.
                    Some(Self::PrefixRows(acc))
                } else {
                    Some(Self::PrefixRange(acc))
                }
            }
            (
                WindowFrameUnits::Rows,
                Preceding(_) | Following(_) | CurrentRow,
                Preceding(_) | Following(_) | CurrentRow,
            ) => {
                let needs_values = !matches!(
                    wf.func,
                    WindowFuncKind::CountStar
                        | WindowFuncKind::FirstValue
                        | WindowFuncKind::LastValue
                );
                Some(Self::BoundedRows(
                    needs_values.then(|| SlidingWindowRows::new(ctx)),
                ))
            }
            _ => Some(Self::Replay(ReplayFrame::new(acc, ctx))),
        }
    }

    fn needs_row_access(&self, func: WindowFuncKind) -> bool {
        matches!(self, Self::Offset | Self::Replay(_))
            || (matches!(self, Self::BoundedRows(_)) && func != WindowFuncKind::CountStar)
    }

    fn needs_prepass(&self) -> bool {
        matches!(self, Self::WholePartition(_))
    }

    fn prepass_batch(
        &mut self,
        wf: &VecWindowFunc,
        batch: &RecordBatch,
        last_batch: bool,
        params: &[Value],
    ) -> Result<()> {
        let Self::WholePartition(acc) = self else {
            return Ok(());
        };
        if batch.num_rows() == 0 {
            return Ok(());
        }
        match acc {
            StreamAggAcc::FirstValue { seen, .. } => {
                if !*seen {
                    acc.update(eval_window_row(wf, batch, 0, params)?, wf.output_type)?;
                }
                Ok(())
            }
            StreamAggAcc::LastValue(_) => {
                if last_batch {
                    acc.update(
                        eval_window_row(wf, batch, batch.num_rows() - 1, params)?,
                        wf.output_type,
                    )?;
                }
                Ok(())
            }
            _ => Self::reduce_batch(acc, wf, batch, params),
        }
    }

    fn absorb_peer_group(
        &mut self,
        wf: &VecWindowFunc,
        batch: &RecordBatch,
        params: &[Value],
    ) -> Result<()> {
        let Self::PrefixRange(acc) = self else {
            return Ok(());
        };
        if wf.func == WindowFuncKind::LastValue {
            let value = eval_window_row(wf, batch, batch.num_rows() - 1, params)?;
            return acc.update(value, wf.output_type);
        }
        Self::reduce_batch(acc, wf, batch, params)
    }

    fn reduce_batch(
        acc: &mut StreamAggAcc,
        wf: &VecWindowFunc,
        batch: &RecordBatch,
        params: &[Value],
    ) -> Result<()> {
        let n = batch.num_rows();
        if wf.func == WindowFuncKind::CountStar {
            for _ in 0..n {
                acc.update(Value::Int64(1), wf.output_type)?;
            }
            return Ok(());
        }
        let cv = eval_window_aggregate_arg(wf, batch, params)?;
        for i in 0..n {
            acc.update(cv.value_at(i)?, wf.output_type)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_batch(
        &mut self,
        wf: &VecWindowFunc,
        batch: &RecordBatch,
        global_pos: usize,
        group_rank: i64,
        group_drank: i64,
        per_row_ranks: Option<(&[i64], &[i64])>,
        replay: &mut SpilledWindowRows<'_>,
        ctx: &ExecContext<'_>,
        output_memory: &mut MemoryReservation,
    ) -> Result<ArrayRef> {
        let n = batch.num_rows();
        let before = output_memory.reserved();
        output_memory.try_grow(n.saturating_mul(24).saturating_add(384))?;
        let result: Result<ArrayRef> = match self {
            Self::RowNumber => {
                let vals: Vec<i64> = (0..n).map(|i| (global_pos + i) as i64 + 1).collect();
                Ok(Arc::new(Int64Array::from(vals)))
            }
            Self::Rank => {
                let vals = match per_row_ranks {
                    Some((r, _)) => r.to_vec(),
                    None => vec![group_rank; n],
                };
                Ok(Arc::new(Int64Array::from(vals)))
            }
            Self::DenseRank => {
                let vals = match per_row_ranks {
                    Some((_, dr)) => dr.to_vec(),
                    None => vec![group_drank; n],
                };
                Ok(Arc::new(Int64Array::from(vals)))
            }
            Self::WholePartition(acc) | Self::PrefixRange(acc) => {
                let v = acc.current_value()?;
                output_memory.try_grow(window_view_output_bound(
                    n.saturating_add(1).saturating_mul(value_payload_bytes(&v)),
                ))?;
                value_to_array(&v, wf.output_type, n)
            }
            Self::PrefixRows(acc) => {
                if let StreamAggAcc::FirstValue { seen, .. } = acc {
                    if !*seen {
                        acc.update(eval_window_row(wf, batch, 0, ctx.params)?, wf.output_type)?;
                    }
                    let value = acc.current_value()?;
                    output_memory.try_grow(window_view_output_bound(
                        n.saturating_add(1)
                            .saturating_mul(value_payload_bytes(&value)),
                    ))?;
                    value_to_array(&value, wf.output_type, n)
                } else if wf.func == WindowFuncKind::LastValue {
                    wf.args[0].eval_array(batch, ctx.params, wf.output_type)
                } else {
                    let mut values_memory = ctx.reserve_memory("window_prefix_values");
                    values_memory.try_grow(n.saturating_mul(size_of::<Value>()))?;
                    let cv_opt = if wf.func == WindowFuncKind::CountStar {
                        None
                    } else {
                        let cv = eval_window_aggregate_arg(wf, batch, ctx.params)?;
                        values_memory.try_grow(crate::exec::pipeline::sort::owned_column_bytes(
                            &cv, batch,
                        ))?;
                        Some(cv)
                    };
                    let mut vals = Vec::with_capacity(n);
                    for i in 0..n {
                        let v = match &cv_opt {
                            Some(cv) => cv.value_at(i)?,
                            None => Value::Int64(1),
                        };
                        acc.update(v, wf.output_type)?;
                        let value = acc.current_value()?;
                        values_memory.try_grow(value_payload_bytes(&value))?;
                        vals.push(value);
                    }
                    window_values_to_array(&vals, wf.output_type, output_memory)
                }
            }
            Self::Replay(frame) => frame.emit(wf, batch, global_pos, replay, ctx, output_memory),
            Self::Offset => emit_spilled_offset(wf, batch, global_pos, replay, ctx, output_memory),
            Self::BoundedRows(sliding) => {
                emit_bounded_rows(wf, batch, global_pos, sliding, replay, ctx, output_memory)
            }
        };
        let result = result?;
        output_memory.resize(before.saturating_add(result.get_array_memory_size()))?;
        Ok(result)
    }
}

fn values_slice_to_array(vals: &[Value], dt: DataType) -> Result<ArrayRef> {
    let n = vals.len();
    Ok(match dt {
        DataType::Bool => Arc::new(BooleanArray::from(
            vals.iter()
                .map(|v| match v {
                    Value::Bool(b) => Some(*b),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        DataType::Int32 => Arc::new(Int32Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::Int32(x) => Some(*x),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        DataType::Int64 => Arc::new(Int64Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::Int64(x) => Some(*x),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        DataType::UInt64 => Arc::new(UInt64Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::UInt64(x) => Some(*x),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        DataType::Float32 => Arc::new(Float32Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::Float32(x) => Some(*x),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        DataType::Float64 => Arc::new(Float64Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::Float64(x) => Some(*x),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        DataType::Timestamp => Arc::new(TimestampMicrosecondArray::from(
            vals.iter()
                .map(|v| match v {
                    Value::Timestamp(x) => Some(*x),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        DataType::VarChar => {
            let mut b = StringViewBuilder::with_capacity(n);
            for v in vals {
                match v {
                    Value::VarChar(s) => b.append_value(s),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        DataType::VarBytes => {
            let mut b = BinaryViewBuilder::with_capacity(n);
            for v in vals {
                match v {
                    Value::VarBytes(bs) => b.append_value(bs),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        dt @ DataType::List { .. } => crate::exec::batch::values_to_arrow_array(vals, dt)?,
    })
}
