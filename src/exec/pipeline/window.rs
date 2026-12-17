//! Vectorized `WindowSink` sorting by `(PARTITION BY, ORDER BY)` and evaluating window
//! functions column-at-a-time (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`,
//! `FIRST_VALUE`, `LAST_VALUE`, `COUNT(*)`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) with
//! O(N) prefix fast paths for `UNBOUNDED PRECEDING` frames.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
    new_null_array,
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType as ArrowDataType, SchemaRef};
use arrow_select::take;

use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, PrepareStage, StagedBatch, value_to_array, zero_col_record_batch,
};
use crate::exec::pipeline::agg::encode_columnar_sort_key;
use crate::exec::pipeline::join::checked_row_count_u32;
use crate::exec::pipeline::sort::{
    SortKeySpec, SortLocal, SortRunKeys, SortShared, SpillGate, SpillKeyFamilies,
    compare_sort_values, concat_staged_batches, encode_order_keys, encode_partition_keys,
    staged_total_bytes, try_sort_by,
};
use crate::exec::pipeline::spool::{SequentialSpillRuns, SpoolBuffer};
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::spill::run_file::DecodedRunBlock;
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, MergeCursor, MergeMode, MergeRunSource, RunFileReader,
    exec_batch_memory_bytes, reduce_sorted_runs,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::sql::binder::{WindowFrameBoundSpec, WindowFrameSpec, WindowFrameUnits, WindowFuncKind};
use crate::sql::types::{ColumnReader, coerce_value};
use crate::types::{DataType, OrdValue, Value};

/// Compiled vectorized window function specification.
#[derive(Debug, Clone)]
pub struct VecWindowFunc {
    pub func: WindowFuncKind,
    pub args: Vec<VecExpr>,
    pub frame: WindowFrameSpec,
    pub output_type: DataType,
}

pub type WindowLocal = SortLocal;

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
    shared: Mutex<SortShared>,
    output: Arc<SpoolBuffer>,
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
            partition_by: &self.partition_by,
            order_by: &self.order_by,
            order_families: &self.order_families,
        }
    }

    fn validate_config(&self) -> Result<()> {
        validate_window_funcs(&self.input_schema, &self.output_schema, &self.funcs)
    }

    fn evaluator(&self) -> WindowPartitionEvaluator<'_> {
        WindowPartitionEvaluator {
            input_schema: &self.input_schema,
            output_schema: &self.output_schema,
            order_by: &self.order_by,
            funcs: &self.funcs,
        }
    }
}

/// Validate window function specs, arities, frame bounds, and output types (shared by OLAP
/// `WindowSink` and DBSP `SpineWindowOp`).
pub(crate) fn validate_window_funcs(
    input_schema: &SchemaRef,
    output_schema: &SchemaRef,
    funcs: &[VecWindowFunc],
) -> Result<()> {
    let expected_fields = input_schema.fields().len() + funcs.len();
    if output_schema.fields().len() != expected_fields {
        return Err(Error::InvalidSchema(format!(
            "WindowSink output_schema has {} fields, expected {} ({} input + {} funcs)",
            output_schema.fields().len(),
            expected_fields,
            input_schema.fields().len(),
            funcs.len()
        )));
    }
    for (idx, wf) in funcs.iter().enumerate() {
        if wf.frame.units == WindowFrameUnits::Range
            && (matches!(
                wf.frame.start,
                WindowFrameBoundSpec::Preceding(_) | WindowFrameBoundSpec::Following(_)
            ) || matches!(
                wf.frame.end,
                WindowFrameBoundSpec::Preceding(_) | WindowFrameBoundSpec::Following(_)
            ))
        {
            return Err(Error::Unsupported(format!(
                "WindowSink function {idx} ({:?}): RANGE frame numeric PRECEDING/FOLLOWING bounds are not supported",
                wf.func
            )));
        }
        let valid_arity = match wf.func {
            WindowFuncKind::RowNumber
            | WindowFuncKind::Rank
            | WindowFuncKind::DenseRank
            | WindowFuncKind::CountStar => wf.args.is_empty(),
            WindowFuncKind::Lag | WindowFuncKind::Lead => (1..=3).contains(&wf.args.len()),
            WindowFuncKind::FirstValue
            | WindowFuncKind::LastValue
            | WindowFuncKind::Count
            | WindowFuncKind::Sum
            | WindowFuncKind::Avg
            | WindowFuncKind::Min
            | WindowFuncKind::Max => wf.args.len() == 1,
        };
        if !valid_arity {
            return Err(Error::InvalidSchema(format!(
                "WindowSink function {idx} ({:?}) has invalid argument count {}",
                wf.func,
                wf.args.len()
            )));
        }
        let valid_output_type = match wf.func {
            WindowFuncKind::RowNumber
            | WindowFuncKind::Rank
            | WindowFuncKind::DenseRank
            | WindowFuncKind::CountStar
            | WindowFuncKind::Count => wf.output_type == DataType::Int64,
            WindowFuncKind::Sum => matches!(
                wf.output_type,
                DataType::Int64 | DataType::UInt64 | DataType::Float64
            ),
            WindowFuncKind::Avg => wf.output_type == DataType::Float64,
            WindowFuncKind::Lag
            | WindowFuncKind::Lead
            | WindowFuncKind::FirstValue
            | WindowFuncKind::LastValue
            | WindowFuncKind::Min
            | WindowFuncKind::Max => true,
        };
        if !valid_output_type {
            return Err(Error::InvalidSchema(format!(
                "WindowSink function {idx} ({:?}) has unsupported output_type {:?}",
                wf.func, wf.output_type
            )));
        }
    }
    Ok(())
}

/// Shared single-partition window evaluator used by both OLAP `WindowSink` and DBSP
/// `SpineWindowOp`.
pub(crate) struct WindowPartitionEvaluator<'a> {
    pub input_schema: &'a SchemaRef,
    pub output_schema: &'a SchemaRef,
    pub order_by: &'a [SortKeySpec],
    pub funcs: &'a [VecWindowFunc],
}

impl WindowPartitionEvaluator<'_> {
    fn prepare_ram_window_staged(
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
    fn prepare_ram_window(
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
            let result =
                partition_and_sort(&input, partition_by, self.order_by, ctx.params, Some(ctx))?;
            drop(input);
            memory.resize(exec_batch_memory_bytes(&result.0))?;
            result
        };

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
                let max_payload = (0..n)
                    .map(|row| {
                        crate::exec::spill::run_file::spill_gather_row_bytes(&sorted.batch, row)
                    })
                    .chain(ctx.params.iter().map(value_payload_bytes))
                    .max()
                    .unwrap_or_default();
                bytes =
                    bytes.saturating_add(window_view_output_bound(n.saturating_mul(max_payload)));
            }
            workspace.try_grow(bytes)?;
            let column = eval_window_column(
                wf,
                &sorted.batch,
                &partitions,
                &peer_start,
                &peer_end,
                &dense_ranks,
                ctx.params,
            )?;
            workspace.resize(super::sort::owned_column_bytes(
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

    fn emit_ram_window(
        &self,
        batch: ExecBatch,
        mut memory: MemoryReservation,
        ctx: &ExecContext<'_>,
        emit: &mut impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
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
    fn eval_and_emit_spilled_partition(
        &self,
        readers: &[Arc<RunFileReader>],
        ctx: &ExecContext<'_>,
        emit: &mut impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        if readers.is_empty() {
            return Ok(());
        }

        let mut states: Vec<StreamingWinState> = Vec::with_capacity(self.funcs.len());
        for wf in self.funcs {
            let st = StreamingWinState::try_new(wf, !self.order_by.is_empty(), ctx);
            let Some(st) = st else {
                return Err(Error::MemoryLimitExceeded {
                    requested: readers.iter().fold(0usize, |total, reader| {
                        total.saturating_add(reader.file_bytes() as usize)
                    }),
                    limit: ctx.memory_manager().limit_bytes(),
                });
            };
            states.push(st);
        }
        self.eval_and_emit_spilled_runs(readers, &mut states, ctx, emit)
    }

    fn eval_and_emit_spilled_runs(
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
        let needs_peer_group_buffering = self.funcs.iter().any(|wf| {
            wf.frame.units == WindowFrameUnits::Range
                && wf.frame.start == WindowFrameBoundSpec::UnboundedPreceding
                && wf.frame.end == WindowFrameBoundSpec::CurrentRow
                && !self.order_by.is_empty()
                && matches!(
                    wf.func,
                    WindowFuncKind::CountStar
                        | WindowFuncKind::Count
                        | WindowFuncKind::Sum
                        | WindowFuncKind::Avg
                        | WindowFuncKind::Min
                        | WindowFuncKind::Max
                        | WindowFuncKind::LastValue
                )
        });

        let mut replay = SpilledWindowRows::new(
            readers,
            needs_peer_group_buffering
                || states
                    .iter()
                    .zip(self.funcs)
                    .any(|(state, wf)| state.needs_row_access(wf.func)),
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
                Err(Error::MemoryLimitExceeded { .. }) if replay.cache.is_some() => {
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
            let mut keys = if self.order_by.is_empty() {
                Vec::new()
            } else {
                encode_order_keys(
                    &batch.batch,
                    self.order_by,
                    ctx.params,
                    Some(&mut key_memory),
                )?
            };
            let same_peer = |row: usize| {
                if keys.is_empty() {
                    block_start + row > 0
                } else if row == 0 {
                    previous_key.as_ref() == Some(&keys[0])
                } else {
                    keys[row - 1] == keys[row]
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
            previous_key = keys.pop();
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

impl WindowSink {
    #[cfg(test)]
    fn prepare_ram_window(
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

    fn emit_ram_window(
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
    fn eval_and_emit_spilled_partition(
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
            let mut partition = WindowPartition::new(ctx);
            for r in runs {
                for b_idx in 0..r.block_count() {
                    partition.spill_before_read(
                        r.retained_block_read_bytes(b_idx).unwrap_or_default(),
                        ctx,
                    )?;
                    let eb = r.read_batch_retained(b_idx, ctx.reserve_memory("window_run_read"))?;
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

        let mut key_validator = keys.validator(ctx)?;
        let mut cur_part_key: Option<Vec<u8>> = None;
        let mut partition = WindowPartition::new(ctx);

        loop {
            partition.spill_before_read(cursor.next_raw_batch_headroom(), ctx)?;
            let Some(eb) = cursor.next_payload_batch(ctx.cancelled)? else {
                break;
            };
            let n = eb.num_rows();
            if n == 0 {
                continue;
            }
            let mut partition_key_memory = ctx.reserve_memory("window_partition_keys");
            let part_keys = if self.partition_by.is_empty() {
                None
            } else {
                Some(encode_partition_keys(
                    &eb.batch,
                    &self.partition_by,
                    ctx.params,
                    Some(&mut partition_key_memory),
                )?)
            };
            if let Some(validator) = key_validator.as_mut() {
                validator.validate(&eb.batch, &self.order_by, part_keys.as_deref(), ctx)?;
            }
            let Some(part_keys) = part_keys else {
                partition.push(eb, ctx)?;
                continue;
            };

            let mut start = 0usize;
            for (i, part_key) in part_keys.iter().enumerate().take(n) {
                let changed = cur_part_key
                    .as_deref()
                    .is_some_and(|pk| pk != part_key.as_slice());
                if changed {
                    if i > start {
                        let sl = eb.slice(start, i - start).compact_sparse_views()?;
                        partition.push(sl, ctx)?;
                    }
                    partition.emit(self, ctx)?;
                    start = i;
                    cur_part_key = Some(part_key.clone());
                } else if cur_part_key.is_none() {
                    cur_part_key = Some(part_key.clone());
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

pub(crate) struct WindowPartition {
    batches: Vec<StagedBatch>,
    staged_bytes: usize,
    template: MemoryReservation,
    /// Spill runs with their protected write workspace, funded before any slice is staged.
    spill: SequentialSpillRuns,
    /// Whether staged slices have moved to `spill`; later slices follow them (FIFO).
    spilling: bool,
    cap: usize,
}

impl WindowPartition {
    pub(crate) fn new(ctx: &ExecContext<'_>) -> Self {
        Self {
            batches: Vec::new(),
            staged_bytes: 0,
            template: ctx.reserve_memory("window_part"),
            spill: SequentialSpillRuns::default(),
            spilling: false,
            cap: (ctx.memory_manager().spill_trigger_bytes() / 2).max(64 * 1024),
        }
    }

    pub(crate) fn spill_before_read(
        &mut self,
        read_headroom: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        // Staged slices can pin more spill backing storage than their visible sizes.
        if !self.batches.is_empty() && self.template.available_bytes() < read_headroom {
            self.spill_staged(ctx)?;
        }
        Ok(())
    }

    pub(crate) fn push(&mut self, mut slice: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        if slice.is_empty() {
            return Ok(());
        }
        // Mandatory: fund the write workspace for `slice` before retaining it. If staged
        // slices hold the memory it needs, flush them under the workspace already held.
        if !self.spill.ensure_for(&slice, ctx)? {
            if !self.batches.is_empty() {
                self.spill_staged(ctx)?;
            }
            if !self.spill.ensure_for(&slice, ctx)? {
                return Err(self.spill.refusal(&slice, ctx));
            }
        }
        if !self.spilling {
            match StagedBatch::prepare(
                slice,
                &self.template,
                self.staged_bytes,
                Some(self.cap.saturating_sub(1)),
            )? {
                PrepareStage::Ready {
                    staged,
                    pressure: MemoryPressure::Ok,
                } => {
                    self.staged_bytes = self.staged_bytes.saturating_add(staged.reserved_bytes());
                    self.batches.push(staged);
                    return Ok(());
                }
                PrepareStage::Ready {
                    staged,
                    pressure: MemoryPressure::ShouldSpill,
                } => {
                    self.staged_bytes = self.staged_bytes.saturating_add(staged.reserved_bytes());
                    self.batches.push(staged);
                    self.spill_staged(ctx)?;
                    return Ok(());
                }
                PrepareStage::NeedCapacity { batch, .. } => {
                    // The upstream owner keeps its charge while the slice is written.
                    slice = batch;
                }
            }
        }
        self.spill_staged(ctx)?;
        self.spill.append(&slice, "window_run_index", ctx)
    }

    fn spill_staged(&mut self, ctx: &ExecContext<'_>) -> Result<()> {
        self.spilling = true;
        for existing in self.batches.drain(..) {
            self.spill
                .append(existing.batch(), "window_run_index", ctx)?;
            // Drops payload and its exact per-batch reservation together (`F-004`).
            drop(existing);
        }
        self.staged_bytes = 0;
        Ok(())
    }

    pub(crate) fn emit_with(
        &mut self,
        eval: &WindowPartitionEvaluator<'_>,
        ctx: &ExecContext<'_>,
        emit: &mut impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        if !self.spilling && !self.batches.is_empty() {
            match eval.prepare_ram_window_staged(&self.batches, true, &[], ctx) {
                Ok((batch, memory)) => {
                    self.batches.clear();
                    self.staged_bytes = 0;
                    // Nothing is left to spill: release the protected write workspace.
                    self.spill = SequentialSpillRuns::default();
                    return eval.emit_ram_window(batch, memory, ctx, emit);
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    self.spill_staged(ctx)?;
                }
                Err(error) => return Err(error),
            }
        }
        let spill = std::mem::take(&mut self.spill);
        if self.spilling {
            self.spilling = false;
            let readers = spill.finish(ctx)?;
            eval.eval_and_emit_spilled_partition(&readers, ctx, emit)
        } else {
            Ok(())
        }
    }

    fn emit(&mut self, sink: &WindowSink, ctx: &ExecContext<'_>) -> Result<()> {
        self.emit_with(&sink.evaluator(), ctx, &mut |out| {
            sink.output.push_batch_checked(out, ctx)
        })
    }
}

fn compute_single_partition_peers(
    sorted_batch: &RecordBatch,
    order_by: &[SortKeySpec],
    ctx: &ExecContext<'_>,
) -> Result<(Vec<usize>, Vec<usize>, Vec<i64>)> {
    let n = sorted_batch.num_rows();
    if order_by.is_empty() {
        return Ok((vec![0; n], vec![n.saturating_sub(1); n], vec![1; n]));
    }
    let mut peer_start = vec![0usize; n];
    let mut peer_end = vec![0usize; n];
    let mut dense_ranks = vec![1i64; n];
    let mut keys_memory = ctx.reserve_memory("window_in_memory_peer_keys");
    let ord_keys = encode_order_keys(sorted_batch, order_by, ctx.params, Some(&mut keys_memory))?;
    let mut g_start = 0usize;
    let mut d_rank = 1i64;
    for pos in 0..n {
        if pos > 0 && ord_keys[pos - 1] != ord_keys[pos] {
            peer_end[g_start..pos].fill(pos - 1);
            g_start = pos;
            d_rank += 1;
        }
        peer_start[pos] = g_start;
        dense_ranks[pos] = d_rank;
    }
    peer_end[g_start..n].fill(n.saturating_sub(1));
    Ok((peer_start, peer_end, dense_ranks))
}

#[derive(Debug, Clone)]
enum StreamAggAcc {
    CountStar(i64),
    Count(i64),
    SumI64 {
        sum: i128,
        seen: bool,
    },
    SumU64 {
        sum: u64,
        seen: bool,
    },
    SumF64 {
        sum: f64,
        seen: bool,
    },
    Avg {
        int_sum: i128,
        float_sum: f64,
        count: u64,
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
    fn new(kind: WindowFuncKind, output_type: DataType) -> Option<Self> {
        Some(match kind {
            WindowFuncKind::CountStar => Self::CountStar(0),
            WindowFuncKind::Count => Self::Count(0),
            WindowFuncKind::Sum => match output_type {
                DataType::Int64 => Self::SumI64 {
                    sum: 0,
                    seen: false,
                },
                DataType::UInt64 => Self::SumU64 {
                    sum: 0,
                    seen: false,
                },
                DataType::Float64 => Self::SumF64 {
                    sum: 0.0,
                    seen: false,
                },
                _ => return None,
            },
            WindowFuncKind::Avg => Self::Avg {
                int_sum: 0,
                float_sum: 0.0,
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

    fn update(&mut self, v: Value, output_type: DataType) -> Result<()> {
        match self {
            Self::CountStar(c) => *c += 1,
            Self::Count(c) => {
                if !matches!(v, Value::Null) {
                    *c += 1;
                }
            }
            Self::SumI64 { sum, seen } => {
                if !matches!(v, Value::Null) {
                    let Value::Int64(x) = coerce_value(v, DataType::Int64)? else {
                        unreachable!()
                    };
                    *sum = sum
                        .checked_add(i128::from(x))
                        .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    *seen = true;
                }
            }
            Self::SumU64 { sum, seen } => {
                if !matches!(v, Value::Null) {
                    let Value::UInt64(x) = coerce_value(v, DataType::UInt64)? else {
                        unreachable!()
                    };
                    *sum = sum
                        .checked_add(x)
                        .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                    *seen = true;
                }
            }
            Self::SumF64 { sum, seen } => {
                if !matches!(v, Value::Null) {
                    let Value::Float64(x) = coerce_value(v, DataType::Float64)? else {
                        unreachable!()
                    };
                    *sum += x;
                    *seen = true;
                }
            }
            Self::Avg {
                int_sum,
                float_sum,
                count,
            } => match v {
                Value::Null => {}
                Value::Int32(x) => {
                    *int_sum += i128::from(x);
                    *count += 1;
                }
                Value::Int64(x) => {
                    *int_sum += i128::from(x);
                    *count += 1;
                }
                Value::UInt64(x) => {
                    *int_sum += i128::from(x);
                    *count += 1;
                }
                other => {
                    let Value::Float64(x) = coerce_value(other, DataType::Float64)? else {
                        unreachable!()
                    };
                    *float_sum += x;
                    *count += 1;
                }
            },
            Self::Min(cur) => {
                if !matches!(v, Value::Null) {
                    let v = coerce_value(v, output_type)?;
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
                    let v = coerce_value(v, output_type)?;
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
                    *val = Some(coerce_value(v, output_type)?);
                    *seen = true;
                }
            }
            Self::LastValue(cur) => {
                *cur = Some(coerce_value(v, output_type)?);
            }
        }
        Ok(())
    }

    fn current_value(&self) -> Result<Value> {
        Ok(match self {
            Self::CountStar(c) | Self::Count(c) => Value::Int64(*c),
            Self::SumI64 { sum, seen } => {
                if *seen {
                    Value::Int64(
                        i64::try_from(*sum)
                            .map_err(|_| Error::SqlExec("SUM(INT64) overflow".into()))?,
                    )
                } else {
                    Value::Null
                }
            }
            Self::SumU64 { sum, seen } => {
                if *seen {
                    Value::UInt64(*sum)
                } else {
                    Value::Null
                }
            }
            Self::SumF64 { sum, seen } => {
                if *seen {
                    Value::Float64(*sum)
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
                    Value::Float64((*int_sum as f64 + *float_sum) / (*count as f64))
                }
            }
            Self::Min(v) | Self::Max(v) | Self::LastValue(v) => v.clone().unwrap_or(Value::Null),
            Self::FirstValue { val, .. } => val.clone().unwrap_or(Value::Null),
        })
    }
}

struct WindowReplayBlock<'a> {
    reader: &'a RunFileReader,
    block_idx: usize,
    end: usize,
}

/// Positional access to spill rows. Sequential targets, including fixed offsets, reuse a
/// decoded block across rows and across runs. Unused rows between the output and the target
/// do not have to remain resident.
struct SpilledWindowRows<'a> {
    len: usize,
    blocks: Vec<WindowReplayBlock<'a>>,
    cache: Option<(usize, DecodedRunBlock)>,
    _memory: MemoryReservation,
}

impl<'a> SpilledWindowRows<'a> {
    fn new(
        readers: &'a [Arc<RunFileReader>],
        indexed: bool,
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
                    end += reader.block_row_count(block_idx).unwrap_or_default() as usize;
                    blocks.push(WindowReplayBlock {
                        reader,
                        block_idx,
                        end,
                    });
                }
            }
        }
        Ok(Self {
            len,
            blocks,
            cache: None,
            _memory: memory,
        })
    }

    fn clear_cache(&mut self) {
        self.cache = None;
    }

    fn read_peer_block(&mut self, block: usize, ctx: &ExecContext<'_>) -> Result<DecodedRunBlock> {
        let entry = &self.blocks[block];
        let reader = entry.reader;
        let index = entry.block_idx;
        let read = || reader.read_block_reserved(index, ctx.reserve_memory("window_peer_replay"));
        match read() {
            Err(Error::MemoryLimitExceeded { .. }) if self.cache.is_some() => {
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
        let block = self.blocks.partition_point(|entry| entry.end <= pos);
        if self.cache.as_ref().is_none_or(|(i, _)| *i != block) {
            self.clear_cache();
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let entry = &self.blocks[block];
            let decoded = entry
                .reader
                .read_block_reserved(entry.block_idx, ctx.reserve_memory("window_frame_read"))?;
            self.cache = Some((block, decoded));
        }
        let batch = &self.cache.as_ref().unwrap().1.batch.batch;
        Ok((batch, pos - (self.blocks[block].end - batch.num_rows())))
    }
}

fn value_payload_bytes(value: &Value) -> usize {
    match value {
        Value::VarChar(s) => s.capacity(),
        Value::VarBytes(b) => b.capacity(),
        _ => 0,
    }
}

/// The active interval of a bounded ROWS aggregate. Values enter in partition order and
/// leave as the lower bound advances. Keeping the original order preserves floating-point
/// reduction semantics, including frames that cancel large positive and negative inputs.
struct SlidingWindowRows {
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

fn window_values_to_array(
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

fn eval_window_row(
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

fn eval_window_aggregate_arg(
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

enum StreamingWinState {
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
}

impl StreamingWinState {
    fn whole_partition(wf: &VecWindowFunc, has_order_by: bool) -> Option<Self> {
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
            _ => None,
        }
    }

    fn needs_row_access(&self, func: WindowFuncKind) -> bool {
        matches!(self, Self::Offset)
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
                        values_memory.try_grow(super::sort::owned_column_bytes(&cv, batch))?;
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
    })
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

/// Partition range `[start, end)` in the sorted batch.
#[derive(Debug, Clone, Copy)]
struct PartitionSpan {
    start: usize,
    end: usize,
}

/// Sort `input_batch` by `(partition_by, order_by)` and compute partition spans + peer groups.
#[allow(clippy::type_complexity)]
fn partition_and_sort(
    input_batch: &ExecBatch,
    partition_by: &[VecExpr],
    order_by: &[SortKeySpec],
    params: &[Value],
    ctx: Option<&ExecContext<'_>>,
) -> Result<(
    ExecBatch,
    Vec<PartitionSpan>,
    Vec<usize>,
    Vec<usize>,
    Vec<i64>,
)> {
    let n = input_batch.num_rows();
    if n == 0 {
        return Ok((
            input_batch.clone(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ));
    }
    let n_u32 = checked_row_count_u32(n, "window partition_and_sort")?;
    if partition_by.is_empty() && order_by.is_empty() {
        let partitions = vec![PartitionSpan { start: 0, end: n }];
        let peer_start = vec![0usize; n];
        let peer_end = vec![n - 1; n];
        let dense_ranks = vec![1i64; n];
        return Ok((
            input_batch.clone(),
            partitions,
            peer_start,
            peer_end,
            dense_ranks,
        ));
    }

    let mut memory = ctx.map(|ctx| ctx.reserve_memory("window_in_memory_keys"));
    if let Some(memory) = memory.as_mut() {
        memory.try_grow(n.saturating_mul(2 * size_of::<u32>()))?;
    }
    let part_keys =
        encode_partition_keys(&input_batch.batch, partition_by, params, memory.as_mut())?;
    let mut ord_evals = Vec::with_capacity(order_by.len());
    for spec in order_by {
        let cv = spec.expr.eval_non_empty(&input_batch.batch, params)?;
        if let Some(memory) = memory.as_mut() {
            memory.try_grow(super::sort::owned_column_bytes(&cv, &input_batch.batch))?;
        }
        ord_evals.push(cv);
    }
    let has_dynamic = ord_evals
        .iter()
        .any(|cv| matches!(cv, ColumnarValue::Dynamic(_)));
    let mut perm: Vec<u32> = (0..n_u32).collect();
    let mut ord_keys = Vec::new();
    if !has_dynamic {
        if let Some(memory) = memory.as_mut() {
            memory.try_grow(n.saturating_mul(size_of::<Vec<u8>>()))?;
        }
        ord_keys = vec![Vec::new(); n];
        for (cv, spec) in ord_evals.iter().zip(order_by) {
            let scratch = super::sort::prepare_key_column(cv, &mut ord_keys, memory.as_mut())?;
            encode_columnar_sort_key(cv, spec.asc, spec.nulls_first, &mut ord_keys)?;
            if let Some(memory) = memory.as_mut() {
                memory.shrink(scratch);
            }
        }
    } else if let Some(memory) = memory.as_mut() {
        let max_payload = ord_evals
            .iter()
            .flat_map(|column| {
                (0..n).map(move |row| super::sort::cloned_value_heap_bytes(column, row))
            })
            .max()
            .unwrap_or_default();
        memory.try_grow(max_payload.saturating_mul(2))?;
    }

    let compare_order = |a: usize, b: usize| -> Result<Ordering> {
        if !has_dynamic {
            return Ok(ord_keys[a].cmp(&ord_keys[b]));
        }
        for (cv, spec) in ord_evals.iter().zip(order_by) {
            let lhs = cv.value_at(a)?;
            let rhs = cv.value_at(b)?;
            let ord = compare_sort_values(&lhs, &rhs, spec.asc, spec.nulls_first)?;
            if ord != Ordering::Equal {
                return Ok(ord);
            }
        }
        Ok(Ordering::Equal)
    };

    let compare_part = |a: u32, b: u32| part_keys[a as usize].cmp(&part_keys[b as usize]);
    if has_dynamic {
        try_sort_by(&mut perm, |a, b| {
            let part_order = compare_part(a, b);
            if part_order == Ordering::Equal {
                compare_order(a as usize, b as usize)
            } else {
                Ok(part_order)
            }
        })?;
    } else {
        perm.sort_by(|&a, &b| {
            compare_part(a, b).then_with(|| ord_keys[a as usize].cmp(&ord_keys[b as usize]))
        });
    }

    let sorted_batch = reorder_batch(input_batch, &perm)?;

    let mut partitions = Vec::new();
    let mut p_start = 0usize;
    for i in 1..n {
        if !partition_by.is_empty() && compare_part(perm[i - 1], perm[i]) != Ordering::Equal {
            partitions.push(PartitionSpan {
                start: p_start,
                end: i,
            });
            p_start = i;
        }
    }
    partitions.push(PartitionSpan {
        start: p_start,
        end: n,
    });

    let mut peer_start = vec![0usize; n];
    let mut peer_end = vec![0usize; n];
    let mut dense_ranks = vec![1i64; n];
    for span in &partitions {
        let part_len = span.end - span.start;
        if order_by.is_empty() {
            for pos in 0..part_len {
                let g = span.start + pos;
                peer_start[g] = 0;
                peer_end[g] = part_len - 1;
                dense_ranks[g] = 1;
            }
        } else {
            let mut g_start = 0usize;
            let mut d_rank = 1i64;
            for pos in 0..part_len {
                let g = span.start + pos;
                if pos > 0
                    && compare_order(perm[g - 1] as usize, perm[g] as usize)? != Ordering::Equal
                {
                    for fill in g_start..pos {
                        peer_end[span.start + fill] = pos - 1;
                    }
                    g_start = pos;
                    d_rank += 1;
                }
                peer_start[g] = g_start;
                dense_ranks[g] = d_rank;
            }
            for fill in g_start..part_len {
                peer_end[span.start + fill] = part_len - 1;
            }
        }
    }

    Ok((sorted_batch, partitions, peer_start, peer_end, dense_ranks))
}

fn reorder_batch(batch: &ExecBatch, perm: &[u32]) -> Result<ExecBatch> {
    if batch.num_columns() == 0 && batch.weights.is_none() {
        return Ok(batch.clone());
    }
    let is_identity = perm.iter().enumerate().all(|(i, &p)| p as usize == i);
    if is_identity {
        return Ok(batch.clone());
    }
    let idx = UInt32Array::from(perm.to_vec());
    batch.take(&idx)
}

fn take_sub_batch(batch: &RecordBatch, indices: &[u32]) -> Result<RecordBatch> {
    if batch.num_columns() == 0 {
        return zero_col_record_batch(batch.schema(), indices.len());
    }
    let idx = UInt32Array::from(indices.to_vec());
    Ok(take::take_record_batch(batch, &idx)?)
}

#[inline]
fn coercion_is_infallible(from: DataType, to: DataType) -> bool {
    from == to
        || matches!(
            (from, to),
            (DataType::Int32, DataType::Int64 | DataType::Float64)
                | (DataType::Float32, DataType::Float64)
        )
}

#[inline]
fn expr_array_may_fail(expr: &VecExpr, target_type: DataType) -> bool {
    expr.is_fallible()
        || (!matches!(expr, VecExpr::Literal(Value::Null))
            && !expr
                .inferred_type()
                .is_some_and(|dt| coercion_is_infallible(dt, target_type)))
}

/// Compute the exact per-row active mask for rows referenced by at least one non-empty frame.
fn frame_active_rows(
    frame: WindowFrameSpec,
    n: usize,
    partitions: &[PartitionSpan],
    peer_start: &[usize],
    peer_end: &[usize],
) -> Vec<bool> {
    let mut diff = vec![0i64; n + 1];
    for span in partitions {
        let part_len = span.end - span.start;
        for pos in 0..part_len {
            let g = span.start + pos;
            if let Some((lo_u, hi_u)) =
                resolve_frame_bounds(frame, pos, part_len, peer_start[g], peer_end[g])
            {
                diff[span.start + lo_u] += 1;
                diff[span.start + hi_u + 1] -= 1;
            }
        }
    }
    let mut active = vec![false; n];
    let mut running = 0i64;
    for i in 0..n {
        running += diff[i];
        active[i] = running > 0;
    }
    active
}

/// Evaluate `expr` as a typed array only on `active` rows, placing NULLs at inactive rows.
fn eval_array_active_mask(
    expr: &VecExpr,
    sorted_batch: &RecordBatch,
    active: &[bool],
    params: &[Value],
    target_type: DataType,
) -> Result<ArrayRef> {
    let n = sorted_batch.num_rows();
    debug_assert_eq!(active.len(), n);
    let active_count = active.iter().filter(|&&a| a).count();
    if active_count == 0 {
        return Ok(new_null_array(&target_type.to_arrow_type(), n));
    }
    if active_count == n {
        return expr.eval_array(sorted_batch, params, target_type);
    }
    let mut active_indices = Vec::with_capacity(active_count);
    let mut scatter_idx: Vec<Option<u32>> = Vec::with_capacity(n);
    for (i, &is_active) in active.iter().enumerate() {
        if is_active {
            let compact = checked_row_count_u32(active_indices.len(), "window active row")?;
            active_indices.push(checked_row_count_u32(i, "window active source row")?);
            scatter_idx.push(Some(compact));
        } else {
            scatter_idx.push(None);
        }
    }
    let sub_batch = take_sub_batch(sorted_batch, &active_indices)?;
    let sub_arr = expr.eval_array(&sub_batch, params, target_type)?;
    let scatter = UInt32Array::from(scatter_idx);
    Ok(take::take(sub_arr.as_ref(), &scatter, None)?)
}

/// Evaluate `expr` as a [`ColumnarValue`] only on `active` rows, placing NULLs at inactive rows.
fn eval_cv_active_mask(
    expr: &VecExpr,
    sorted_batch: &RecordBatch,
    active: &[bool],
    params: &[Value],
) -> Result<ColumnarValue> {
    let n = sorted_batch.num_rows();
    debug_assert_eq!(active.len(), n);
    let active_count = active.iter().filter(|&&a| a).count();
    if active_count == 0 {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if active_count == n {
        return expr.eval(sorted_batch, params);
    }
    let mut active_indices = Vec::with_capacity(active_count);
    let mut scatter_idx: Vec<Option<u32>> = Vec::with_capacity(n);
    for (i, &is_active) in active.iter().enumerate() {
        if is_active {
            let compact = checked_row_count_u32(active_indices.len(), "window active row")?;
            active_indices.push(checked_row_count_u32(i, "window active source row")?);
            scatter_idx.push(Some(compact));
        } else {
            scatter_idx.push(None);
        }
    }
    let sub_batch = take_sub_batch(sorted_batch, &active_indices)?;
    match expr.eval(&sub_batch, params)? {
        ColumnarValue::Array(sub_arr) => {
            if matches!(sub_arr.data_type(), ArrowDataType::Null)
                || sub_arr.null_count() == sub_arr.len()
            {
                return Ok(ColumnarValue::Scalar(Value::Null));
            }
            let scatter = UInt32Array::from(scatter_idx);
            Ok(ColumnarValue::Array(take::take(
                sub_arr.as_ref(),
                &scatter,
                None,
            )?))
        }
        ColumnarValue::Scalar(Value::Null) => Ok(ColumnarValue::Scalar(Value::Null)),
        ColumnarValue::Scalar(v) => {
            let mut vals = vec![Value::Null; n];
            for (i, &is_active) in active.iter().enumerate() {
                if is_active {
                    vals[i] = v.clone();
                }
            }
            Ok(ColumnarValue::Dynamic(vals))
        }
        ColumnarValue::Dynamic(sub_vals) => {
            let mut vals = vec![Value::Null; n];
            for (compact, &orig_idx) in active_indices.iter().enumerate() {
                vals[orig_idx as usize] = sub_vals[compact].clone();
            }
            Ok(ColumnarValue::Dynamic(vals))
        }
    }
}

#[inline]
fn resolve_frame_bounds(
    frame: WindowFrameSpec,
    pos: usize,
    part_len: usize,
    peer_start_local: usize,
    peer_end_local: usize,
) -> Option<(usize, usize)> {
    if part_len == 0 {
        return None;
    }
    let i = i128::from(pos as u64);
    let last = i128::from(part_len as u64) - 1;
    let (lo, hi) = match frame.units {
        WindowFrameUnits::Rows => {
            let lo = match frame.start {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::Preceding(n) => i - i128::from(n),
                WindowFrameBoundSpec::CurrentRow => i,
                WindowFrameBoundSpec::Following(n) => i + i128::from(n),
                WindowFrameBoundSpec::UnboundedFollowing => last,
            };
            let hi = match frame.end {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::Preceding(n) => i - i128::from(n),
                WindowFrameBoundSpec::CurrentRow => i,
                WindowFrameBoundSpec::Following(n) => i + i128::from(n),
                WindowFrameBoundSpec::UnboundedFollowing => last,
            };
            (lo, hi)
        }
        WindowFrameUnits::Range => {
            let lo = match frame.start {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::CurrentRow => i128::from(peer_start_local as u64),
                WindowFrameBoundSpec::UnboundedFollowing => last,
                _ => 0,
            };
            let hi = match frame.end {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::CurrentRow => i128::from(peer_end_local as u64),
                WindowFrameBoundSpec::UnboundedFollowing => last,
                _ => last,
            };
            (lo, hi)
        }
    };
    if lo > hi || lo > last || hi < 0 {
        return None;
    }
    let lo_u = lo.max(0) as usize;
    let hi_u = hi.min(last) as usize;
    Some((lo_u, hi_u))
}

fn eval_window_column(
    wf: &VecWindowFunc,
    sorted_batch: &RecordBatch,
    partitions: &[PartitionSpan],
    peer_start: &[usize],
    peer_end: &[usize],
    dense_ranks: &[i64],
    params: &[Value],
) -> Result<ArrayRef> {
    let n = sorted_batch.num_rows();
    match wf.func {
        WindowFuncKind::RowNumber => {
            let mut vals = Vec::with_capacity(n);
            for span in partitions {
                for pos in 0..(span.end - span.start) {
                    vals.push((pos + 1) as i64);
                }
            }
            Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), None)))
        }
        WindowFuncKind::Rank => {
            let mut vals = Vec::with_capacity(n);
            for &ps in peer_start.iter().take(n) {
                vals.push((ps + 1) as i64);
            }
            Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), None)))
        }
        WindowFuncKind::DenseRank => Ok(Arc::new(Int64Array::new(
            ScalarBuffer::from(dense_ranks.to_vec()),
            None,
        ))),
        WindowFuncKind::Lag | WindowFuncKind::Lead => {
            eval_lag_lead(wf, sorted_batch, partitions, params)
        }
        WindowFuncKind::FirstValue | WindowFuncKind::LastValue => {
            eval_first_last_value(wf, sorted_batch, partitions, peer_start, peer_end, params)
        }
        WindowFuncKind::CountStar => {
            let mut vals = Vec::with_capacity(n);
            for span in partitions {
                let part_len = span.end - span.start;
                for pos in 0..part_len {
                    let g = span.start + pos;
                    if let Some((lo_u, hi_u)) =
                        resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g])
                    {
                        vals.push((hi_u - lo_u + 1) as i64);
                    } else {
                        vals.push(0i64);
                    }
                }
            }
            Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), None)))
        }
        WindowFuncKind::Count => {
            eval_window_count(wf, sorted_batch, partitions, peer_start, peer_end, params)
        }
        WindowFuncKind::Sum => {
            eval_window_sum(wf, sorted_batch, partitions, peer_start, peer_end, params)
        }
        WindowFuncKind::Avg => {
            eval_window_avg(wf, sorted_batch, partitions, peer_start, peer_end, params)
        }
        WindowFuncKind::Min | WindowFuncKind::Max => {
            eval_window_min_max(wf, sorted_batch, partitions, peer_start, peer_end, params)
        }
    }
}

fn eval_lag_lead(
    wf: &VecWindowFunc,
    sorted_batch: &RecordBatch,
    partitions: &[PartitionSpan],
    params: &[Value],
) -> Result<ArrayRef> {
    let n = sorted_batch.num_rows();
    checked_row_count_u32(n, "window lag/lead")?;
    let is_lag = wf.func == WindowFuncKind::Lag;

    // Evaluate offset column (arg 1) if present.
    let offsets: Vec<Option<usize>> = if wf.args.len() >= 2 {
        let off_cv = wf.args[1].eval(sorted_batch, params)?;
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            out.push(window_offset(off_cv.value_at(i)?)?);
        }
        out
    } else {
        vec![Some(1); n]
    };

    // Determine target row index for each row (`None` => use default / NULL).
    let mut target_idx: Vec<Option<u32>> = vec![None; n];
    let mut offset_is_null: Vec<bool> = vec![false; n];
    for span in partitions {
        let part_len = span.end - span.start;
        for pos in 0..part_len {
            let g = span.start + pos;
            let Some(off) = offsets[g] else {
                offset_is_null[g] = true;
                continue;
            };
            if let Some(tp) = offset_target(is_lag, pos, off, part_len) {
                target_idx[g] = Some(checked_row_count_u32(
                    span.start + tp,
                    "window lag/lead target",
                )?);
            }
        }
    }

    let val_arr = if expr_array_may_fail(&wf.args[0], wf.output_type) {
        let mut val_active = vec![false; n];
        for tp in target_idx.iter().flatten() {
            val_active[*tp as usize] = true;
        }
        eval_array_active_mask(
            &wf.args[0],
            sorted_batch,
            &val_active,
            params,
            wf.output_type,
        )?
    } else {
        wf.args[0].eval_array(sorted_batch, params, wf.output_type)?
    };

    let default_arr = if wf.args.len() == 3 {
        let mut default_active = vec![false; n];
        let mut any_default = false;
        for i in 0..n {
            if !offset_is_null[i] && target_idx[i].is_none() {
                default_active[i] = true;
                any_default = true;
            }
        }
        if !any_default {
            None
        } else if expr_array_may_fail(&wf.args[2], wf.output_type) {
            Some(eval_array_active_mask(
                &wf.args[2],
                sorted_batch,
                &default_active,
                params,
                wf.output_type,
            )?)
        } else {
            Some(wf.args[2].eval_array(sorted_batch, params, wf.output_type)?)
        }
    } else {
        None
    };

    // Fast path when no default argument is needed: single Arrow `take` with nullable UInt32Array!
    let Some(default_arr) = default_arr else {
        let idx = UInt32Array::from(target_idx);
        return Ok(take::take(val_arr.as_ref(), &idx, None)?);
    };

    let values = ColumnReader::from_array(val_arr.as_ref())?;
    let defaults = ColumnReader::from_array(default_arr.as_ref())?;
    let mut vals = Vec::with_capacity(n);
    for i in 0..n {
        if offset_is_null[i] {
            vals.push(Value::Null);
        } else if let Some(tp) = target_idx[i] {
            vals.push(values.get(tp as usize));
        } else {
            vals.push(defaults.get(i));
        }
    }
    values_to_typed_array(&vals, wf.output_type)
}

fn window_offset(value: Value) -> Result<Option<usize>> {
    match coerce_value(value, DataType::Int64)? {
        Value::Null => Ok(None),
        Value::Int64(offset) if offset >= 0 => {
            Ok(Some(usize::try_from(offset).unwrap_or(usize::MAX)))
        }
        Value::Int64(offset) => Err(Error::SqlExec(format!(
            "LAG/LEAD offset must be non-negative, got {offset}"
        ))),
        _ => unreachable!(),
    }
}

fn offset_target(is_lag: bool, pos: usize, offset: usize, len: usize) -> Option<usize> {
    if is_lag {
        pos.checked_sub(offset)
    } else {
        pos.checked_add(offset).filter(|&target| target < len)
    }
}

fn eval_first_last_value(
    wf: &VecWindowFunc,
    sorted_batch: &RecordBatch,
    partitions: &[PartitionSpan],
    peer_start: &[usize],
    peer_end: &[usize],
    params: &[Value],
) -> Result<ArrayRef> {
    let n = sorted_batch.num_rows();
    checked_row_count_u32(n, "window first/last value")?;
    let is_first = wf.func == WindowFuncKind::FirstValue;

    let mut pick_idx: Vec<Option<u32>> = Vec::with_capacity(n);
    for span in partitions {
        let part_len = span.end - span.start;
        for pos in 0..part_len {
            let g = span.start + pos;
            if let Some((lo_u, hi_u)) =
                resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g])
            {
                let chosen = if is_first { lo_u } else { hi_u };
                pick_idx.push(Some(checked_row_count_u32(
                    span.start + chosen,
                    "window first/last value target",
                )?));
            } else {
                pick_idx.push(None);
            }
        }
    }

    let val_arr = if expr_array_may_fail(&wf.args[0], wf.output_type) {
        let mut active = vec![false; n];
        for idx in pick_idx.iter().flatten() {
            active[*idx as usize] = true;
        }
        eval_array_active_mask(&wf.args[0], sorted_batch, &active, params, wf.output_type)?
    } else {
        wf.args[0].eval_array(sorted_batch, params, wf.output_type)?
    };

    let idx = UInt32Array::from(pick_idx);
    Ok(take::take(val_arr.as_ref(), &idx, None)?)
}

fn eval_window_count(
    wf: &VecWindowFunc,
    sorted_batch: &RecordBatch,
    partitions: &[PartitionSpan],
    peer_start: &[usize],
    peer_end: &[usize],
    params: &[Value],
) -> Result<ArrayRef> {
    let n = sorted_batch.num_rows();
    let cv = if wf.args[0].is_fallible() {
        let active = frame_active_rows(wf.frame, n, partitions, peer_start, peer_end);
        eval_cv_active_mask(&wf.args[0], sorted_batch, &active, params)?
    } else {
        wf.args[0].eval(sorted_batch, params)?
    };
    let non_null: Vec<i64> = match cv {
        ColumnarValue::Scalar(Value::Null) => vec![0i64; n],
        ColumnarValue::Scalar(_) => vec![1i64; n],
        ColumnarValue::Array(arr) => (0..n).map(|i| i64::from(!arr.is_null(i))).collect(),
        ColumnarValue::Dynamic(vals) => vals
            .iter()
            .map(|v| i64::from(!matches!(v, Value::Null)))
            .collect(),
    };

    // O(N) prefix-sum per partition answers ANY frame [lo..=hi] in O(1)!
    let mut vals = Vec::with_capacity(n);
    let mut prefix = Vec::new();
    for span in partitions {
        let part_len = span.end - span.start;
        prefix.clear();
        prefix.reserve(part_len + 1);
        prefix.push(0i64);
        let mut acc = 0i64;
        for pos in 0..part_len {
            acc += non_null[span.start + pos];
            prefix.push(acc);
        }
        for pos in 0..part_len {
            let g = span.start + pos;
            if let Some((lo_u, hi_u)) =
                resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g])
            {
                vals.push(prefix[hi_u + 1] - prefix[lo_u]);
            } else {
                vals.push(0i64);
            }
        }
    }
    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), None)))
}

fn eval_window_sum(
    wf: &VecWindowFunc,
    sorted_batch: &RecordBatch,
    partitions: &[PartitionSpan],
    peer_start: &[usize],
    peer_end: &[usize],
    params: &[Value],
) -> Result<ArrayRef> {
    let n = sorted_batch.num_rows();
    let is_unbounded_prefix = matches!(wf.frame.start, WindowFrameBoundSpec::UnboundedPreceding);
    let eval_sum_arg = |target_type: DataType| -> Result<ArrayRef> {
        if expr_array_may_fail(&wf.args[0], target_type) {
            let active = frame_active_rows(wf.frame, n, partitions, peer_start, peer_end);
            eval_array_active_mask(&wf.args[0], sorted_batch, &active, params, target_type)
        } else {
            wf.args[0].eval_array(sorted_batch, params, target_type)
        }
    };

    match wf.output_type {
        DataType::Float64 | DataType::Float32 => {
            let arr = eval_sum_arg(DataType::Float64)?;
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            let av = a.values();
            let mut vals = vec![0.0f64; n];
            let mut valid = BooleanBufferBuilder::new(n);
            valid.append_n(n, false);
            let mut has_null = false;

            for span in partitions {
                let part_len = span.end - span.start;
                if is_unbounded_prefix {
                    let mut running = 0.0f64;
                    let mut saw = false;
                    let mut cursor = 0usize;
                    for pos in 0..part_len {
                        let g = span.start + pos;
                        let Some((_, hi_u)) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        ) else {
                            has_null = true;
                            continue;
                        };
                        while cursor <= hi_u {
                            let cg = span.start + cursor;
                            if !a.is_null(cg) {
                                running += av[cg];
                                saw = true;
                            }
                            cursor += 1;
                        }
                        if saw {
                            vals[g] = running;
                            valid.set_bit(g, true);
                        } else {
                            has_null = true;
                        }
                    }
                } else {
                    for pos in 0..part_len {
                        let g = span.start + pos;
                        let Some((lo_u, hi_u)) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        ) else {
                            has_null = true;
                            continue;
                        };
                        let mut sum = 0.0f64;
                        let mut saw = false;
                        for p in lo_u..=hi_u {
                            let pg = span.start + p;
                            if !a.is_null(pg) {
                                sum += av[pg];
                                saw = true;
                            }
                        }
                        if saw {
                            vals[g] = sum;
                            valid.set_bit(g, true);
                        } else {
                            has_null = true;
                        }
                    }
                }
            }
            let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
            Ok(Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls)))
        }

        DataType::UInt64 => {
            let arr = eval_sum_arg(DataType::UInt64)?;
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let av = a.values();
            let mut vals = vec![0u64; n];
            let mut valid = BooleanBufferBuilder::new(n);
            valid.append_n(n, false);
            let mut has_null = false;

            for span in partitions {
                let part_len = span.end - span.start;
                if is_unbounded_prefix {
                    let mut running = 0u64;
                    let mut saw = false;
                    let mut cursor = 0usize;
                    for pos in 0..part_len {
                        let g = span.start + pos;
                        let Some((_, hi_u)) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        ) else {
                            has_null = true;
                            continue;
                        };
                        while cursor <= hi_u {
                            let cg = span.start + cursor;
                            if !a.is_null(cg) {
                                running = running
                                    .checked_add(av[cg])
                                    .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                                saw = true;
                            }
                            cursor += 1;
                        }
                        if saw {
                            vals[g] = running;
                            valid.set_bit(g, true);
                        } else {
                            has_null = true;
                        }
                    }
                } else {
                    for pos in 0..part_len {
                        let g = span.start + pos;
                        let Some((lo_u, hi_u)) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        ) else {
                            has_null = true;
                            continue;
                        };
                        let mut sum = 0u64;
                        let mut saw = false;
                        for p in lo_u..=hi_u {
                            let pg = span.start + p;
                            if !a.is_null(pg) {
                                sum = sum
                                    .checked_add(av[pg])
                                    .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                                saw = true;
                            }
                        }
                        if saw {
                            vals[g] = sum;
                            valid.set_bit(g, true);
                        } else {
                            has_null = true;
                        }
                    }
                }
            }
            let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
            Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(vals), nulls)))
        }

        _ => {
            let arr = eval_sum_arg(DataType::Int64)?;
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            let av = a.values();
            let mut vals = vec![0i64; n];
            let mut valid = BooleanBufferBuilder::new(n);
            valid.append_n(n, false);
            let mut has_null = false;

            for span in partitions {
                let part_len = span.end - span.start;
                if is_unbounded_prefix {
                    let mut running = 0i128;
                    let mut saw = false;
                    let mut cursor = 0usize;
                    for pos in 0..part_len {
                        let g = span.start + pos;
                        let Some((_, hi_u)) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        ) else {
                            has_null = true;
                            continue;
                        };
                        while cursor <= hi_u {
                            let cg = span.start + cursor;
                            if !a.is_null(cg) {
                                running = running
                                    .checked_add(i128::from(av[cg]))
                                    .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                                saw = true;
                            }
                            cursor += 1;
                        }
                        if saw {
                            vals[g] = i64::try_from(running)
                                .map_err(|_| Error::SqlExec("SUM(INT64) overflow".into()))?;
                            valid.set_bit(g, true);
                        } else {
                            has_null = true;
                        }
                    }
                } else {
                    for pos in 0..part_len {
                        let g = span.start + pos;
                        let Some((lo_u, hi_u)) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        ) else {
                            has_null = true;
                            continue;
                        };
                        let mut sum = 0i128;
                        let mut saw = false;
                        for p in lo_u..=hi_u {
                            let pg = span.start + p;
                            if !a.is_null(pg) {
                                sum = sum
                                    .checked_add(i128::from(av[pg]))
                                    .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                                saw = true;
                            }
                        }
                        if saw {
                            vals[g] = i64::try_from(sum)
                                .map_err(|_| Error::SqlExec("SUM(INT64) overflow".into()))?;
                            valid.set_bit(g, true);
                        } else {
                            has_null = true;
                        }
                    }
                }
            }
            let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
            Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls)))
        }
    }
}

fn eval_window_avg(
    wf: &VecWindowFunc,
    sorted_batch: &RecordBatch,
    partitions: &[PartitionSpan],
    peer_start: &[usize],
    peer_end: &[usize],
    params: &[Value],
) -> Result<ArrayRef> {
    let n = sorted_batch.num_rows();
    let avg_may_fail = wf.args[0].is_fallible()
        || (!matches!(wf.args[0], VecExpr::Literal(Value::Null))
            && !matches!(
                wf.args[0].inferred_type(),
                Some(
                    DataType::Int32
                        | DataType::Int64
                        | DataType::UInt64
                        | DataType::Float32
                        | DataType::Float64
                )
            ));
    let cv = if avg_may_fail {
        let active = frame_active_rows(wf.frame, n, partitions, peer_start, peer_end);
        eval_cv_active_mask(&wf.args[0], sorted_batch, &active, params)?
    } else {
        wf.args[0].eval(sorted_batch, params)?
    };
    let is_unbounded_prefix = matches!(wf.frame.start, WindowFrameBoundSpec::UnboundedPreceding);

    // Pre-extract `(is_valid, int_val, float_val)` so exact integer i128 accumulation is preserved!
    let mut is_valid = vec![false; n];
    let mut int_vals = vec![0i128; n];
    let mut float_vals = vec![0.0f64; n];
    for i in 0..n {
        match cv.value_at(i)? {
            Value::Null => {}
            Value::Int32(x) => {
                is_valid[i] = true;
                int_vals[i] = i128::from(x);
            }
            Value::Int64(x) => {
                is_valid[i] = true;
                int_vals[i] = i128::from(x);
            }
            Value::UInt64(x) => {
                is_valid[i] = true;
                int_vals[i] = i128::from(x);
            }
            other => {
                let Value::Float64(x) = coerce_value(other, DataType::Float64)? else {
                    unreachable!()
                };
                is_valid[i] = true;
                float_vals[i] = x;
            }
        }
    }

    let mut vals = vec![0.0f64; n];
    let mut valid = BooleanBufferBuilder::new(n);
    valid.append_n(n, false);
    let mut has_null = false;

    for span in partitions {
        let part_len = span.end - span.start;
        if is_unbounded_prefix {
            let mut int_sum = 0i128;
            let mut float_sum = 0.0f64;
            let mut cnt = 0u64;
            let mut cursor = 0usize;
            for pos in 0..part_len {
                let g = span.start + pos;
                let Some((_, hi_u)) =
                    resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g])
                else {
                    has_null = true;
                    continue;
                };
                while cursor <= hi_u {
                    let cg = span.start + cursor;
                    if is_valid[cg] {
                        int_sum += int_vals[cg];
                        float_sum += float_vals[cg];
                        cnt += 1;
                    }
                    cursor += 1;
                }
                if cnt > 0 {
                    vals[g] = (int_sum as f64 + float_sum) / cnt as f64;
                    valid.set_bit(g, true);
                } else {
                    has_null = true;
                }
            }
        } else {
            for pos in 0..part_len {
                let g = span.start + pos;
                let Some((lo_u, hi_u)) =
                    resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g])
                else {
                    has_null = true;
                    continue;
                };
                let mut int_sum = 0i128;
                let mut float_sum = 0.0f64;
                let mut cnt = 0u64;
                for p in lo_u..=hi_u {
                    let pg = span.start + p;
                    if is_valid[pg] {
                        int_sum += int_vals[pg];
                        float_sum += float_vals[pg];
                        cnt += 1;
                    }
                }
                if cnt > 0 {
                    vals[g] = (int_sum as f64 + float_sum) / cnt as f64;
                    valid.set_bit(g, true);
                } else {
                    has_null = true;
                }
            }
        }
    }

    let nulls = has_null.then(|| NullBuffer::new(valid.finish()));
    Ok(Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls)))
}

fn eval_window_min_max(
    wf: &VecWindowFunc,
    sorted_batch: &RecordBatch,
    partitions: &[PartitionSpan],
    peer_start: &[usize],
    peer_end: &[usize],
    params: &[Value],
) -> Result<ArrayRef> {
    let n = sorted_batch.num_rows();
    checked_row_count_u32(n, "window min/max")?;
    let is_min = wf.func == WindowFuncKind::Min;
    let want = if is_min {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    let is_unbounded_prefix = matches!(wf.frame.start, WindowFrameBoundSpec::UnboundedPreceding);
    let arr = if expr_array_may_fail(&wf.args[0], wf.output_type) {
        let active = frame_active_rows(wf.frame, n, partitions, peer_start, peer_end);
        eval_array_active_mask(&wf.args[0], sorted_batch, &active, params, wf.output_type)?
    } else {
        wf.args[0].eval_array(sorted_batch, params, wf.output_type)?
    };

    let mut pick_idx: Vec<Option<u32>> = vec![None; n];

    let cmp_at = |a_idx: usize, b_idx: usize| -> Ordering {
        match wf.output_type {
            DataType::Bool => {
                let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                a.value(a_idx).cmp(&a.value(b_idx))
            }
            DataType::Int32 => {
                let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                a.value(a_idx).cmp(&a.value(b_idx))
            }
            DataType::Int64 => {
                let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                a.value(a_idx).cmp(&a.value(b_idx))
            }
            DataType::UInt64 => {
                let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                a.value(a_idx).cmp(&a.value(b_idx))
            }
            DataType::Float32 => {
                let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
                a.value(a_idx).total_cmp(&a.value(b_idx))
            }
            DataType::Float64 => {
                let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                a.value(a_idx).total_cmp(&a.value(b_idx))
            }
            DataType::Timestamp => {
                let a = arr
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                a.value(a_idx).cmp(&a.value(b_idx))
            }
            DataType::VarChar => {
                let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                a.value(a_idx).cmp(a.value(b_idx))
            }
            DataType::VarBytes => {
                let a = arr.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                a.value(a_idx).cmp(a.value(b_idx))
            }
        }
    };

    for span in partitions {
        let part_len = span.end - span.start;
        if is_unbounded_prefix {
            let mut best: Option<usize> = None;
            let mut cursor = 0usize;
            for pos in 0..part_len {
                let g = span.start + pos;
                let Some((_, hi_u)) =
                    resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g])
                else {
                    continue;
                };
                while cursor <= hi_u {
                    let cg = span.start + cursor;
                    if !arr.is_null(cg) && best.is_none_or(|b| cmp_at(cg, b) == want) {
                        best = Some(cg);
                    }
                    cursor += 1;
                }
                pick_idx[g] = best
                    .map(|b| checked_row_count_u32(b, "window min/max target"))
                    .transpose()?;
            }
        } else {
            for pos in 0..part_len {
                let g = span.start + pos;
                let Some((lo_u, hi_u)) =
                    resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g])
                else {
                    continue;
                };
                let mut best: Option<usize> = None;
                for p in lo_u..=hi_u {
                    let pg = span.start + p;
                    if !arr.is_null(pg) && best.is_none_or(|b| cmp_at(pg, b) == want) {
                        best = Some(pg);
                    }
                }
                pick_idx[g] = best
                    .map(|b| checked_row_count_u32(b, "window min/max target"))
                    .transpose()?;
            }
        }
    }

    let idx = UInt32Array::from(pick_idx);
    Ok(take::take(arr.as_ref(), &idx, None)?)
}

fn values_to_typed_array(vals: &[Value], target: DataType) -> Result<ArrayRef> {
    if vals.is_empty() {
        return value_to_array(&Value::Null, target, 0);
    }
    match target {
        DataType::Bool => Ok(Arc::new(BooleanArray::from(
            vals.iter()
                .map(|v| match v {
                    Value::Null => None,
                    Value::Bool(b) => Some(*b),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Int32 => Ok(Arc::new(Int32Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::Null => None,
                    Value::Int32(x) => Some(*x),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Int64 => Ok(Arc::new(Int64Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::Null => None,
                    Value::Int64(x) => Some(*x),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::UInt64 => Ok(Arc::new(UInt64Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::Null => None,
                    Value::UInt64(x) => Some(*x),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Float32 => Ok(Arc::new(Float32Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::Null => None,
                    Value::Float32(x) => Some(*x),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Float64 => Ok(Arc::new(Float64Array::from(
            vals.iter()
                .map(|v| match v {
                    Value::Null => None,
                    Value::Float64(x) => Some(*x),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::Timestamp => Ok(Arc::new(TimestampMicrosecondArray::from(
            vals.iter()
                .map(|v| match v {
                    Value::Null => None,
                    Value::Timestamp(x) => Some(*x),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>(),
        ))),
        DataType::VarChar => {
            let mut b = StringViewBuilder::with_capacity(vals.len());
            for v in vals {
                match v {
                    Value::Null => b.append_null(),
                    Value::VarChar(s) => b.append_value(s),
                    _ => unreachable!(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::VarBytes => {
            let mut b = BinaryViewBuilder::with_capacity(vals.len());
            for v in vals {
                match v {
                    Value::Null => b.append_null(),
                    Value::VarBytes(bytes) => b.append_value(bytes),
                    _ => unreachable!(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::exec::pipeline::spool::SpoolSource;
    use crate::exec::pipeline::{Pipeline, PipelineSource, execute_pipeline};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::BoundExpr;

    #[test]
    fn window_sink_evaluates_ranking_lag_lead_and_running_and_sliding_frames() {
        let in_schema = arrow_schema_from_types(&[
            ("dept", DataType::VarChar, true),
            ("sal", DataType::Int64, true),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("dept", DataType::VarChar, true),
            ("sal", DataType::Int64, true),
            ("rn", DataType::Int64, false),
            ("rk", DataType::Int64, false),
            ("drk", DataType::Int64, false),
            ("prev_sal", DataType::Int64, true),
            ("run_sum_range", DataType::Int64, true),
            ("slide_sum_rows", DataType::Int64, true),
        ]);

        let batch = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::VarChar("eng".into()), Value::Int64(100)],
                    vec![Value::VarChar("eng".into()), Value::Int64(100)],
                    vec![Value::VarChar("eng".into()), Value::Int64(200)],
                    vec![Value::VarChar("hr".into()), Value::Int64(50)],
                ],
            )
            .unwrap(),
        );

        let col_dept = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "dept".into(),
            data_type: DataType::VarChar,
        });
        let col_sal = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 1,
            name: "sal".into(),
            data_type: DataType::Int64,
        });

        let range_default = WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        };
        let rows_sliding = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::Preceding(1),
            end: WindowFrameBoundSpec::CurrentRow,
        };

        let funcs = vec![
            VecWindowFunc {
                func: WindowFuncKind::RowNumber,
                args: vec![],
                frame: range_default,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Rank,
                args: vec![],
                frame: range_default,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::DenseRank,
                args: vec![],
                frame: range_default,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Lag,
                args: vec![
                    col_sal.clone(),
                    VecExpr::Literal(Value::Int64(1)),
                    VecExpr::Literal(Value::Int64(-1)),
                ],
                frame: range_default,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_sal.clone()],
                frame: range_default,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_sal.clone()],
                frame: rows_sliding,
                output_type: DataType::Int64,
            },
        ];

        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                in_schema,
                out_schema,
                vec![col_dept],
                vec![SortKeySpec {
                    expr: col_sal,
                    asc: true,
                    nulls_first: false,
                }],
                funcs,
                Arc::clone(&out_spool),
            )),
        );

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(
            rows,
            vec![
                // eng, 100 (peer group [0..=1]): rn=1, rk=1, drk=1, lag=-1, range_sum=200, slide=100
                vec![
                    Value::VarChar("eng".into()),
                    Value::Int64(100),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(-1),
                    Value::Int64(200),
                    Value::Int64(100),
                ],
                // eng, 100 (peer group [0..=1]): rn=2, rk=1, drk=1, lag=100, range_sum=200, slide=200
                vec![
                    Value::VarChar("eng".into()),
                    Value::Int64(100),
                    Value::Int64(2),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(100),
                    Value::Int64(200),
                    Value::Int64(200),
                ],
                // eng, 200: rn=3, rk=3, drk=2, lag=100, range_sum=400, slide=300
                vec![
                    Value::VarChar("eng".into()),
                    Value::Int64(200),
                    Value::Int64(3),
                    Value::Int64(3),
                    Value::Int64(2),
                    Value::Int64(100),
                    Value::Int64(400),
                    Value::Int64(300),
                ],
                // hr, 50: rn=1, rk=1, drk=1, lag=-1, range_sum=50, slide=50
                vec![
                    Value::VarChar("hr".into()),
                    Value::Int64(50),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(1),
                    Value::Int64(-1),
                    Value::Int64(50),
                    Value::Int64(50),
                ],
            ]
        );
    }

    #[test]
    fn window_dynamic_mixed_type_order_by_returns_sql_exec_error_without_panic() {
        let in_schema = arrow_schema_from_types(&[
            ("flag", DataType::Bool, false),
            ("n", DataType::Int64, false),
            ("s", DataType::VarChar, false),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("flag", DataType::Bool, false),
            ("n", DataType::Int64, false),
            ("s", DataType::VarChar, false),
            ("rn", DataType::Int64, false),
        ]);
        let rows: Vec<Vec<Value>> = (0..64)
            .map(|i| {
                vec![
                    Value::Bool(i % 2 == 0),
                    Value::Int64(64 - i),
                    Value::VarChar(format!("s{i:02}")),
                ]
            })
            .collect();
        let batch = ExecBatch::new(rows_to_record_batch(&in_schema, &rows).unwrap());

        let mixed_expr = VecExpr::Case {
            operand: None,
            when_then: vec![(
                VecExpr::Column {
                    index: 0,
                    name: "flag".into(),
                    data_type: DataType::Bool,
                },
                VecExpr::Column {
                    index: 1,
                    name: "n".into(),
                    data_type: DataType::Int64,
                },
            )],
            else_expr: Some(Box::new(VecExpr::Column {
                index: 2,
                name: "s".into(),
                data_type: DataType::VarChar,
            })),
        };

        let frame = WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        };
        let funcs = vec![VecWindowFunc {
            func: WindowFuncKind::RowNumber,
            args: vec![],
            frame,
            output_type: DataType::Int64,
        }];

        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win_dyn_order_err",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                in_schema,
                out_schema,
                vec![],
                vec![SortKeySpec {
                    expr: mixed_expr,
                    asc: true,
                    nulls_first: false,
                }],
                funcs,
                out_spool,
            )),
        );

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let err = execute_pipeline(&p, &ctx).unwrap_err();
        assert!(
            matches!(err, Error::SqlExec(_)),
            "expected SqlExec error from WindowSink dynamic ORDER BY, got {err:?}"
        );
    }

    #[test]
    fn window_dynamic_mixed_type_partition_by_groups_cleanly() {
        use std::collections::BTreeMap;

        let in_schema = arrow_schema_from_types(&[
            ("flag", DataType::Bool, false),
            ("n", DataType::Int64, true),
            ("s", DataType::VarChar, true),
            ("id", DataType::Int64, false),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("flag", DataType::Bool, false),
            ("n", DataType::Int64, true),
            ("s", DataType::VarChar, true),
            ("id", DataType::Int64, false),
            ("rn", DataType::Int64, false),
        ]);

        // 64 interleaved rows across 5 dynamic partition keys:
        // NULL (12), Int64(0) (13), Int64(1) (13), VarChar("a") (13), VarChar("b") (13).
        let rows: Vec<Vec<Value>> = (0..64i64)
            .map(|i| match i % 5 {
                0 => vec![
                    Value::Bool(true),
                    Value::Int64(0),
                    Value::Null,
                    Value::Int64(i),
                ],
                1 => vec![
                    Value::Bool(false),
                    Value::Null,
                    Value::VarChar("a".into()),
                    Value::Int64(i),
                ],
                2 => vec![
                    Value::Bool(true),
                    Value::Int64(1),
                    Value::Null,
                    Value::Int64(i),
                ],
                3 => vec![
                    Value::Bool(false),
                    Value::Null,
                    Value::VarChar("b".into()),
                    Value::Int64(i),
                ],
                _ => vec![Value::Bool(true), Value::Null, Value::Null, Value::Int64(i)],
            })
            .collect();
        let batch = ExecBatch::new(rows_to_record_batch(&in_schema, &rows).unwrap());

        let part_expr = VecExpr::Case {
            operand: None,
            when_then: vec![(
                VecExpr::Column {
                    index: 0,
                    name: "flag".into(),
                    data_type: DataType::Bool,
                },
                VecExpr::Column {
                    index: 1,
                    name: "n".into(),
                    data_type: DataType::Int64,
                },
            )],
            else_expr: Some(Box::new(VecExpr::Column {
                index: 2,
                name: "s".into(),
                data_type: DataType::VarChar,
            })),
        };
        let id_expr = VecExpr::Column {
            index: 3,
            name: "id".into(),
            data_type: DataType::Int64,
        };

        let frame = WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        };
        let funcs = vec![VecWindowFunc {
            func: WindowFuncKind::RowNumber,
            args: vec![],
            frame,
            output_type: DataType::Int64,
        }];

        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win_dyn_part",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                in_schema,
                out_schema,
                vec![part_expr],
                vec![SortKeySpec {
                    expr: id_expr,
                    asc: true,
                    nulls_first: false,
                }],
                funcs,
                Arc::clone(&out_spool),
            )),
        );

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let mut out_rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut out_rows).unwrap();
        }
        assert_eq!(out_rows.len(), 64);

        let mut by_part: BTreeMap<OrdValue, Vec<(i64, i64)>> = BTreeMap::new();
        for r in out_rows {
            let key = match r[0] {
                Value::Bool(true) => OrdValue(r[1].clone()),
                Value::Bool(false) => OrdValue(r[2].clone()),
                _ => unreachable!(),
            };
            let Value::Int64(id) = r[3] else {
                unreachable!();
            };
            let Value::Int64(rn) = r[4] else {
                unreachable!();
            };
            by_part.entry(key).or_default().push((id, rn));
        }

        assert_eq!(by_part.len(), 5);
        let expected_counts = [
            (OrdValue(Value::Null), 12usize),
            (OrdValue(Value::Int64(0)), 13),
            (OrdValue(Value::Int64(1)), 13),
            (OrdValue(Value::VarChar("a".into())), 13),
            (OrdValue(Value::VarChar("b".into())), 13),
        ];
        for (key, expected_len) in expected_counts {
            let entries = by_part.get(&key).expect("missing partition");
            assert_eq!(entries.len(), expected_len, "wrong row count for {key:?}");
            for (pos, &(id, rn)) in entries.iter().enumerate() {
                assert_eq!(rn, (pos + 1) as i64);
                if pos > 0 {
                    assert!(entries[pos - 1].0 < id);
                }
            }
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn window_sink_and_partition_and_sort_reject_zero_col_batch_exceeding_u32_max() {
        use crate::exec::batch::zero_col_record_batch;

        let in_schema = arrow_schema_from_types(&[]);
        let out_schema = arrow_schema_from_types(&[("rn", DataType::Int64, false)]);
        let huge_rows = (u32::MAX as usize) + 1;
        let huge =
            ExecBatch::new(zero_col_record_batch(Arc::clone(&in_schema), huge_rows).unwrap());

        let part_err = partition_and_sort(&huge, &[], &[], &[], None).unwrap_err();
        assert!(
            matches!(part_err, Error::SqlExec(_)),
            "expected SqlExec error from partition_and_sort, got {part_err:?}"
        );

        let frame = WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        };
        let funcs = vec![VecWindowFunc {
            func: WindowFuncKind::RowNumber,
            args: vec![],
            frame,
            output_type: DataType::Int64,
        }];
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win_u32_overflow",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![huge])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                in_schema,
                out_schema,
                vec![],
                vec![],
                funcs,
                out_spool,
            )),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let win_err = execute_pipeline(&p, &ctx).unwrap_err();
        assert!(
            matches!(win_err, Error::SqlExec(_)),
            "expected SqlExec error from WindowSink, got {win_err:?}"
        );
    }

    #[test]
    fn window_sum_i64_avoids_spurious_intermediate_overflow_and_detects_true_overflow() {
        let in_schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("v", DataType::Int64, false),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("v", DataType::Int64, false),
            ("sum_prefix", DataType::Int64, true),
            ("sum_slide", DataType::Int64, true),
        ]);
        let col_k = VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        };
        let col_v = VecExpr::Column {
            index: 1,
            name: "v".into(),
            data_type: DataType::Int64,
        };

        let frames = [
            WindowFrameSpec {
                units: WindowFrameUnits::Range,
                start: WindowFrameBoundSpec::UnboundedPreceding,
                end: WindowFrameBoundSpec::CurrentRow,
            },
            WindowFrameSpec {
                units: WindowFrameUnits::Rows,
                start: WindowFrameBoundSpec::Preceding(2),
                end: WindowFrameBoundSpec::Following(2),
            },
        ];

        let vals = [i64::MAX, 1, -10];
        let perms = [
            [0usize, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        for perm in perms {
            let batches: Vec<ExecBatch> = perm
                .iter()
                .map(|&idx| {
                    ExecBatch::new(
                        rows_to_record_batch(
                            &in_schema,
                            &[vec![Value::Int64(1), Value::Int64(vals[idx])]],
                        )
                        .unwrap(),
                    )
                })
                .collect();
            for workers in [1usize, 4] {
                let out_spool = Arc::new(SpoolBuffer::new());
                let p = Pipeline::new(
                    "win_sum_i64_det",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                        batches.clone(),
                    )),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                        Arc::clone(&in_schema),
                        Arc::clone(&out_schema),
                        vec![],
                        vec![SortKeySpec {
                            expr: col_k.clone(),
                            asc: true,
                            nulls_first: false,
                        }],
                        vec![
                            VecWindowFunc {
                                func: WindowFuncKind::Sum,
                                args: vec![col_v.clone()],
                                frame: frames[0],
                                output_type: DataType::Int64,
                            },
                            VecWindowFunc {
                                func: WindowFuncKind::Sum,
                                args: vec![col_v.clone()],
                                frame: frames[1],
                                output_type: DataType::Int64,
                            },
                        ],
                        Arc::clone(&out_spool),
                    )),
                );
                let cfg = ExecutionConfig {
                    worker_threads: workers,
                    ..ExecutionConfig::default()
                };
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                execute_pipeline(&p, &ctx).unwrap();
                let mut rows = Vec::new();
                for b in out_spool.batches() {
                    b.append_rows(&mut rows).unwrap();
                }
                assert_eq!(rows.len(), 3);
                for r in rows {
                    assert_eq!(r[2], Value::Int64(i64::MAX - 9));
                    assert_eq!(r[3], Value::Int64(i64::MAX - 9));
                }
            }
        }

        // True frame overflow still returns Error::SqlExec.
        let ovf_batch = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::Int64(1), Value::Int64(i64::MAX)],
                    vec![Value::Int64(1), Value::Int64(i64::MAX)],
                    vec![Value::Int64(1), Value::Int64(-1)],
                ],
            )
            .unwrap(),
        );
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win_sum_i64_true_ovf",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![ovf_batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                Arc::clone(&in_schema),
                Arc::clone(&out_schema),
                vec![],
                vec![SortKeySpec {
                    expr: col_k,
                    asc: true,
                    nulls_first: false,
                }],
                vec![
                    VecWindowFunc {
                        func: WindowFuncKind::Sum,
                        args: vec![col_v.clone()],
                        frame: frames[0],
                        output_type: DataType::Int64,
                    },
                    VecWindowFunc {
                        func: WindowFuncKind::Sum,
                        args: vec![col_v],
                        frame: frames[1],
                        output_type: DataType::Int64,
                    },
                ],
                out_spool,
            )),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        assert!(matches!(execute_pipeline(&p, &ctx), Err(Error::SqlExec(_))));
    }

    #[test]
    fn window_large_rows_frame_bounds_do_not_overflow_or_wrap() {
        let in_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("x", DataType::Int64, false),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("x", DataType::Int64, false),
            ("suffix_sum", DataType::Int64, true),
            ("prefix_sum", DataType::Int64, true),
            ("empty_sum_foll", DataType::Int64, true),
            ("empty_cnt_foll", DataType::Int64, false),
            ("empty_cnt_star_foll", DataType::Int64, false),
            ("empty_sum_prec", DataType::Int64, true),
        ]);
        let batch = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::Int64(1), Value::Int64(10)],
                    vec![Value::Int64(2), Value::Int64(20)],
                    vec![Value::Int64(3), Value::Int64(30)],
                ],
            )
            .unwrap(),
        );
        let col_id = VecExpr::Column {
            index: 0,
            name: "id".into(),
            data_type: DataType::Int64,
        };
        let col_x = VecExpr::Column {
            index: 1,
            name: "x".into(),
            data_type: DataType::Int64,
        };

        let frame_suffix = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::CurrentRow,
            end: WindowFrameBoundSpec::Following(i64::MAX as u64),
        };
        let frame_prefix = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::Preceding(u64::MAX),
            end: WindowFrameBoundSpec::CurrentRow,
        };
        let frame_empty_following = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::Following(u64::MAX),
            end: WindowFrameBoundSpec::Following(u64::MAX),
        };
        let frame_empty_preceding = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::Preceding(u64::MAX),
            end: WindowFrameBoundSpec::Preceding(u64::MAX),
        };

        let funcs = vec![
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_x.clone()],
                frame: frame_suffix,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_x.clone()],
                frame: frame_prefix,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_x.clone()],
                frame: frame_empty_following,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Count,
                args: vec![col_x.clone()],
                frame: frame_empty_following,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::CountStar,
                args: vec![],
                frame: frame_empty_following,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_x],
                frame: frame_empty_preceding,
                output_type: DataType::Int64,
            },
        ];

        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win_large_bounds",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                in_schema,
                out_schema,
                vec![],
                vec![SortKeySpec {
                    expr: col_id,
                    asc: true,
                    nulls_first: false,
                }],
                funcs,
                Arc::clone(&out_spool),
            )),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(
            rows,
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(10),
                    Value::Int64(60),
                    Value::Int64(10),
                    Value::Null,
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Null,
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(20),
                    Value::Int64(50),
                    Value::Int64(30),
                    Value::Null,
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Null,
                ],
                vec![
                    Value::Int64(3),
                    Value::Int64(30),
                    Value::Int64(30),
                    Value::Int64(60),
                    Value::Null,
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Null,
                ],
            ]
        );
    }

    #[test]
    fn window_lag_lead_evaluates_fallible_args_lazily() {
        use crate::sql::expr::BinaryOp;

        let in_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("x", DataType::Int64, false),
            ("y", DataType::Int64, false),
            ("z", DataType::Int64, false),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("x", DataType::Int64, false),
            ("y", DataType::Int64, false),
            ("z", DataType::Int64, false),
            ("lag_def_lazy", DataType::Int64, true),
            ("lag_zero_off", DataType::Int64, true),
            ("lag_null_off", DataType::Int64, true),
            ("lag_val_lazy", DataType::Int64, true),
            ("lead_val_lazy", DataType::Int64, true),
        ]);

        // Row 0: x=10, y=2 (used by LAG default 100/y -> 50), z=0 (never targeted by LEAD(100/z, 1, 0))
        // Row 1: x=0 (never targeted by LAG(100/x, 1, 0)), y=0 (never used by LAG default), z=5
        let batch = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![
                        Value::Int64(1),
                        Value::Int64(10),
                        Value::Int64(2),
                        Value::Int64(0),
                    ],
                    vec![
                        Value::Int64(2),
                        Value::Int64(0),
                        Value::Int64(0),
                        Value::Int64(5),
                    ],
                ],
            )
            .unwrap(),
        );

        let col_id = VecExpr::Column {
            index: 0,
            name: "id".into(),
            data_type: DataType::Int64,
        };
        let col_x = VecExpr::Column {
            index: 1,
            name: "x".into(),
            data_type: DataType::Int64,
        };
        let col_y = VecExpr::Column {
            index: 2,
            name: "y".into(),
            data_type: DataType::Int64,
        };
        let col_z = VecExpr::Column {
            index: 3,
            name: "z".into(),
            data_type: DataType::Int64,
        };
        let div_100_by = |denom: VecExpr| VecExpr::Binary {
            left: Box::new(VecExpr::Literal(Value::Int64(100))),
            op: BinaryOp::Div,
            right: Box::new(denom),
        };
        let div_1_by_0 = VecExpr::Binary {
            left: Box::new(VecExpr::Literal(Value::Int64(1))),
            op: BinaryOp::Div,
            right: Box::new(VecExpr::Literal(Value::Int64(0))),
        };
        let default_frame = WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        };

        let funcs = vec![
            // LAG(x, 1, 100 / y): row 0 -> 100/2 = 50, row 1 -> x[0] = 10 (skips 100/0!)
            VecWindowFunc {
                func: WindowFuncKind::Lag,
                args: vec![
                    col_x.clone(),
                    VecExpr::Literal(Value::Int64(1)),
                    div_100_by(col_y),
                ],
                frame: default_frame,
                output_type: DataType::Int64,
            },
            // LAG(x, 0, 1 / 0): offset 0 never needs default!
            VecWindowFunc {
                func: WindowFuncKind::Lag,
                args: vec![
                    col_x.clone(),
                    VecExpr::Literal(Value::Int64(0)),
                    div_1_by_0.clone(),
                ],
                frame: default_frame,
                output_type: DataType::Int64,
            },
            // LAG(x, NULL, 1 / 0): NULL offset returns NULL without evaluating default!
            VecWindowFunc {
                func: WindowFuncKind::Lag,
                args: vec![col_x.clone(), VecExpr::Literal(Value::Null), div_1_by_0],
                frame: default_frame,
                output_type: DataType::Int64,
            },
            // LAG(100 / x, 1, 0): last row has x = 0, never targeted!
            VecWindowFunc {
                func: WindowFuncKind::Lag,
                args: vec![
                    div_100_by(col_x),
                    VecExpr::Literal(Value::Int64(1)),
                    VecExpr::Literal(Value::Int64(0)),
                ],
                frame: default_frame,
                output_type: DataType::Int64,
            },
            // LEAD(100 / z, 1, 0): first row has z = 0, never targeted!
            VecWindowFunc {
                func: WindowFuncKind::Lead,
                args: vec![
                    div_100_by(col_z),
                    VecExpr::Literal(Value::Int64(1)),
                    VecExpr::Literal(Value::Int64(0)),
                ],
                frame: default_frame,
                output_type: DataType::Int64,
            },
        ];

        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win_lag_lead_lazy",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                in_schema,
                out_schema,
                vec![],
                vec![SortKeySpec {
                    expr: col_id,
                    asc: true,
                    nulls_first: false,
                }],
                funcs,
                Arc::clone(&out_spool),
            )),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_spool.batches() {
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(
            rows,
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(10),
                    Value::Int64(2),
                    Value::Int64(0),
                    Value::Int64(50),
                    Value::Int64(10),
                    Value::Null,
                    Value::Int64(0),
                    Value::Int64(20),
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(0),
                    Value::Int64(0),
                    Value::Int64(5),
                    Value::Int64(10),
                    Value::Int64(0),
                    Value::Null,
                    Value::Int64(10),
                    Value::Int64(0),
                ],
            ]
        );
    }

    #[test]
    fn window_frame_functions_evaluate_fallible_args_lazily() {
        use crate::sql::expr::BinaryOp;

        let in_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("x", DataType::Int64, false),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("x", DataType::Int64, false),
            ("fv", DataType::Int64, true),
            ("lv", DataType::Int64, true),
            ("s", DataType::Int64, true),
            ("a", DataType::Float64, true),
            ("c", DataType::Int64, false),
            ("mn", DataType::Int64, true),
            ("mx", DataType::Int64, true),
        ]);

        let col_id = VecExpr::Column {
            index: 0,
            name: "id".into(),
            data_type: DataType::Int64,
        };
        let col_x = VecExpr::Column {
            index: 1,
            name: "x".into(),
            data_type: DataType::Int64,
        };
        let div_100_by_x = VecExpr::Binary {
            left: Box::new(VecExpr::Literal(Value::Int64(100))),
            op: BinaryOp::Div,
            right: Box::new(col_x),
        };

        let make_funcs = |frame: WindowFrameSpec| {
            vec![
                VecWindowFunc {
                    func: WindowFuncKind::FirstValue,
                    args: vec![div_100_by_x.clone()],
                    frame,
                    output_type: DataType::Int64,
                },
                VecWindowFunc {
                    func: WindowFuncKind::LastValue,
                    args: vec![div_100_by_x.clone()],
                    frame,
                    output_type: DataType::Int64,
                },
                VecWindowFunc {
                    func: WindowFuncKind::Sum,
                    args: vec![div_100_by_x.clone()],
                    frame,
                    output_type: DataType::Int64,
                },
                VecWindowFunc {
                    func: WindowFuncKind::Avg,
                    args: vec![div_100_by_x.clone()],
                    frame,
                    output_type: DataType::Float64,
                },
                VecWindowFunc {
                    func: WindowFuncKind::Count,
                    args: vec![div_100_by_x.clone()],
                    frame,
                    output_type: DataType::Int64,
                },
                VecWindowFunc {
                    func: WindowFuncKind::Min,
                    args: vec![div_100_by_x.clone()],
                    frame,
                    output_type: DataType::Int64,
                },
                VecWindowFunc {
                    func: WindowFuncKind::Max,
                    args: vec![div_100_by_x.clone()],
                    frame,
                    output_type: DataType::Int64,
                },
            ]
        };

        let run_case = |input_rows: &[Vec<Value>], frame: WindowFrameSpec| -> Vec<Vec<Value>> {
            let batch = ExecBatch::new(rows_to_record_batch(&in_schema, input_rows).unwrap());
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "win_frame_lazy",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                    Arc::clone(&in_schema),
                    Arc::clone(&out_schema),
                    vec![],
                    vec![SortKeySpec {
                        expr: col_id.clone(),
                        asc: true,
                        nulls_first: false,
                    }],
                    make_funcs(frame),
                    Arc::clone(&out_spool),
                )),
            );
            let cfg = ExecutionConfig::default();
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipeline(&p, &ctx).unwrap();
            let mut rows = Vec::new();
            for b in out_spool.batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows
        };

        // Case 1: Empty frames on all rows (`ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING`) with x = 0.
        let empty_frame = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::Following(2),
            end: WindowFrameBoundSpec::Following(3),
        };
        let empty_rows = run_case(
            &[
                vec![Value::Int64(1), Value::Int64(0)],
                vec![Value::Int64(2), Value::Int64(0)],
            ],
            empty_frame,
        );
        assert_eq!(
            empty_rows,
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                ],
            ]
        );

        // Case 2: `ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING` excludes row 0 (where x = 0).
        let next_only_frame = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::Following(1),
            end: WindowFrameBoundSpec::Following(1),
        };
        let next_rows = run_case(
            &[
                vec![Value::Int64(1), Value::Int64(0)],
                vec![Value::Int64(2), Value::Int64(5)],
            ],
            next_only_frame,
        );
        assert_eq!(
            next_rows,
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(0),
                    Value::Int64(20),
                    Value::Int64(20),
                    Value::Int64(20),
                    Value::Float64(20.0),
                    Value::Int64(1),
                    Value::Int64(20),
                    Value::Int64(20),
                ],
                vec![
                    Value::Int64(2),
                    Value::Int64(5),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Int64(0),
                    Value::Null,
                    Value::Null,
                ],
            ]
        );

        // Case 3: `FIRST_VALUE(100 / x)` over `UNBOUNDED PRECEDING AND CURRENT ROW` only ever
        // reads row 0 (x = 5), so row 1 (x = 0) is never evaluated.
        let fv_out_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("x", DataType::Int64, false),
            ("fv", DataType::Int64, true),
        ]);
        let fv_batch = ExecBatch::new(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::Int64(1), Value::Int64(5)],
                    vec![Value::Int64(2), Value::Int64(0)],
                ],
            )
            .unwrap(),
        );
        let fv_spool = Arc::new(SpoolBuffer::new());
        let fv_p = Pipeline::new(
            "win_fv_lazy",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![fv_batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                in_schema,
                fv_out_schema,
                vec![],
                vec![SortKeySpec {
                    expr: col_id,
                    asc: true,
                    nulls_first: false,
                }],
                vec![VecWindowFunc {
                    func: WindowFuncKind::FirstValue,
                    args: vec![div_100_by_x],
                    frame: WindowFrameSpec {
                        units: WindowFrameUnits::Rows,
                        start: WindowFrameBoundSpec::UnboundedPreceding,
                        end: WindowFrameBoundSpec::CurrentRow,
                    },
                    output_type: DataType::Int64,
                }],
                Arc::clone(&fv_spool),
            )),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&fv_p, &ctx).unwrap();
        let mut fv_rows = Vec::new();
        for b in fv_spool.batches() {
            b.append_rows(&mut fv_rows).unwrap();
        }
        assert_eq!(
            fv_rows,
            vec![
                vec![Value::Int64(1), Value::Int64(5), Value::Int64(20)],
                vec![Value::Int64(2), Value::Int64(0), Value::Int64(20)],
            ]
        );
    }

    #[test]
    fn window_sink_respects_cancellation() {
        use std::sync::atomic::Ordering as AtomicOrdering;

        struct CancelAfterOneOp {
            fired: AtomicBool,
        }
        impl crate::exec::pipeline::VectorizedOp for CancelAfterOneOp {
            type LocalState = ();
            fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
                Ok(())
            }
            fn process(
                &self,
                batch: ExecBatch,
                _local: &mut (),
                ctx: &ExecContext<'_>,
                emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
            ) -> Result<bool> {
                if !self.fired.swap(true, AtomicOrdering::Relaxed) {
                    ctx.cancel();
                }
                emit(batch)
            }
        }

        let in_schema = arrow_schema_from_types(&[("id", DataType::Int64, false)]);
        let out_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("rn", DataType::Int64, false),
        ]);
        let col_id = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "id".into(),
            data_type: DataType::Int64,
        });
        let order_by = vec![SortKeySpec {
            expr: col_id,
            asc: true,
            nulls_first: false,
        }];
        let funcs = vec![VecWindowFunc {
            func: WindowFuncKind::RowNumber,
            args: vec![],
            frame: WindowFrameSpec {
                units: WindowFrameUnits::Rows,
                start: WindowFrameBoundSpec::UnboundedPreceding,
                end: WindowFrameBoundSpec::CurrentRow,
            },
            output_type: DataType::Int64,
        }];
        let batch = ExecBatch::new(
            rows_to_record_batch(&in_schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]])
                .unwrap(),
        );

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let live_flag = AtomicBool::new(false);
        let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
        let cancel_flag = AtomicBool::new(true);
        let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

        let out = Arc::new(SpoolBuffer::new());
        let sink = WindowSink::new(
            Arc::clone(&in_schema),
            Arc::clone(&out_schema),
            vec![],
            order_by.clone(),
            funcs.clone(),
            Arc::clone(&out),
        );

        let mut local = sink.init_local(&live_ctx).unwrap();
        assert!(matches!(
            sink.consume(batch.clone(), &mut local, &cancel_ctx),
            Err(Error::Cancelled)
        ));
        sink.consume(batch.clone(), &mut local, &live_ctx).unwrap();
        assert!(matches!(
            sink.combine(local, &cancel_ctx),
            Err(Error::Cancelled)
        ));
        assert!(sink.shared.lock().unwrap().staged.is_empty());

        let mut local2 = sink.init_local(&live_ctx).unwrap();
        sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
        sink.combine(local2, &live_ctx).unwrap();
        assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
        assert!(sink.shared.lock().unwrap().staged.is_empty());
        assert!(out.batches().is_empty());

        let mid_out = Arc::new(SpoolBuffer::new());
        let mid_flag = AtomicBool::new(false);
        let mid_ctx = ExecContext::for_test(&[], &cfg, &stats, &mid_flag);
        let p = Pipeline::new(
            "window_mid_cancel",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                batch.clone(),
                batch,
            ])),
            vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                fired: AtomicBool::new(false),
            })],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                in_schema,
                out_schema,
                vec![],
                order_by,
                funcs,
                Arc::clone(&mid_out),
            )),
        );
        assert!(matches!(
            execute_pipeline(&p, &mid_ctx),
            Err(Error::Cancelled)
        ));
        assert!(mid_out.batches().is_empty());
    }

    fn replay_window_test(
        batches: &[ExecBatch],
        funcs: Vec<VecWindowFunc>,
        order_by: Vec<SortKeySpec>,
        memory_limit_bytes: usize,
        spilled: bool,
    ) -> Result<Vec<(Vec<Value>, i64)>> {
        let input = batches[0].batch.schema();
        let mut fields = input.fields().to_vec();
        fields.extend(funcs.iter().enumerate().map(|(i, wf)| {
            Arc::new(arrow_schema::Field::new(
                format!("window_{i}"),
                wf.output_type.to_arrow_type(),
                true,
            ))
        }));
        let output = Arc::new(SpoolBuffer::new());
        let sink = WindowSink::new(
            input,
            Arc::new(arrow_schema::Schema::new(fields)),
            vec![],
            order_by,
            funcs,
            Arc::clone(&output),
        );
        let cfg = ExecutionConfig {
            memory_limit_bytes,
            target_batch_size: 128,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        if spilled {
            output.spill_output();
            let mut runs = Vec::new();
            for batch in batches.chunks(4) {
                let mut run = SequentialSpillRuns::default();
                for block in batch {
                    run.append(block, "test_window_run", &ctx)?;
                }
                runs.extend(run.finish(&ctx)?);
            }
            assert!(runs.len() > 1);
            assert!(runs[0].block_count() > 1);
            sink.eval_and_emit_spilled_partition(&runs, &ctx)?;
        } else {
            let (batch, memory) = sink.prepare_ram_window(batches, true, &ctx)?;
            sink.emit_ram_window(batch, memory, &ctx)?;
        }
        output.seal_checked(&ctx)?;
        let source = SpoolSource::new_ordered(output);
        let mut local = source.init_local(&ctx)?;
        let mut out = Vec::new();
        while let Some(batch) = source.next_batch(&mut local, &ctx)? {
            let mut rows = Vec::new();
            batch.append_rows(&mut rows)?;
            out.extend(
                rows.into_iter()
                    .zip(batch.weights_slice().unwrap().iter().copied()),
            );
        }
        Ok(out)
    }

    fn replay_window_batches(
        row_count: usize,
        defs: &[(&str, DataType, bool)],
        row: impl Fn(usize) -> Vec<Value>,
    ) -> Vec<ExecBatch> {
        let schema = arrow_schema_from_types(defs);
        (0..row_count)
            .collect::<Vec<_>>()
            .chunks(128)
            .map(|indices| {
                let rows = indices.iter().copied().map(&row).collect::<Vec<_>>();
                ExecBatch::with_weights(
                    rows_to_record_batch(&schema, &rows).unwrap(),
                    Int64Array::from_iter_values(
                        indices.iter().map(|&i| if i % 2 == 0 { -2 } else { 3 }),
                    ),
                )
                .unwrap()
            })
            .collect()
    }

    fn window_col(index: usize, data_type: DataType) -> VecExpr {
        VecExpr::Column {
            index,
            name: format!("column_{index}"),
            data_type,
        }
    }

    fn window_rows_frame(
        start: WindowFrameBoundSpec,
        end: WindowFrameBoundSpec,
    ) -> WindowFrameSpec {
        WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start,
            end,
        }
    }

    #[test]
    fn spilled_window_replays_one_peer_larger_than_memory_limit() {
        use WindowFrameBoundSpec::{CurrentRow, UnboundedPreceding};
        use WindowFuncKind::*;

        let batches = replay_window_batches(
            1025,
            &[
                ("ord", DataType::Int64, false),
                ("payload", DataType::VarChar, false),
            ],
            |i| {
                vec![
                    Value::Int64(1),
                    Value::VarChar(format!("{i:04}{}", "x".repeat(600))),
                ]
            },
        );
        let funcs = vec![
            VecWindowFunc {
                func: CountStar,
                args: vec![],
                frame: WindowFrameSpec {
                    units: WindowFrameUnits::Range,
                    start: UnboundedPreceding,
                    end: CurrentRow,
                },
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: RowNumber,
                args: vec![],
                frame: window_rows_frame(UnboundedPreceding, CurrentRow),
                output_type: DataType::Int64,
            },
        ];
        let order = vec![SortKeySpec {
            expr: window_col(0, DataType::Int64),
            asc: true,
            nulls_first: false,
        }];
        assert!(crate::exec::pipeline::sort::batch_bytes(&batches) > 256 * 1024);
        let actual =
            replay_window_test(&batches, funcs.clone(), order.clone(), 256 * 1024, true).unwrap();
        let expected = replay_window_test(&batches, funcs, order, 16 * 1024 * 1024, false).unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn spilled_window_bounded_frames_and_large_offsets_match_ram() {
        use WindowFrameBoundSpec::{CurrentRow, Following, Preceding};
        use WindowFuncKind::*;

        let batches = replay_window_batches(5_003, &[("x", DataType::Float64, true)], |i| {
            vec![match i % 5 {
                0 => Value::Float64(1.0e16),
                1 => Value::Float64(-1.0e16),
                2 => Value::Float64(-0.0),
                3 => Value::Float64(1.0),
                _ => Value::Null,
            }]
        });
        let arg = window_col(0, DataType::Float64);
        let frame = window_rows_frame(Preceding(2), Following(3));
        let mut funcs = vec![
            VecWindowFunc {
                func: CountStar,
                args: vec![],
                frame,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: Count,
                args: vec![arg.clone()],
                frame: window_rows_frame(Following(2), Following(4)),
                output_type: DataType::Int64,
            },
        ];
        funcs.extend(
            [Sum, Avg, Min, Max, FirstValue, LastValue].map(|func| VecWindowFunc {
                func,
                args: vec![arg.clone()],
                frame,
                output_type: DataType::Float64,
            }),
        );
        funcs.extend([Lag, Lead].map(|func| VecWindowFunc {
            func,
            args: vec![arg.clone(), VecExpr::Literal(Value::Int64(4_201))],
            frame: window_rows_frame(CurrentRow, CurrentRow),
            output_type: DataType::Float64,
        }));
        let ram =
            replay_window_test(&batches, funcs.clone(), vec![], 4 * 1024 * 1024, false).unwrap();
        let spill = replay_window_test(&batches, funcs, vec![], 256 * 1024, true).unwrap();
        assert_eq!(spill, ram);
        for ((left, _), (right, _)) in spill.iter().zip(&ram) {
            for (left, right) in left.iter().zip(right) {
                if let (Value::Float64(left), Value::Float64(right)) = (left, right) {
                    assert_eq!(left.to_bits(), right.to_bits());
                }
            }
        }
    }

    #[test]
    fn spilled_window_evaluates_only_selected_operands_and_preserves_peers() {
        use crate::sql::expr::BinaryOp;
        use WindowFrameBoundSpec::{CurrentRow, Following, UnboundedFollowing, UnboundedPreceding};
        use WindowFuncKind::*;

        const N: usize = 1_027;
        let batches = replay_window_batches(
            N,
            &[
                ("peer", DataType::Int64, false),
                ("first", DataType::Int64, false),
                ("last", DataType::Int64, false),
                ("lag", DataType::Int64, false),
                ("default", DataType::Int64, false),
                ("offset", DataType::Int64, true),
            ],
            |i| {
                vec![
                    Value::Int64((i / 133) as i64),
                    Value::Int64(if i == 0 { 4 } else { 0 }),
                    Value::Int64(if (i + 1) % 133 == 0 || i + 1 == N {
                        5
                    } else {
                        0
                    }),
                    Value::Int64(if i + 1 == N { 0 } else { 2 }),
                    Value::Int64(if i == 0 { 10 } else { 0 }),
                    if i % 2 == 0 && i > 0 {
                        Value::Null
                    } else {
                        Value::Int64(1)
                    },
                ]
            },
        );
        let div = |i| VecExpr::Binary {
            left: Box::new(VecExpr::Literal(Value::Int64(100))),
            op: BinaryOp::Div,
            right: Box::new(window_col(i, DataType::Int64)),
        };
        let rows = window_rows_frame(UnboundedPreceding, CurrentRow);
        let range = WindowFrameSpec {
            units: WindowFrameUnits::Range,
            ..rows
        };
        let whole = window_rows_frame(UnboundedPreceding, UnboundedFollowing);
        let wf = |func, args, frame| VecWindowFunc {
            func,
            args,
            frame,
            output_type: DataType::Int64,
        };
        let order_by = vec![SortKeySpec {
            expr: window_col(0, DataType::Int64),
            asc: true,
            nulls_first: false,
        }];
        for (funcs, order_by) in [
            (vec![wf(FirstValue, vec![div(1)], range)], order_by.clone()),
            (
                vec![
                    wf(FirstValue, vec![div(1)], rows),
                    wf(FirstValue, vec![div(1)], whole),
                    wf(LastValue, vec![div(2)], whole),
                    wf(LastValue, vec![div(2)], range),
                    wf(Rank, vec![], range),
                    wf(DenseRank, vec![], range),
                    wf(
                        Lag,
                        vec![div(3), window_col(5, DataType::Int64), div(4)],
                        rows,
                    ),
                    wf(
                        Lead,
                        vec![div(4), VecExpr::Literal(Value::Null), div(4)],
                        rows,
                    ),
                    wf(
                        Lag,
                        vec![div(3), VecExpr::Literal(Value::Int64(1)), div(4)],
                        rows,
                    ),
                ],
                order_by,
            ),
            (
                vec![wf(Rank, vec![], rows), wf(DenseRank, vec![], rows)],
                vec![],
            ),
        ] {
            let ram = replay_window_test(
                &batches,
                funcs.clone(),
                order_by.clone(),
                1024 * 1024,
                false,
            )
            .unwrap();
            let spill = replay_window_test(&batches, funcs, order_by, 256 * 1024, true).unwrap();
            assert_eq!(spill, ram);
        }
        // A selected divide still raises the execution error.
        let funcs = vec![wf(
            FirstValue,
            vec![div(4)],
            window_rows_frame(Following(1), Following(1)),
        )];
        for spilled in [false, true] {
            assert!(matches!(
                replay_window_test(&batches, funcs.clone(), vec![], 256 * 1024, spilled),
                Err(Error::SqlExec(_))
            ));
        }
    }

    #[test]
    fn spilled_window_rejects_an_active_frame_that_exceeds_the_budget() {
        use WindowFrameBoundSpec::{Following, Preceding};
        let batches = replay_window_batches(3_001, &[("x", DataType::Int64, false)], |i| {
            vec![Value::Int64(i as i64)]
        });
        let sum = |bound| VecWindowFunc {
            func: WindowFuncKind::Sum,
            args: vec![window_col(0, DataType::Int64)],
            frame: window_rows_frame(Preceding(bound), Following(bound)),
            output_type: DataType::Int64,
        };
        let ordered = vec![];
        assert!(
            replay_window_test(&batches, vec![sum(2)], ordered.clone(), 64 * 1024, true).is_ok()
        );
        assert!(matches!(
            replay_window_test(&batches, vec![sum(3_000)], ordered, 64 * 1024, true),
            Err(Error::MemoryLimitExceeded { .. })
        ));
    }

    #[test]
    fn oversized_raw_window_preserves_weights_across_spill_runs() {
        const BATCH_ROWS: i64 = 2_500;
        const BATCH_COUNT: i64 = 4;
        let input_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("value", DataType::Int64, true),
        ]);
        let output_schema = arrow_schema_from_types(&[
            ("id", DataType::Int64, false),
            ("value", DataType::Int64, true),
            ("row_number", DataType::Int64, false),
            ("count", DataType::Int64, false),
        ]);
        let frame = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::UnboundedFollowing,
        };
        let funcs: Vec<_> = [WindowFuncKind::RowNumber, WindowFuncKind::CountStar]
            .into_iter()
            .map(|func| VecWindowFunc {
                func,
                args: vec![],
                frame,
                output_type: DataType::Int64,
            })
            .collect();
        let cfg = ExecutionConfig {
            memory_limit_bytes: 512 * 1024,
            spill_trigger_ratio: 0.05,
            worker_threads: 1,
            target_batch_size: 512,
            ..ExecutionConfig::default()
        };

        for starts_weighted in [Some(false), Some(true), None] {
            let weight = |id: i64| {
                let even_batch = (id / BATCH_ROWS) % 2 == 0;
                starts_weighted
                    .filter(|&first| first == even_batch)
                    .map(|_| if id % 2 == 0 { -3 } else { 2 })
            };
            let value = |id: i64| {
                if (id / BATCH_ROWS) % 2 == 1 && id % 3 == 0 {
                    Value::Null
                } else {
                    Value::Int64(-id)
                }
            };
            let batches = (0..BATCH_COUNT)
                .map(|i| {
                    let schema = arrow_schema_from_types(&[
                        ("id", DataType::Int64, false),
                        ("value", DataType::Int64, i % 2 == 1),
                    ]);
                    let ids = (i * BATCH_ROWS)..((i + 1) * BATCH_ROWS);
                    let rows: Vec<_> = ids
                        .clone()
                        .map(|id| vec![Value::Int64(id), value(id)])
                        .collect();
                    let batch = rows_to_record_batch(&schema, &rows).unwrap();
                    if weight(ids.start).is_some() {
                        let weights =
                            Int64Array::from_iter_values(ids.map(|id| weight(id).unwrap()));
                        ExecBatch::with_weights(batch, weights).unwrap()
                    } else {
                        ExecBatch::new(batch)
                    }
                })
                .collect();
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            let out = Arc::new(SpoolBuffer::new());
            let pipeline = Pipeline::new(
                "window_oversized_raw",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(batches)),
                vec![],
                crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                    Arc::clone(&input_schema),
                    Arc::clone(&output_schema),
                    vec![],
                    vec![],
                    funcs.clone(),
                    Arc::clone(&out),
                )),
            );
            execute_pipeline(&pipeline, &ctx).unwrap();
            assert!(out.is_spilled());
            // Each input batch makes one run. The oversized partition and output spill too.
            assert!(stats.snapshot().spill_files_created >= BATCH_COUNT as u64 + 2);

            let source = SpoolSource::new_ordered(Arc::clone(&out));
            let mut local = source.init_local(&ctx).unwrap();
            let mut id = 0;
            let total = BATCH_ROWS * BATCH_COUNT;
            while let Some(batch) = source.next_batch(&mut local, &ctx).unwrap() {
                let mut rows = Vec::new();
                batch.append_rows(&mut rows).unwrap();
                for (idx, row) in rows.into_iter().enumerate() {
                    assert_eq!(
                        row,
                        vec![
                            Value::Int64(id),
                            value(id),
                            Value::Int64(id + 1),
                            Value::Int64(total)
                        ],
                    );
                    assert_eq!(
                        batch.weights_slice().map(|weights| weights[idx]),
                        weight(id)
                    );
                    id += 1;
                }
            }
            assert_eq!(id, total);
            drop(source);
            drop(pipeline);
            drop(out);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }

    #[test]
    fn window_sink_preserves_zset_weights_lockstep_across_reorder_and_chunks() {
        let in_schema = arrow_schema_from_types(&[
            ("grp", DataType::Int64, false),
            ("k", DataType::Int64, false),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("grp", DataType::Int64, false),
            ("k", DataType::Int64, false),
            ("rn", DataType::Int64, false),
        ]);
        let col_grp = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "grp".into(),
            data_type: DataType::Int64,
        });
        let col_k = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 1,
            name: "k".into(),
            data_type: DataType::Int64,
        });

        // Unsorted across partitions and keys so `reorder_batch` actually permutes rows,
        // mixing a weighted batch (negative and multiplicity weights) with an unweighted batch (+1).
        let b_weighted = ExecBatch::with_weights(
            rows_to_record_batch(
                &in_schema,
                &[
                    vec![Value::Int64(2), Value::Int64(20)],
                    vec![Value::Int64(1), Value::Int64(30)],
                    vec![Value::Int64(2), Value::Int64(10)],
                    vec![Value::Int64(1), Value::Int64(10)],
                ],
            )
            .unwrap(),
            Int64Array::from(vec![-2i64, 4, 3, -5]),
        )
        .unwrap();
        let b_unweighted = ExecBatch::new(
            rows_to_record_batch(&in_schema, &[vec![Value::Int64(1), Value::Int64(20)]]).unwrap(),
        );

        let funcs = vec![VecWindowFunc {
            func: WindowFuncKind::RowNumber,
            args: vec![],
            frame: WindowFrameSpec {
                units: WindowFrameUnits::Rows,
                start: WindowFrameBoundSpec::UnboundedPreceding,
                end: WindowFrameBoundSpec::CurrentRow,
            },
            output_type: DataType::Int64,
        }];
        let order_by = vec![SortKeySpec {
            expr: col_k,
            asc: true,
            nulls_first: false,
        }];

        let cfg = ExecutionConfig {
            worker_threads: 1,
            target_batch_size: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let out = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "window_weighted",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                b_weighted,
                b_unweighted.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                Arc::clone(&in_schema),
                Arc::clone(&out_schema),
                vec![col_grp.clone()],
                order_by.clone(),
                funcs.clone(),
                Arc::clone(&out),
            )),
        );
        execute_pipeline(&p, &ctx).unwrap();

        assert!(out.batches().len() >= 3, "output should be chunked");
        let mut got = Vec::new();
        for b in out.batches() {
            let ws = b.weights_slice().expect("WindowSink must preserve weights");
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            assert_eq!(rows.len(), ws.len());
            for (row, &w) in rows.into_iter().zip(ws.iter()) {
                let Value::Int64(grp) = row[0] else {
                    unreachable!()
                };
                let Value::Int64(k) = row[1] else {
                    unreachable!()
                };
                let Value::Int64(rn) = row[2] else {
                    unreachable!()
                };
                got.push((grp, k, rn, w));
            }
        }
        assert_eq!(
            got,
            vec![
                (1, 10, 1, -5),
                (1, 20, 2, 1),
                (1, 30, 3, 4),
                (2, 10, 1, 3),
                (2, 20, 2, -2),
            ]
        );

        // Unweighted inputs keep `weights: None` (zero overhead fast path).
        let unw_out = Arc::new(SpoolBuffer::new());
        let p_unw = Pipeline::new(
            "window_unweighted",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![b_unweighted])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                in_schema,
                out_schema,
                vec![col_grp],
                order_by,
                funcs,
                Arc::clone(&unw_out),
            )),
        );
        execute_pipeline(&p_unw, &ctx).unwrap();
        for b in unw_out.batches() {
            assert!(b.weights.is_none());
        }
    }

    #[test]
    fn window_sink_handles_zero_column_zero_func_batch_without_panicking() {
        let empty_schema = arrow_schema_from_types(&[]);
        let batch = ExecBatch::new(zero_col_record_batch(Arc::clone(&empty_schema), 5).unwrap());
        let out_spool = Arc::new(SpoolBuffer::new());
        let p = Pipeline::new(
            "win_zero_col_zero_func",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                Arc::clone(&empty_schema),
                Arc::clone(&empty_schema),
                vec![],
                vec![],
                vec![],
                Arc::clone(&out_spool),
            )),
        );
        let cfg = ExecutionConfig {
            target_batch_size: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipeline(&p, &ctx).unwrap();

        let total_rows: usize = out_spool.batches().iter().map(ExecBatch::num_rows).sum();
        assert_eq!(total_rows, 5);
        assert_eq!(out_spool.batches().len(), 3);
    }

    #[test]
    fn window_sink_validates_frame_arity_and_output_type_invariants() {
        let in_schema = arrow_schema_from_types(&[("x", DataType::Int64, false)]);
        let out_schema =
            arrow_schema_from_types(&[("x", DataType::Int64, false), ("w", DataType::Int64, true)]);
        let col_x = VecExpr::Column {
            index: 0,
            name: "x".into(),
            data_type: DataType::Int64,
        };
        let batch =
            ExecBatch::new(rows_to_record_batch(&in_schema, &[vec![Value::Int64(1)]]).unwrap());
        let default_frame = WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        };

        let run = |wf: VecWindowFunc, out_s: SchemaRef| -> Result<()> {
            let p = Pipeline::new(
                "win_invalid",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                    Arc::clone(&in_schema),
                    out_s,
                    vec![],
                    vec![],
                    vec![wf],
                    Arc::new(SpoolBuffer::new()),
                )),
            );
            let cfg = ExecutionConfig::default();
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipeline(&p, &ctx)
        };

        // 1. RANGE numeric PRECEDING/FOLLOWING rejected as Unsupported.
        assert!(matches!(
            run(
                VecWindowFunc {
                    func: WindowFuncKind::Sum,
                    args: vec![col_x.clone()],
                    frame: WindowFrameSpec {
                        units: WindowFrameUnits::Range,
                        start: WindowFrameBoundSpec::Preceding(1),
                        end: WindowFrameBoundSpec::CurrentRow,
                    },
                    output_type: DataType::Int64,
                },
                Arc::clone(&out_schema),
            ),
            Err(Error::Unsupported(_))
        ));

        // 2. Empty args for SUM / LAG rejected as InvalidSchema (no panic).
        assert!(matches!(
            run(
                VecWindowFunc {
                    func: WindowFuncKind::Sum,
                    args: vec![],
                    frame: default_frame,
                    output_type: DataType::Int64,
                },
                Arc::clone(&out_schema),
            ),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            run(
                VecWindowFunc {
                    func: WindowFuncKind::Lag,
                    args: vec![],
                    frame: default_frame,
                    output_type: DataType::Int64,
                },
                Arc::clone(&out_schema),
            ),
            Err(Error::InvalidSchema(_))
        ));

        // 3. Mismatched output_type (Int32 / Float32 for SUM) rejected as InvalidSchema.
        assert!(matches!(
            run(
                VecWindowFunc {
                    func: WindowFuncKind::Sum,
                    args: vec![col_x.clone()],
                    frame: default_frame,
                    output_type: DataType::Int32,
                },
                Arc::clone(&out_schema),
            ),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            run(
                VecWindowFunc {
                    func: WindowFuncKind::Sum,
                    args: vec![col_x],
                    frame: default_frame,
                    output_type: DataType::Float32,
                },
                out_schema,
            ),
            Err(Error::InvalidSchema(_))
        ));
    }

    #[test]
    fn window_unsorted_multi_partition_all_13_funcs_range_rows_empty_and_parallel_parity() {
        let in_schema = arrow_schema_from_types(&[
            ("part", DataType::VarChar, true),
            ("ord", DataType::Int64, false),
            ("vi", DataType::Int64, true),
            ("vu", DataType::UInt64, true),
            ("vf", DataType::Float64, true),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("part", DataType::VarChar, true),
            ("ord", DataType::Int64, false),
            ("vi", DataType::Int64, true),
            ("vu", DataType::UInt64, true),
            ("vf", DataType::Float64, true),
            ("rn", DataType::Int64, false),
            ("rk", DataType::Int64, false),
            ("drk", DataType::Int64, false),
            ("lag_no_def", DataType::Int64, true),
            ("lag_with_def", DataType::Int64, true),
            ("lead_no_def", DataType::Int64, true),
            ("lead_with_def", DataType::Int64, true),
            ("fv_slide", DataType::Int64, true),
            ("lv_range", DataType::Int64, true),
            ("cnt_star_range", DataType::Int64, false),
            ("cnt_star_empty", DataType::Int64, false),
            ("cnt_vi_slide", DataType::Int64, false),
            ("cnt_vi_empty", DataType::Int64, false),
            ("sum_i64_range", DataType::Int64, true),
            ("sum_i64_empty", DataType::Int64, true),
            ("sum_u64_rows", DataType::UInt64, true),
            ("sum_f64_slide", DataType::Float64, true),
            ("avg_vi_range", DataType::Float64, true),
            ("avg_vi_empty", DataType::Float64, true),
            ("min_vi_slide", DataType::Int64, true),
            ("max_vi_range", DataType::Int64, true),
            ("min_vi_empty", DataType::Int64, true),
            ("max_vi_empty", DataType::Int64, true),
        ]);

        // Unsorted across 4 morsels & 3 partitions (NULL, "a", "b") so `reorder_batch` takes
        // the non-identity `take` path and parallel workers pull distinct morsels.
        // Peer-tied rows in partition "a" (ord=10) share identical payloads so parallel morsel
        // order is 100% deterministic.
        let morsels = vec![
            ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::VarChar("b".into()),
                            Value::Int64(20),
                            Value::Int64(40),
                            Value::UInt64(400),
                            Value::Float64(4.0),
                        ],
                        vec![
                            Value::VarChar("a".into()),
                            Value::Int64(30),
                            Value::Int64(30),
                            Value::UInt64(300),
                            Value::Float64(3.0),
                        ],
                    ],
                )
                .unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::Null,
                            Value::Int64(20),
                            Value::Null,
                            Value::Null,
                            Value::Null,
                        ],
                        vec![
                            Value::VarChar("a".into()),
                            Value::Int64(10),
                            Value::Int64(10),
                            Value::UInt64(100),
                            Value::Float64(1.5),
                        ],
                    ],
                )
                .unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::VarChar("a".into()),
                            Value::Int64(20),
                            Value::Null,
                            Value::Null,
                            Value::Null,
                        ],
                        vec![
                            Value::VarChar("b".into()),
                            Value::Int64(10),
                            Value::Int64(20),
                            Value::UInt64(200),
                            Value::Float64(2.0),
                        ],
                    ],
                )
                .unwrap(),
            ),
            ExecBatch::new(
                rows_to_record_batch(
                    &in_schema,
                    &[
                        vec![
                            Value::Null,
                            Value::Int64(10),
                            Value::Int64(5),
                            Value::UInt64(50),
                            Value::Float64(0.5),
                        ],
                        vec![
                            Value::VarChar("a".into()),
                            Value::Int64(10),
                            Value::Int64(10),
                            Value::UInt64(100),
                            Value::Float64(1.5),
                        ],
                    ],
                )
                .unwrap(),
            ),
        ];

        let col_part = VecExpr::Column {
            index: 0,
            name: "part".into(),
            data_type: DataType::VarChar,
        };
        let col_ord = VecExpr::Column {
            index: 1,
            name: "ord".into(),
            data_type: DataType::Int64,
        };
        let col_vi = VecExpr::Column {
            index: 2,
            name: "vi".into(),
            data_type: DataType::Int64,
        };
        let col_vu = VecExpr::Column {
            index: 3,
            name: "vu".into(),
            data_type: DataType::UInt64,
        };
        let col_vf = VecExpr::Column {
            index: 4,
            name: "vf".into(),
            data_type: DataType::Float64,
        };

        let range_unb_cur = WindowFrameSpec {
            units: WindowFrameUnits::Range,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        };
        let rows_unb_cur = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::UnboundedPreceding,
            end: WindowFrameBoundSpec::CurrentRow,
        };
        let rows_slide = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::Preceding(1),
            end: WindowFrameBoundSpec::Following(1),
        };
        let rows_empty = WindowFrameSpec {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBoundSpec::Following(2),
            end: WindowFrameBoundSpec::Following(3),
        };

        let funcs = vec![
            VecWindowFunc {
                func: WindowFuncKind::RowNumber,
                args: vec![],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Rank,
                args: vec![],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::DenseRank,
                args: vec![],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Lag,
                args: vec![col_vi.clone(), VecExpr::Literal(Value::Int64(1))],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Lag,
                args: vec![
                    col_vi.clone(),
                    VecExpr::Literal(Value::Int64(1)),
                    VecExpr::Literal(Value::Int64(-99)),
                ],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Lead,
                args: vec![col_vi.clone(), VecExpr::Literal(Value::Int64(1))],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Lead,
                args: vec![
                    col_vi.clone(),
                    VecExpr::Literal(Value::Int64(1)),
                    VecExpr::Literal(Value::Int64(999)),
                ],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::FirstValue,
                args: vec![col_vi.clone()],
                frame: rows_slide,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::LastValue,
                args: vec![col_vi.clone()],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::CountStar,
                args: vec![],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::CountStar,
                args: vec![],
                frame: rows_empty,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Count,
                args: vec![col_vi.clone()],
                frame: rows_slide,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Count,
                args: vec![col_vi.clone()],
                frame: rows_empty,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_vi.clone()],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_vi.clone()],
                frame: rows_empty,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_vu],
                frame: rows_unb_cur,
                output_type: DataType::UInt64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Sum,
                args: vec![col_vf],
                frame: rows_slide,
                output_type: DataType::Float64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Avg,
                args: vec![col_vi.clone()],
                frame: range_unb_cur,
                output_type: DataType::Float64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Avg,
                args: vec![col_vi.clone()],
                frame: rows_empty,
                output_type: DataType::Float64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Min,
                args: vec![col_vi.clone()],
                frame: rows_slide,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Max,
                args: vec![col_vi.clone()],
                frame: range_unb_cur,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Min,
                args: vec![col_vi.clone()],
                frame: rows_empty,
                output_type: DataType::Int64,
            },
            VecWindowFunc {
                func: WindowFuncKind::Max,
                args: vec![col_vi],
                frame: rows_empty,
                output_type: DataType::Int64,
            },
        ];

        let expected = vec![
            // Partition NULL, pos 0
            vec![
                Value::Null,
                Value::Int64(10),
                Value::Int64(5),
                Value::UInt64(50),
                Value::Float64(0.5),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(1),
                Value::Null,
                Value::Int64(-99),
                Value::Null,
                Value::Null,
                Value::Int64(5),
                Value::Int64(5),
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(5),
                Value::Null,
                Value::UInt64(50),
                Value::Float64(0.5),
                Value::Float64(5.0),
                Value::Null,
                Value::Int64(5),
                Value::Int64(5),
                Value::Null,
                Value::Null,
            ],
            // Partition NULL, pos 1
            vec![
                Value::Null,
                Value::Int64(20),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Int64(2),
                Value::Int64(2),
                Value::Int64(2),
                Value::Int64(5),
                Value::Int64(5),
                Value::Null,
                Value::Int64(999),
                Value::Int64(5),
                Value::Null,
                Value::Int64(2),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(5),
                Value::Null,
                Value::UInt64(50),
                Value::Float64(0.5),
                Value::Float64(5.0),
                Value::Null,
                Value::Int64(5),
                Value::Int64(5),
                Value::Null,
                Value::Null,
            ],
            // Partition "a", pos 0 (peer group 0..=1)
            vec![
                Value::VarChar("a".into()),
                Value::Int64(10),
                Value::Int64(10),
                Value::UInt64(100),
                Value::Float64(1.5),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(1),
                Value::Null,
                Value::Int64(-99),
                Value::Int64(10),
                Value::Int64(10),
                Value::Int64(10),
                Value::Int64(10),
                Value::Int64(2),
                Value::Int64(2),
                Value::Int64(2),
                Value::Int64(1),
                Value::Int64(20),
                Value::Int64(30),
                Value::UInt64(100),
                Value::Float64(3.0),
                Value::Float64(10.0),
                Value::Float64(30.0),
                Value::Int64(10),
                Value::Int64(10),
                Value::Int64(30),
                Value::Int64(30),
            ],
            // Partition "a", pos 1 (peer group 0..=1)
            vec![
                Value::VarChar("a".into()),
                Value::Int64(10),
                Value::Int64(10),
                Value::UInt64(100),
                Value::Float64(1.5),
                Value::Int64(2),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(10),
                Value::Int64(10),
                Value::Null,
                Value::Null,
                Value::Int64(10),
                Value::Int64(10),
                Value::Int64(2),
                Value::Int64(1),
                Value::Int64(2),
                Value::Int64(1),
                Value::Int64(20),
                Value::Int64(30),
                Value::UInt64(200),
                Value::Float64(3.0),
                Value::Float64(10.0),
                Value::Float64(30.0),
                Value::Int64(10),
                Value::Int64(10),
                Value::Int64(30),
                Value::Int64(30),
            ],
            // Partition "a", pos 2
            vec![
                Value::VarChar("a".into()),
                Value::Int64(20),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Int64(3),
                Value::Int64(3),
                Value::Int64(2),
                Value::Int64(10),
                Value::Int64(10),
                Value::Int64(30),
                Value::Int64(30),
                Value::Int64(10),
                Value::Null,
                Value::Int64(3),
                Value::Int64(0),
                Value::Int64(2),
                Value::Int64(0),
                Value::Int64(20),
                Value::Null,
                Value::UInt64(200),
                Value::Float64(4.5),
                Value::Float64(10.0),
                Value::Null,
                Value::Int64(10),
                Value::Int64(10),
                Value::Null,
                Value::Null,
            ],
            // Partition "a", pos 3
            vec![
                Value::VarChar("a".into()),
                Value::Int64(30),
                Value::Int64(30),
                Value::UInt64(300),
                Value::Float64(3.0),
                Value::Int64(4),
                Value::Int64(4),
                Value::Int64(3),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Int64(999),
                Value::Null,
                Value::Int64(30),
                Value::Int64(4),
                Value::Int64(0),
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(50),
                Value::Null,
                Value::UInt64(500),
                Value::Float64(3.0),
                Value::Float64(50.0 / 3.0),
                Value::Null,
                Value::Int64(30),
                Value::Int64(30),
                Value::Null,
                Value::Null,
            ],
            // Partition "b", pos 0
            vec![
                Value::VarChar("b".into()),
                Value::Int64(10),
                Value::Int64(20),
                Value::UInt64(200),
                Value::Float64(2.0),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(1),
                Value::Null,
                Value::Int64(-99),
                Value::Int64(40),
                Value::Int64(40),
                Value::Int64(20),
                Value::Int64(20),
                Value::Int64(1),
                Value::Int64(0),
                Value::Int64(2),
                Value::Int64(0),
                Value::Int64(20),
                Value::Null,
                Value::UInt64(200),
                Value::Float64(6.0),
                Value::Float64(20.0),
                Value::Null,
                Value::Int64(20),
                Value::Int64(20),
                Value::Null,
                Value::Null,
            ],
            // Partition "b", pos 1
            vec![
                Value::VarChar("b".into()),
                Value::Int64(20),
                Value::Int64(40),
                Value::UInt64(400),
                Value::Float64(4.0),
                Value::Int64(2),
                Value::Int64(2),
                Value::Int64(2),
                Value::Int64(20),
                Value::Int64(20),
                Value::Null,
                Value::Int64(999),
                Value::Int64(20),
                Value::Int64(40),
                Value::Int64(2),
                Value::Int64(0),
                Value::Int64(2),
                Value::Int64(0),
                Value::Int64(60),
                Value::Null,
                Value::UInt64(600),
                Value::Float64(6.0),
                Value::Float64(30.0),
                Value::Null,
                Value::Int64(20),
                Value::Int64(40),
                Value::Null,
                Value::Null,
            ],
        ];

        let run_with_workers = |workers: usize| -> Vec<Vec<Value>> {
            let out_spool = Arc::new(SpoolBuffer::new());
            let p = Pipeline::new(
                "win_all_13_funcs",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(morsels.clone())),
                vec![],
                crate::exec::pipeline::BoxedSink::new(WindowSink::new(
                    Arc::clone(&in_schema),
                    Arc::clone(&out_schema),
                    vec![col_part.clone()],
                    vec![SortKeySpec {
                        expr: col_ord.clone(),
                        asc: true,
                        nulls_first: false,
                    }],
                    funcs.clone(),
                    Arc::clone(&out_spool),
                )),
            );
            let cfg = ExecutionConfig {
                worker_threads: workers,
                target_batch_size: 3,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipeline(&p, &ctx).unwrap();

            let mut rows = Vec::new();
            for b in out_spool.batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows
        };

        let single_rows = run_with_workers(1);
        let parallel_rows = run_with_workers(4);
        assert_eq!(single_rows, expected);
        assert_eq!(parallel_rows, single_rows);
    }
}
