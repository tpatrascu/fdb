//! Vectorized `WindowSink` sorting by `(PARTITION BY, ORDER BY)` and evaluating window
//! functions column-at-a-time (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`,
//! `FIRST_VALUE`, `LAST_VALUE`, `COUNT(*)`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) with
//! O(N) prefix fast paths for `UNBOUNDED PRECEDING` frames.

use std::cmp::Ordering;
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

use crate::cdc::codec::EncodedKeys;
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, value_to_array, zero_col_record_batch};
use crate::exec::pipeline::agg::encode_columnar_sort_key;
use crate::exec::pipeline::join::{checked_row_count_u32, concat_exec_batches};
use crate::exec::pipeline::sort::{
    SortKeySpec, compare_sort_values, sort_key_dirs, sort_run_flush_threshold, try_encode_sort_keys,
    try_sort_by,
};
use crate::exec::pipeline::spool::SpoolBuffer;
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::spill::run_file::DecodedRunBlock;
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, MergeCursor, MergeMode, MergeRunSource, RunFileReader,
    RunFileWriter, RunWriteOptions, exec_batch_memory_bytes, reduce_sorted_runs,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::sql::binder::{WindowFrameBoundSpec, WindowFrameSpec, WindowFrameUnits, WindowFuncKind};
use crate::sql::expr::sql_compare;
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

fn build_window_sort_keys(partition_by: &[VecExpr], order_by: &[SortKeySpec]) -> Vec<SortKeySpec> {
    let mut keys = Vec::with_capacity(partition_by.len() + order_by.len());
    for pe in partition_by {
        keys.push(SortKeySpec {
            expr: pe.clone(),
            asc: true,
            nulls_first: false,
        });
    }
    keys.extend(order_by.iter().cloned());
    keys
}

fn flush_window_sorted_run(
    input_schema: &SchemaRef,
    combined_keys: &[SortKeySpec],
    batches: &[ExecBatch],
    ctx: &ExecContext<'_>,
) -> Result<Option<Arc<RunFileReader>>> {
    if batches.is_empty() {
        return Ok(None);
    }
    let full = concat_exec_batches(input_schema, batches)?;
    let n = full.num_rows();
    if n == 0 {
        return Ok(None);
    }
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let chunk = ctx.target_batch_size();
    let has_weights = full.weights.is_some();

    if combined_keys.is_empty() {
        let opts = RunWriteOptions::unsorted(has_weights);
        let mut writer = RunFileWriter::create_budgeted_spill(
            ctx.spill_manager(),
            ctx.query_id(),
            Arc::clone(input_schema),
            opts,
            ctx.stats,
            ctx.reserve_memory("window_run_index"),
        )?;
        let mut offset = 0usize;
        while offset < n {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let len = (n - offset).min(chunk);
            let slice = full.slice(offset, len).compact_sparse_views()?;
            writer.append_bounded(&slice, None, ctx.stats)?;
            offset += len;
        }
        return Ok(Some(writer.finish(Some(ctx.stats))?));
    }

    let Some(row_keys) = try_encode_sort_keys(&full.batch, combined_keys, ctx.params)? else {
        return Ok(None);
    };
    let n_u32 = checked_row_count_u32(n, "window external sort flush")?;
    let mut indices: Vec<u32> = (0..n_u32).collect();
    indices.sort_by(|&a, &b| row_keys[a as usize].cmp(&row_keys[b as usize]));
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let opts = RunWriteOptions::sorted(sort_key_dirs(combined_keys), has_weights);
    let mut writer = RunFileWriter::create_budgeted_spill(
        ctx.spill_manager(),
        ctx.query_id(),
        Arc::clone(input_schema),
        opts,
        ctx.stats,
        ctx.reserve_memory("window_run_index"),
    )?;
    for slice in indices.chunks(chunk) {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let batch = if input_schema.fields().is_empty() && !has_weights {
            ExecBatch::new(zero_col_record_batch(Arc::clone(input_schema), slice.len())?)
        } else {
            let idx_arr = UInt32Array::from(slice.to_vec());
            full.take(&idx_arr)?.compact_sparse_views()?
        };
        let mut packed_keys = EncodedKeys::with_capacity(slice.len(), slice.len().saturating_mul(12));
        for &idx in slice {
            packed_keys.push_key(&row_keys[idx as usize])?;
        }
        writer.append_bounded(&batch, Some(&packed_keys), ctx.stats)?;
    }
    Ok(Some(writer.finish(Some(ctx.stats))?))
}

pub struct WindowLocal {
    batches: Vec<ExecBatch>,
    reservation: MemoryReservation,
    spilled_runs: Vec<Arc<RunFileReader>>,
    has_dynamic: bool,
}

struct WindowShared {
    staged: Vec<ExecBatch>,
    reservation: Option<MemoryReservation>,
    spilled_runs: Vec<Arc<RunFileReader>>,
    has_dynamic: bool,
}

impl WindowShared {
    fn new() -> Self {
        Self {
            staged: Vec::new(),
            reservation: None,
            spilled_runs: Vec::new(),
            has_dynamic: false,
        }
    }

    fn clear(&mut self) {
        self.staged.clear();
        self.spilled_runs.clear();
        if let Some(r) = self.reservation.as_mut() {
            r.release_all();
        }
    }
}

/// Vectorized `Window` pipeline breaker with external sort + partition-at-a-time streaming spill,
/// writing `[input_cols..., window_cols...]` into a [`SpoolBuffer`].
pub struct WindowSink {
    input_schema: SchemaRef,
    output_schema: SchemaRef,
    partition_by: Vec<VecExpr>,
    order_by: Vec<SortKeySpec>,
    combined_keys: Vec<SortKeySpec>,
    funcs: Vec<VecWindowFunc>,
    shared: Mutex<WindowShared>,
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
        let combined_keys = build_window_sort_keys(&partition_by, &order_by);
        Self {
            input_schema,
            output_schema,
            partition_by,
            order_by,
            combined_keys,
            funcs,
            shared: Mutex::new(WindowShared::new()),
            output,
        }
    }

    fn validate_config(&self) -> Result<()> {
        let expected_fields = self.input_schema.fields().len() + self.funcs.len();
        if self.output_schema.fields().len() != expected_fields {
            return Err(Error::InvalidSchema(format!(
                "WindowSink output_schema has {} fields, expected {} ({} input + {} funcs)",
                self.output_schema.fields().len(),
                expected_fields,
                self.input_schema.fields().len(),
                self.funcs.len()
            )));
        }
        for (idx, wf) in self.funcs.iter().enumerate() {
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
}

impl WindowSink {
    /// Evaluate all window functions on one already-sorted in-memory partition and push output
    /// chunks into `self.output`.
    fn eval_and_emit_single_partition(
        &self,
        part_batches: Vec<ExecBatch>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if part_batches.is_empty() {
            return Ok(());
        }
        let sorted_exec = concat_exec_batches(&self.input_schema, &part_batches)?;
        let n = sorted_exec.num_rows();
        if n == 0 {
            return Ok(());
        }
        checked_row_count_u32(n, "window partition")?;
        let partitions = vec![PartitionSpan { start: 0, end: n }];
        let (peer_start, peer_end, dense_ranks) =
            compute_single_partition_peers(&sorted_exec.batch, &self.order_by, ctx.params)?;

        let mut out_cols = sorted_exec.batch.columns().to_vec();
        out_cols.reserve(self.funcs.len());
        for wf in &self.funcs {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let col = eval_window_column(
                wf,
                &sorted_exec.batch,
                &partitions,
                &peer_start,
                &peer_end,
                &dense_ranks,
                ctx.params,
            )?;
            out_cols.push(col);
        }

        let full_out = if self.output_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(&self.output_schema), n)?
        } else {
            RecordBatch::try_new(Arc::clone(&self.output_schema), out_cols)?
        };
        let full_exec = match sorted_exec.weights {
            Some(w) => ExecBatch::with_weights(full_out, w)?,
            None => ExecBatch::new(full_out),
        };
        let chunk = ctx.target_batch_size();
        let mut offset = 0usize;
        while offset < n {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let len = (n - offset).min(chunk);
            self.output
                .push_batch_checked(full_exec.slice(offset, len), ctx)?;
            offset += len;
        }
        Ok(())
    }

    /// Streaming evaluator for a single oversized sorted partition spilled to `part_reader`
    /// (e.g., unpartitioned `OVER (ORDER BY x)` over 50+ MiB under a 2 MiB budget).
    fn eval_and_emit_spilled_partition(
        &self,
        part_reader: Arc<RunFileReader>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let total_rows = part_reader.row_count();
        if total_rows == 0 {
            return Ok(());
        }

        // Verify all window functions in this stage are streamable over a spilled partition.
        let mut states: Vec<StreamingWinState> = Vec::with_capacity(self.funcs.len());
        for wf in &self.funcs {
            let st = StreamingWinState::try_new(wf, !self.order_by.is_empty(), ctx.params)?;
            let Some(st) = st else {
                return Err(Error::MemoryLimitExceeded {
                    requested: part_reader.file_bytes() as usize,
                    limit: ctx.memory_manager().limit_bytes(),
                });
            };
            states.push(st);
        }
        self.eval_and_emit_spilled_runs(&[part_reader], &mut states, ctx)
    }

    fn eval_and_emit_spilled_runs(
        &self,
        readers: &[Arc<RunFileReader>],
        states: &mut [StreamingWinState],
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let blocks = || {
            readers.iter().flat_map(|reader| {
                (0..reader.block_count()).map(move |block_idx| (reader, block_idx))
            })
        };

        // Pass 1 (only when a function requires whole-partition reduction, e.g. UNBOUNDED FOLLOWING).
        if states.iter().any(StreamingWinState::needs_prepass) {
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
                for (wf, st) in self.funcs.iter().zip(states.iter_mut()) {
                    st.prepass_batch(wf, &eb.batch, ctx.params)?;
                }
            }
        }

        // Pass 2: stream sorted partition block-by-block, evaluating peer groups and prefix frames.
        // We group rows into contiguous peer groups (rows sharing equal `order_by` keys) when any
        // function depends on peers (`RANK`, `DENSE_RANK`, or `RANGE ... CURRENT ROW`), or row-by-row
        // within each block otherwise.
        let mut global_pos: usize = 0;
        let mut dense_rank: i64 = 0;
        let mut cur_rank: i64 = 1;
        let mut prev_ord_key: Option<Vec<u8>> = None;

        // Check if any function is RANGE .. CURRENT ROW (needs peer-group batching across blocks).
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

        let mut peer_buf: Vec<ExecBatch> = Vec::new();
        let mut peer_key: Option<Vec<u8>> = None;

        let flush_peer_group = |peer_buf: &mut Vec<ExecBatch>,
                                states: &mut [StreamingWinState],
                                global_pos: &mut usize,
                                dense_rank: &mut i64,
                                cur_rank: &mut i64|
         -> Result<()> {
            if peer_buf.is_empty() {
                return Ok(());
            }
            let group_exec = concat_exec_batches(&self.input_schema, peer_buf)?;
            peer_buf.clear();
            let gn = group_exec.num_rows();
            if gn == 0 {
                return Ok(());
            }
            *dense_rank += 1;
            *cur_rank = (*global_pos as i64) + 1;
            // First update all RANGE .. CURRENT ROW accumulators across the whole peer group.
            for (wf, st) in self.funcs.iter().zip(states.iter_mut()) {
                st.absorb_peer_group(wf, &group_exec.batch, ctx.params)?;
            }
            let mut out_cols = group_exec.batch.columns().to_vec();
            out_cols.reserve(self.funcs.len());
            for (wf, st) in self.funcs.iter().zip(states.iter_mut()) {
                let col = st.emit_batch(
                    wf,
                    &group_exec.batch,
                    *global_pos,
                    *cur_rank,
                    *dense_rank,
                    None,
                    ctx.params,
                )?;
                out_cols.push(col);
            }
            *global_pos += gn;
            let full_out = if self.output_schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(&self.output_schema), gn)?
            } else {
                RecordBatch::try_new(Arc::clone(&self.output_schema), out_cols)?
            };
            let full_exec = match group_exec.weights {
                Some(w) => ExecBatch::with_weights(full_out, w)?,
                None => ExecBatch::new(full_out),
            };
            let chunk = ctx.target_batch_size();
            let mut off = 0usize;
            while off < gn {
                let len = (gn - off).min(chunk);
                self.output
                    .push_batch_checked(full_exec.slice(off, len), ctx)?;
                off += len;
            }
            Ok(())
        };

        for (reader, b_idx) in blocks() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let eb =
                reader.read_batch_retained(b_idx, ctx.reserve_memory("window_partition_read"))?;
            let bn = eb.num_rows();
            if bn == 0 {
                continue;
            }
            if needs_peer_group_buffering {
                let ord_keys = try_encode_sort_keys(&eb.batch, &self.order_by, ctx.params)?
                    .ok_or_else(|| {
                        Error::Unsupported(
                            "spilled oversized window partition does not support Dynamic ORDER BY"
                                .into(),
                        )
                    })?;
                let mut start = 0usize;
                for (i, ord_key) in ord_keys.iter().enumerate().take(bn) {
                    let changed = peer_key.as_deref().is_some_and(|pk| pk != ord_key.as_slice());
                    if changed {
                        if i > start {
                            peer_buf.push(eb.slice(start, i - start).compact_sparse_views()?);
                        }
                        flush_peer_group(
                            &mut peer_buf,
                            states,
                            &mut global_pos,
                            &mut dense_rank,
                            &mut cur_rank,
                        )?;
                        start = i;
                        peer_key = Some(ord_key.clone());
                    } else if peer_key.is_none() {
                        peer_key = Some(ord_key.clone());
                    }
                }
                if start < bn {
                    peer_buf.push(eb.slice(start, bn - start).compact_sparse_views()?);
                }
            } else {
                // Direct streaming per block (compute per-row ranks if ORDER BY present).
                let ord_keys_opt = if !self.order_by.is_empty() {
                    try_encode_sort_keys(&eb.batch, &self.order_by, ctx.params)?
                } else {
                    None
                };
                let mut row_ranks = Vec::with_capacity(bn);
                let mut row_dranks = Vec::with_capacity(bn);
                for i in 0..bn {
                    let is_new_peer = match (&ord_keys_opt, &prev_ord_key) {
                        (None, None) => true,
                        (None, Some(_)) => false,
                        (Some(ks), None) => {
                            prev_ord_key = Some(ks[i].clone());
                            true
                        }
                        (Some(ks), Some(prev)) => {
                            if prev.as_slice() != ks[i].as_slice() {
                                prev_ord_key = Some(ks[i].clone());
                                true
                            } else {
                                false
                            }
                        }
                    };
                    if is_new_peer {
                        dense_rank += 1;
                        cur_rank = (global_pos + i) as i64 + 1;
                    }
                    row_ranks.push(cur_rank);
                    row_dranks.push(dense_rank);
                }
                if ord_keys_opt.is_none() && prev_ord_key.is_none() {
                    prev_ord_key = Some(Vec::new());
                }

                let mut out_cols = eb.batch.columns().to_vec();
                out_cols.reserve(self.funcs.len());
                for (wf, st) in self.funcs.iter().zip(states.iter_mut()) {
                    let col = st.emit_batch(
                        wf,
                        &eb.batch,
                        global_pos,
                        cur_rank,
                        dense_rank,
                        Some((&row_ranks, &row_dranks)),
                        ctx.params,
                    )?;
                    out_cols.push(col);
                }
                global_pos += bn;
                let full_out = if self.output_schema.fields().is_empty() {
                    zero_col_record_batch(Arc::clone(&self.output_schema), bn)?
                } else {
                    RecordBatch::try_new(Arc::clone(&self.output_schema), out_cols)?
                };
                let full_exec = match eb.weights {
                    Some(w) => ExecBatch::with_weights(full_out, w)?,
                    None => ExecBatch::new(full_out),
                };
                self.output.push_batch_checked(full_exec, ctx)?;
            }
        }
        if needs_peer_group_buffering {
            flush_peer_group(
                &mut peer_buf,
                states,
                &mut global_pos,
                &mut dense_rank,
                &mut cur_rank,
            )?;
        }
        Ok(())
    }

    fn finalize_spilled(
        &self,
        mut runs: Vec<Arc<RunFileReader>>,
        trailing: Vec<ExecBatch>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if !trailing.is_empty()
            && let Some(r) =
                flush_window_sorted_run(&self.input_schema, &self.combined_keys, &trailing, ctx)?
        {
            runs.push(r);
        }
        drop(trailing);
        if runs.is_empty() {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        // The input merge and replay need headroom between batches. Keep completed window
        // output on disk while either of those readers is still active.
        self.output.spill_output();

        // If `combined_keys` is empty, all rows are a single unsorted partition.
        if self.combined_keys.is_empty() {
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
            let mut part_batches = Vec::new();
            let mut part_res = ctx.reserve_memory("window_part");
            let mut part_writer: Option<RunFileWriter> = None;
            let trigger = ctx.memory_manager().spill_trigger_bytes();
            for r in runs {
                for b_idx in 0..r.block_count() {
                    spill_partition_before_read(
                        &self.input_schema,
                        &mut part_batches,
                        &mut part_res,
                        &mut part_writer,
                        r.retained_block_read_bytes(b_idx).unwrap_or_default(),
                        ctx,
                    )?;
                    let eb = r.read_batch_retained(b_idx, ctx.reserve_memory("window_run_read"))?;
                    push_partition_slice(
                        eb,
                        &self.input_schema,
                        &mut part_batches,
                        &mut part_res,
                        &mut part_writer,
                        (trigger / 2).max(64 * 1024),
                        ctx,
                    )?;
                }
            }
            if let Some(w) = part_writer {
                part_res.release_all();
                let pr = w.finish(Some(ctx.stats))?;
                self.eval_and_emit_spilled_partition(pr, ctx)?;
            } else {
                self.eval_and_emit_single_partition(part_batches, ctx)?;
                part_res.release_all();
            }
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        let dirs = sort_key_dirs(&self.combined_keys);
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

        let part_specs: Vec<SortKeySpec> = self
            .partition_by
            .iter()
            .map(|e| SortKeySpec {
                expr: e.clone(),
                asc: true,
                nulls_first: false,
            })
            .collect();
        let memory = ctx.memory_manager();
        let partition_cap = (memory.spill_trigger_bytes() / 2).max(64 * 1024);
        let mut cur_part_key: Option<Vec<u8>> = None;
        let mut part_batches: Vec<ExecBatch> = Vec::new();
        let mut part_res = ctx.reserve_memory("window_part");
        let mut part_writer: Option<RunFileWriter> = None;

        loop {
            spill_partition_before_read(
                &self.input_schema,
                &mut part_batches,
                &mut part_res,
                &mut part_writer,
                cursor.next_raw_batch_headroom(),
                ctx,
            )?;
            let Some(eb) = cursor.next_payload_batch(ctx.cancelled)? else {
                break;
            };
            let n = eb.num_rows();
            if n == 0 {
                continue;
            }
            if part_specs.is_empty() {
                push_partition_slice(
                    eb,
                    &self.input_schema,
                    &mut part_batches,
                    &mut part_res,
                    &mut part_writer,
                    partition_cap,
                    ctx,
                )?;
                continue;
            }
            let part_keys = try_encode_sort_keys(&eb.batch, &part_specs, ctx.params)?
                .ok_or_else(|| {
                    Error::Unsupported(
                        "spilled window does not support Dynamic PARTITION BY keys".into(),
                    )
                })?;

            let mut start = 0usize;
            for (i, part_key) in part_keys.iter().enumerate().take(n) {
                let changed = cur_part_key
                    .as_deref()
                    .is_some_and(|pk| pk != part_key.as_slice());
                if changed {
                    if i > start {
                        let sl = eb.slice(start, i - start).compact_sparse_views()?;
                        push_partition_slice(
                            sl,
                            &self.input_schema,
                            &mut part_batches,
                            &mut part_res,
                            &mut part_writer,
                            partition_cap,
                            ctx,
                        )?;
                    }
                    if let Some(w) = part_writer.take() {
                        part_res.release_all();
                        let pr = w.finish(Some(ctx.stats))?;
                        self.eval_and_emit_spilled_partition(pr, ctx)?;
                    } else {
                        let pb = std::mem::take(&mut part_batches);
                        part_res.release_all();
                        self.eval_and_emit_single_partition(pb, ctx)?;
                    }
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
                    eb.slice(start, n - start).compact_sparse_views()?
                };
                push_partition_slice(
                    sl,
                    &self.input_schema,
                    &mut part_batches,
                    &mut part_res,
                    &mut part_writer,
                    partition_cap,
                    ctx,
                )?;
            }
        }
        drop(cursor);

        if let Some(w) = part_writer.take() {
            part_res.release_all();
            let pr = w.finish(Some(ctx.stats))?;
            self.eval_and_emit_spilled_partition(pr, ctx)?;
        } else if !part_batches.is_empty() {
            part_res.release_all();
            self.eval_and_emit_single_partition(part_batches, ctx)?;
        }

        self.output.seal_checked(ctx)?;
        Ok(())
    }
}

fn spill_partition_before_read(
    schema: &SchemaRef,
    part_batches: &mut Vec<ExecBatch>,
    part_res: &mut MemoryReservation,
    part_writer: &mut Option<RunFileWriter>,
    read_headroom: usize,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    // Staged slices can pin more spill backing storage than their visible sizes.
    // Drain them before the next read needs that space.
    if let Some(first) = part_batches.first()
        && part_res.available_bytes() < read_headroom
    {
        *part_writer = Some(spill_partition_batches(
            schema,
            first.weights.is_some(),
            part_batches,
            part_res,
            ctx,
        )?);
    }
    Ok(())
}

fn push_partition_slice(
    slice: ExecBatch,
    schema: &SchemaRef,
    part_batches: &mut Vec<ExecBatch>,
    part_res: &mut MemoryReservation,
    part_writer: &mut Option<RunFileWriter>,
    cap: usize,
    ctx: &ExecContext<'_>,
) -> Result<()> {
    if slice.is_empty() {
        return Ok(());
    }
    if let Some(w) = part_writer.as_mut() {
        return w.append_bounded(&slice, None, ctx.stats);
    }
    let bytes = exec_batch_memory_bytes(&slice);
    let need_spill = match part_res.try_grow(bytes) {
        Ok(_) if part_res.reserved() < cap => false,
        Ok(_) => {
            part_res.shrink(bytes);
            true
        }
        Err(_) => true,
    };
    if !need_spill {
        part_batches.push(slice);
        return Ok(());
    }
    let mut writer =
        spill_partition_batches(schema, slice.weights.is_some(), part_batches, part_res, ctx)?;
    writer.append_bounded(&slice, None, ctx.stats)?;
    *part_writer = Some(writer);
    Ok(())
}

fn spill_partition_batches(
    schema: &SchemaRef,
    has_weights: bool,
    part_batches: &mut Vec<ExecBatch>,
    part_res: &mut MemoryReservation,
    ctx: &ExecContext<'_>,
) -> Result<RunFileWriter> {
    let opts = RunWriteOptions::unsorted(has_weights);
    let mut w = RunFileWriter::create_budgeted_spill(
        ctx.spill_manager(),
        ctx.query_id(),
        Arc::clone(schema),
        opts,
        ctx.stats,
        ctx.reserve_memory("window_run_index"),
    )?;
    for existing in part_batches.drain(..) {
        w.append_bounded(&existing, None, ctx.stats)?;
        let bytes = exec_batch_memory_bytes(&existing);
        drop(existing);
        part_res.shrink(bytes);
    }
    part_res.release_all();
    Ok(w)
}

fn compute_single_partition_peers(
    sorted_batch: &RecordBatch,
    order_by: &[SortKeySpec],
    params: &[Value],
) -> Result<(Vec<usize>, Vec<usize>, Vec<i64>)> {
    let n = sorted_batch.num_rows();
    if order_by.is_empty() {
        return Ok((vec![0; n], vec![n.saturating_sub(1); n], vec![1; n]));
    }
    let mut peer_start = vec![0usize; n];
    let mut peer_end = vec![0usize; n];
    let mut dense_ranks = vec![1i64; n];
    if let Some(ord_keys) = try_encode_sort_keys(sorted_batch, order_by, params)? {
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
        peer_end[g_start..n].fill(n - 1);
    } else {
        let mut evals = Vec::with_capacity(order_by.len());
        for oe in order_by {
            evals.push(oe.expr.eval(sorted_batch, params)?);
        }
        let mut g_start = 0usize;
        let mut d_rank = 1i64;
        for pos in 0..n {
            if pos > 0 {
                let mut eq = true;
                for (cv, oe) in evals.iter().zip(order_by.iter()) {
                    let va = cv.value_at(pos - 1)?;
                    let vb = cv.value_at(pos)?;
                    if compare_sort_values(&va, &vb, oe.asc, oe.nulls_first)? != Ordering::Equal {
                        eq = false;
                        break;
                    }
                }
                if !eq {
                    peer_end[g_start..pos].fill(pos - 1);
                    g_start = pos;
                    d_rank += 1;
                }
            }
            peer_start[pos] = g_start;
            dense_ranks[pos] = d_rank;
        }
        peer_end[g_start..n].fill(n - 1);
    }
    Ok((peer_start, peer_end, dense_ranks))
}

#[derive(Debug, Clone)]
enum StreamAggAcc {
    CountStar(i64),
    Count(i64),
    SumI64 { sum: i128, seen: bool },
    SumU64 { sum: u64, seen: bool },
    SumF64 { sum: f64, seen: bool },
    Avg { int_sum: i128, float_sum: f64, count: u64 },
    Min(Option<Value>),
    Max(Option<Value>),
    FirstValue { val: Option<Value>, seen: bool },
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
    /// `LAG(expr, const_offset, const_default)` with bounded ring buffer.
    Lag {
        offset: usize,
        ring: std::collections::VecDeque<Value>,
        default_val: Value,
    },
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

    fn try_new(
        wf: &VecWindowFunc,
        has_order_by: bool,
        params: &[Value],
    ) -> Result<Option<Self>> {
        match wf.func {
            WindowFuncKind::RowNumber => return Ok(Some(Self::RowNumber)),
            WindowFuncKind::Rank => return Ok(Some(Self::Rank)),
            WindowFuncKind::DenseRank => return Ok(Some(Self::DenseRank)),
            WindowFuncKind::Lag => {
                let offset = if let Some(off_expr) = wf.args.get(1) {
                    if let VecExpr::Literal(v) = off_expr {
                        match v {
                            Value::Int32(n) if *n >= 0 => *n as usize,
                            Value::Int64(n) if *n >= 0 => *n as usize,
                            Value::UInt64(n) => *n as usize,
                            _ => return Ok(None),
                        }
                    } else {
                        return Ok(None);
                    }
                } else {
                    1usize
                };
                if offset > 4096 {
                    return Ok(None);
                }
                let default_val = if let Some(def_expr) = wf.args.get(2) {
                    if let VecExpr::Literal(v) = def_expr {
                        coerce_value(v.clone(), wf.output_type)?
                    } else if let VecExpr::Param { index } = def_expr {
                        let v = params.get(*index).cloned().unwrap_or(Value::Null);
                        coerce_value(v, wf.output_type)?
                    } else {
                        return Ok(None);
                    }
                } else {
                    Value::Null
                };
                return Ok(Some(Self::Lag {
                    offset,
                    ring: std::collections::VecDeque::with_capacity(offset + 1),
                    default_val,
                }));
            }
            WindowFuncKind::Lead => return Ok(None),
            _ => {}
        }

        if let Some(state) = Self::whole_partition(wf, has_order_by) {
            return Ok(Some(state));
        }
        let Some(acc) = StreamAggAcc::new(wf.func, wf.output_type) else {
            return Ok(None);
        };
        match (wf.frame.units, wf.frame.start, wf.frame.end) {
            (
                WindowFrameUnits::Rows,
                WindowFrameBoundSpec::UnboundedPreceding,
                WindowFrameBoundSpec::CurrentRow,
            ) => Ok(Some(Self::PrefixRows(acc))),
            (
                WindowFrameUnits::Range,
                WindowFrameBoundSpec::UnboundedPreceding,
                WindowFrameBoundSpec::CurrentRow,
            ) if has_order_by => Ok(Some(Self::PrefixRange(acc))),
            _ => Ok(None),
        }
    }

    fn needs_prepass(&self) -> bool {
        matches!(self, Self::WholePartition(_))
    }

    fn prepass_batch(
        &mut self,
        wf: &VecWindowFunc,
        batch: &RecordBatch,
        params: &[Value],
    ) -> Result<()> {
        let Self::WholePartition(acc) = self else {
            return Ok(());
        };
        let n = batch.num_rows();
        if wf.func == WindowFuncKind::CountStar {
            for _ in 0..n {
                acc.update(Value::Int64(1), wf.output_type)?;
            }
            return Ok(());
        }
        let cv = wf.args[0].eval(batch, params)?;
        for i in 0..n {
            acc.update(cv.value_at(i)?, wf.output_type)?;
        }
        Ok(())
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
        let n = batch.num_rows();
        if wf.func == WindowFuncKind::CountStar {
            for _ in 0..n {
                acc.update(Value::Int64(1), wf.output_type)?;
            }
            return Ok(());
        }
        let cv = wf.args[0].eval(batch, params)?;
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
        params: &[Value],
    ) -> Result<ArrayRef> {
        let n = batch.num_rows();
        match self {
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
                value_to_array(&v, wf.output_type, n)
            }
            Self::PrefixRows(acc) => {
                let cv_opt = if wf.func == WindowFuncKind::CountStar {
                    None
                } else {
                    Some(wf.args[0].eval(batch, params)?)
                };
                let mut vals = Vec::with_capacity(n);
                for i in 0..n {
                    let v = match &cv_opt {
                        Some(cv) => cv.value_at(i)?,
                        None => Value::Int64(1),
                    };
                    acc.update(v, wf.output_type)?;
                    vals.push(acc.current_value()?);
                }
                values_slice_to_array(&vals, wf.output_type)
            }
            Self::Lag {
                offset,
                ring,
                default_val,
            } => {
                let cv = wf.args[0].eval(batch, params)?;
                let mut vals = Vec::with_capacity(n);
                for i in 0..n {
                    let cur = coerce_value(cv.value_at(i)?, wf.output_type)?;
                    if *offset == 0 {
                        vals.push(cur);
                    } else {
                        let emitted = if ring.len() == *offset {
                            ring.pop_front().unwrap()
                        } else {
                            default_val.clone()
                        };
                        ring.push_back(cur);
                        vals.push(emitted);
                    }
                }
                values_slice_to_array(&vals, wf.output_type)
            }
        }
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
        Ok(WindowLocal {
            batches: Vec::new(),
            reservation: ctx.reserve_memory("window_local"),
            spilled_runs: Vec::new(),
            has_dynamic: false,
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
        if batch.is_empty() {
            return Ok(true);
        }
        checked_row_count_u32(batch.num_rows(), "window")?;
        let batch = batch.compact_sparse_views()?;
        let bytes = exec_batch_memory_bytes(&batch);
        let flush_thresh = sort_run_flush_threshold(ctx);
        let must_flush = match local.reservation.try_grow(bytes) {
            Ok(MemoryPressure::Ok) => local.reservation.reserved() >= flush_thresh,
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };

        if must_flush && local.batches.is_empty() && !local.has_dynamic {
            local.reservation.release_all();
            if let Some(run) = flush_window_sorted_run(
                &self.input_schema,
                &self.combined_keys,
                std::slice::from_ref(&batch),
                ctx,
            )? {
                local.spilled_runs.push(run);
                return Ok(true);
            }
            local.has_dynamic = true;
            local.reservation.try_grow(bytes)?;
        } else if must_flush && !local.has_dynamic {
            let to_flush = std::mem::take(&mut local.batches);
            local.reservation.release_all();
            if let Some(run) =
                flush_window_sorted_run(&self.input_schema, &self.combined_keys, &to_flush, ctx)?
            {
                local.spilled_runs.push(run);
            } else {
                local.has_dynamic = true;
                let kept_bytes: usize = to_flush.iter().map(exec_batch_memory_bytes).sum();
                local.reservation.try_grow(kept_bytes)?;
                local.batches = to_flush;
            }
            let admission = local.reservation.try_grow(bytes);
            if !local.has_dynamic
                && (bytes >= flush_thresh || !matches!(admission, Ok(MemoryPressure::Ok)))
            {
                if admission.is_ok() {
                    local.reservation.shrink(bytes);
                }
                if let Some(run) = flush_window_sorted_run(
                    &self.input_schema,
                    &self.combined_keys,
                    std::slice::from_ref(&batch),
                    ctx,
                )? {
                    local.spilled_runs.push(run);
                    return Ok(true);
                }
                local.has_dynamic = true;
                local.reservation.try_grow(bytes)?;
            } else {
                admission?;
            }
        } else if local.batches.is_empty()
            && local.reservation.reserved() == 0
            && local.reservation.try_grow(bytes).is_err()
        {
            if !local.has_dynamic
                && let Some(run) = flush_window_sorted_run(
                    &self.input_schema,
                    &self.combined_keys,
                    std::slice::from_ref(&batch),
                    ctx,
                )?
            {
                local.spilled_runs.push(run);
                return Ok(true);
            }
            return Err(Error::MemoryLimitExceeded {
                requested: bytes,
                limit: ctx.memory_manager().limit_bytes(),
            });
        }

        local.batches.push(batch);
        Ok(true)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            self.shared.lock().unwrap().clear();
            return Err(Error::Cancelled);
        }
        let mut shared = self.shared.lock().unwrap();
        shared.spilled_runs.extend(local.spilled_runs);
        if local.has_dynamic {
            shared.has_dynamic = true;
        }
        if local.batches.is_empty() {
            local.reservation.release_all();
            return Ok(());
        }

        let already_spilled = !shared.spilled_runs.is_empty();
        let combined_bytes = shared
            .reservation
            .as_ref()
            .map_or(0, MemoryReservation::reserved)
            .saturating_add(local.reservation.reserved());
        let trigger = ctx.memory_manager().spill_trigger_bytes();
        let need_spill = !shared.has_dynamic
            && (already_spilled
                || combined_bytes.saturating_mul(2) >= trigger
                || ctx.memory_manager().should_spill());
        if need_spill {
            let local_batches = std::mem::take(&mut local.batches);
            local.reservation.release_all();
            if let Some(run) = flush_window_sorted_run(
                &self.input_schema,
                &self.combined_keys,
                &local_batches,
                ctx,
            )? {
                shared.spilled_runs.push(run);
                return Ok(());
            }
            shared.has_dynamic = true;
            local.batches = local_batches;
        }

        let res = shared
            .reservation
            .get_or_insert_with(|| ctx.reserve_memory("window_shared"));
        res.absorb(&mut local.reservation);
        shared.staged.extend(local.batches);
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        self.validate_config()?;
        let mut shared = {
            let mut guard = self.shared.lock().unwrap();
            std::mem::replace(&mut *guard, WindowShared::new())
        };
        if ctx.is_cancelled() {
            shared.clear();
            return Err(Error::Cancelled);
        }
        if shared.staged.is_empty() && shared.spilled_runs.is_empty() {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        let staged_bytes: usize = shared.staged.iter().map(exec_batch_memory_bytes).sum();
        if shared.spilled_runs.is_empty()
            && !shared.has_dynamic
            && staged_bytes.saturating_mul(2) >= ctx.memory_manager().spill_trigger_bytes()
            && let Some(run) = flush_window_sorted_run(
                &self.input_schema,
                &self.combined_keys,
                &shared.staged,
                ctx,
            )?
        {
            shared.staged.clear();
            if let Some(r) = shared.reservation.as_mut() {
                r.release_all();
            }
            shared.spilled_runs.push(run);
        }

        if !shared.spilled_runs.is_empty() {
            let runs = std::mem::take(&mut shared.spilled_runs);
            let trailing = std::mem::take(&mut shared.staged);
            if let Some(r) = shared.reservation.as_mut() {
                r.release_all();
            }
            return self.finalize_spilled(runs, trailing, ctx);
        }

        // Pure in-memory fast path.
        let input_batch = concat_exec_batches(&self.input_schema, &shared.staged)?;
        shared.staged.clear();
        if let Some(r) = shared.reservation.as_mut() {
            r.release_all();
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let n = input_batch.num_rows();
        if n == 0 {
            self.output.seal_checked(ctx)?;
            return Ok(());
        }
        checked_row_count_u32(n, "window")?;

        let (sorted_exec, partitions, peer_start, peer_end, dense_ranks) =
            partition_and_sort(&input_batch, &self.partition_by, &self.order_by, ctx.params)?;
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let mut out_cols = sorted_exec.batch.columns().to_vec();
        out_cols.reserve(self.funcs.len());
        for wf in &self.funcs {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let col = eval_window_column(
                wf,
                &sorted_exec.batch,
                &partitions,
                &peer_start,
                &peer_end,
                &dense_ranks,
                ctx.params,
            )?;
            out_cols.push(col);
        }

        let full_out = if self.output_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(&self.output_schema), n)?
        } else {
            RecordBatch::try_new(Arc::clone(&self.output_schema), out_cols)?
        };
        let full_exec = match sorted_exec.weights {
            Some(w) => ExecBatch::with_weights(full_out, w)?,
            None => ExecBatch::new(full_out),
        };
        let chunk = ctx.target_batch_size();
        let mut offset = 0usize;
        while offset < n {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let len = (n - offset).min(chunk);
            self.output
                .push_batch_checked(full_exec.slice(offset, len), ctx)?;
            offset += len;
        }
        self.output.seal_checked(ctx)?;
        Ok(())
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

    let mut part_evals = Vec::with_capacity(partition_by.len());
    let mut ord_evals = Vec::with_capacity(order_by.len());
    let mut has_dynamic = false;
    for pe in partition_by {
        let cv = pe.eval(&input_batch.batch, params)?;
        if matches!(cv, ColumnarValue::Dynamic(_)) {
            has_dynamic = true;
        }
        part_evals.push(cv);
    }
    for oe in order_by {
        let cv = oe.expr.eval(&input_batch.batch, params)?;
        if matches!(cv, ColumnarValue::Dynamic(_)) {
            has_dynamic = true;
        }
        ord_evals.push(cv);
    }

    let mut perm: Vec<u32> = (0..n_u32).collect();

    if !has_dynamic {
        let mut part_keys = vec![Vec::with_capacity(partition_by.len().saturating_mul(10)); n];
        for cv in &part_evals {
            encode_columnar_sort_key(cv, true, true, &mut part_keys)?;
        }
        let mut ord_keys = vec![Vec::with_capacity(order_by.len().saturating_mul(10)); n];
        for (cv, ob) in ord_evals.iter().zip(order_by.iter()) {
            encode_columnar_sort_key(cv, ob.asc, ob.nulls_first, &mut ord_keys)?;
        }

        perm.sort_by(|&a, &b| {
            part_keys[a as usize]
                .cmp(&part_keys[b as usize])
                .then_with(|| ord_keys[a as usize].cmp(&ord_keys[b as usize]))
        });

        let sorted_batch = reorder_batch(input_batch, &perm)?;

        // Identify partition boundaries.
        let mut partitions = Vec::new();
        let mut p_start = 0usize;
        for i in 1..n {
            if !partition_by.is_empty()
                && part_keys[perm[i - 1] as usize] != part_keys[perm[i] as usize]
            {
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

        // Compute peer groups and dense_ranks per partition (in local 0..part_len indices).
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
                    if pos > 0 && ord_keys[perm[g - 1] as usize] != ord_keys[perm[g] as usize] {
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

        return Ok((sorted_batch, partitions, peer_start, peer_end, dense_ranks));
    }

    // Dynamic fallback for mixed-type PARTITION BY / ORDER BY keys.
    // PARTITION BY groups mixed types infallibly via `OrdValue` total order; ORDER BY uses
    // fallible `compare_sort_values` propagated cleanly by `try_sort_by`.
    try_sort_by(&mut perm, |a, b| {
        for cv in &part_evals {
            let va = cv.value_at(a as usize)?;
            let vb = cv.value_at(b as usize)?;
            let ord = OrdValue(va).cmp(&OrdValue(vb));
            if ord != Ordering::Equal {
                return Ok(ord);
            }
        }
        for (cv, ob) in ord_evals.iter().zip(order_by.iter()) {
            let va = cv.value_at(a as usize)?;
            let vb = cv.value_at(b as usize)?;
            let ord = compare_sort_values(&va, &vb, ob.asc, ob.nulls_first)?;
            if ord != Ordering::Equal {
                return Ok(ord);
            }
        }
        Ok(Ordering::Equal)
    })?;

    let sorted_batch = reorder_batch(input_batch, &perm)?;

    let part_cols_equal = |a: usize, b: usize| -> Result<bool> {
        for cv in &part_evals {
            let va = cv.value_at(a)?;
            let vb = cv.value_at(b)?;
            if OrdValue(va) != OrdValue(vb) {
                return Ok(false);
            }
        }
        Ok(true)
    };

    let ord_cols_equal = |a: usize, b: usize| -> Result<bool> {
        for cv in &ord_evals {
            let va = cv.value_at(a)?;
            let vb = cv.value_at(b)?;
            let eq = match (&va, &vb) {
                (Value::Null, Value::Null) => true,
                (Value::Null, _) | (_, Value::Null) => false,
                _ => matches!(sql_compare(&va, &vb)?, Some(Ordering::Equal)),
            };
            if !eq {
                return Ok(false);
            }
        }
        Ok(true)
    };

    let mut partitions = Vec::new();
    let mut p_start = 0usize;
    for i in 1..n {
        if !partition_by.is_empty() && !part_cols_equal(perm[i - 1] as usize, perm[i] as usize)? {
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
                if pos > 0 && !ord_cols_equal(perm[g - 1] as usize, perm[g] as usize)? {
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
            match off_cv.value_at(i)? {
                Value::Null => out.push(None),
                other => match coerce_value(other, DataType::Int64)? {
                    Value::Int64(k) if k >= 0 => {
                        out.push(Some(usize::try_from(k).unwrap_or(usize::MAX)))
                    }
                    Value::Int64(k) => {
                        return Err(Error::SqlExec(format!(
                            "LAG/LEAD offset must be non-negative, got {k}"
                        )));
                    }
                    _ => unreachable!(),
                },
            }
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
            let target_pos = if is_lag {
                pos.checked_sub(off)
            } else {
                let p = pos.saturating_add(off);
                (p < part_len).then_some(p)
            };
            if let Some(tp) = target_pos {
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
    use crate::exec::pipeline::{Pipeline, execute_pipeline};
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

        let part_err = partition_and_sort(&huge, &[], &[], &[]).unwrap_err();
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
