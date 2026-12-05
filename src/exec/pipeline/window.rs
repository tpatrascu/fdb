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
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, ScalarBuffer};
use arrow_schema::SchemaRef;
use arrow_select::take;

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, compact_sparse_byte_view_record_batch, value_to_array};
use crate::exec::pipeline::agg::encode_columnar_sort_key;
use crate::exec::pipeline::join::concat_record_batches;
use crate::exec::pipeline::sort::{SortKeySpec, compare_sort_values};
use crate::exec::pipeline::spool::SpoolBuffer;
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::sql::binder::{WindowFrameBoundSpec, WindowFrameSpec, WindowFrameUnits, WindowFuncKind};
use crate::sql::expr::sql_compare;
use crate::sql::types::{ColumnReader, coerce_value};
use crate::types::{DataType, Value};

/// Compiled vectorized window function specification.
#[derive(Debug, Clone)]
pub struct VecWindowFunc {
    pub func: WindowFuncKind,
    pub args: Vec<VecExpr>,
    pub frame: WindowFrameSpec,
    pub output_type: DataType,
}

/// Vectorized `Window` pipeline breaker writing `[input_cols..., window_cols...]` into a [`SpoolBuffer`].
pub struct WindowSink {
    input_schema: SchemaRef,
    output_schema: SchemaRef,
    partition_by: Vec<VecExpr>,
    order_by: Vec<SortKeySpec>,
    funcs: Vec<VecWindowFunc>,
    staged: Mutex<Vec<RecordBatch>>,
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
            order_by,
            funcs,
            staged: Mutex::new(Vec::new()),
            output,
        }
    }
}

impl PipelineSink for WindowSink {
    type LocalState = Vec<RecordBatch>;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(Vec::new())
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if !batch.is_empty() {
            local.push(compact_sparse_byte_view_record_batch(batch.batch)?);
        }
        Ok(true)
    }

    fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
        if !local.is_empty() {
            self.staged.lock().unwrap().extend(local);
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let staged = std::mem::take(&mut *self.staged.lock().unwrap());
        if staged.is_empty() {
            self.output.seal();
            return Ok(());
        }

        let input_batch = concat_record_batches(&self.input_schema, &staged)?;
        let n = input_batch.num_rows();
        if n == 0 {
            self.output.seal();
            return Ok(());
        }

        // 1. Evaluate PARTITION BY and ORDER BY keys and sort rows into contiguous sorted partitions.
        let (sorted_batch, partitions, peer_start, peer_end, dense_ranks) =
            partition_and_sort(&input_batch, &self.partition_by, &self.order_by, ctx.params)?;

        // 2. Evaluate each window function column-at-a-time over the sorted batch.
        let mut out_cols = sorted_batch.columns().to_vec();
        out_cols.reserve(self.funcs.len());
        for wf in &self.funcs {
            let col = eval_window_column(
                wf,
                &sorted_batch,
                &partitions,
                &peer_start,
                &peer_end,
                &dense_ranks,
                ctx.params,
            )?;
            out_cols.push(col);
        }

        let full_out = RecordBatch::try_new(Arc::clone(&self.output_schema), out_cols)?;
        let chunk = ctx.target_batch_size();
        let mut batches = Vec::with_capacity(n.div_ceil(chunk));
        let mut offset = 0usize;
        while offset < n {
            let len = (n - offset).min(chunk);
            batches.push(ExecBatch::new(full_out.slice(offset, len)));
            offset += len;
        }
        self.output.push_batches(batches);
        self.output.seal();
        Ok(())
    }
}

/// Partition range `[start, end)` in the sorted batch.
#[derive(Clone, Copy)]
struct PartitionSpan {
    start: usize,
    end: usize,
}

/// Sort `input_batch` by `(partition_by, order_by)` and compute partition spans + peer groups.
#[allow(clippy::type_complexity)]
fn partition_and_sort(
    input_batch: &RecordBatch,
    partition_by: &[VecExpr],
    order_by: &[SortKeySpec],
    params: &[Value],
) -> Result<(
    RecordBatch,
    Vec<PartitionSpan>,
    Vec<usize>,
    Vec<usize>,
    Vec<i64>,
)> {
    let n = input_batch.num_rows();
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
        let cv = pe.eval(input_batch, params)?;
        if matches!(cv, ColumnarValue::Dynamic(_)) {
            has_dynamic = true;
        }
        part_evals.push(cv);
    }
    for oe in order_by {
        let cv = oe.expr.eval(input_batch, params)?;
        if matches!(cv, ColumnarValue::Dynamic(_)) {
            has_dynamic = true;
        }
        ord_evals.push(cv);
    }

    let mut perm: Vec<u32> = (0..n as u32).collect();

    if !has_dynamic {
        let mut part_keys = vec![Vec::with_capacity(partition_by.len() * 10); n];
        for cv in &part_evals {
            encode_columnar_sort_key(cv, true, true, &mut part_keys)?;
        }
        let mut ord_keys = vec![Vec::with_capacity(order_by.len() * 10); n];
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
    let mut sort_err: Option<Error> = None;
    perm.sort_by(|&a, &b| {
        if sort_err.is_some() {
            return Ordering::Equal;
        }
        for cv in &part_evals {
            let va = match cv.value_at(a as usize) {
                Ok(v) => v,
                Err(e) => {
                    sort_err = Some(e);
                    return Ordering::Equal;
                }
            };
            let vb = match cv.value_at(b as usize) {
                Ok(v) => v,
                Err(e) => {
                    sort_err = Some(e);
                    return Ordering::Equal;
                }
            };
            match compare_sort_values(&va, &vb, true, true) {
                Ok(Ordering::Equal) => {}
                Ok(o) => return o,
                Err(e) => {
                    sort_err = Some(e);
                    return Ordering::Equal;
                }
            }
        }
        for (cv, ob) in ord_evals.iter().zip(order_by.iter()) {
            let va = match cv.value_at(a as usize) {
                Ok(v) => v,
                Err(e) => {
                    sort_err = Some(e);
                    return Ordering::Equal;
                }
            };
            let vb = match cv.value_at(b as usize) {
                Ok(v) => v,
                Err(e) => {
                    sort_err = Some(e);
                    return Ordering::Equal;
                }
            };
            match compare_sort_values(&va, &vb, ob.asc, ob.nulls_first) {
                Ok(Ordering::Equal) => {}
                Ok(o) => return o,
                Err(e) => {
                    sort_err = Some(e);
                    return Ordering::Equal;
                }
            }
        }
        Ordering::Equal
    });
    if let Some(e) = sort_err {
        return Err(e);
    }

    let sorted_batch = reorder_batch(input_batch, &perm)?;

    let cols_equal = |evals: &[ColumnarValue], a: usize, b: usize| -> Result<bool> {
        for cv in evals {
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
        if !partition_by.is_empty()
            && !cols_equal(&part_evals, perm[i - 1] as usize, perm[i] as usize)?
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
                if pos > 0 && !cols_equal(&ord_evals, perm[g - 1] as usize, perm[g] as usize)? {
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

fn reorder_batch(batch: &RecordBatch, perm: &[u32]) -> Result<RecordBatch> {
    if batch.num_columns() == 0 {
        return Ok(batch.clone());
    }
    let is_identity = perm.iter().enumerate().all(|(i, &p)| i as u32 == p);
    if is_identity {
        return Ok(batch.clone());
    }
    let idx = UInt32Array::from(perm.to_vec());
    Ok(take::take_record_batch(batch, &idx)?)
}

#[inline]
fn resolve_frame_bounds(
    frame: WindowFrameSpec,
    pos: usize,
    part_len: usize,
    peer_start_local: usize,
    peer_end_local: usize,
) -> (isize, isize) {
    let i_s = pos as isize;
    let last = (part_len as isize) - 1;
    match frame.units {
        WindowFrameUnits::Rows => {
            let lo = match frame.start {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::Preceding(n) => i_s - (n as isize),
                WindowFrameBoundSpec::CurrentRow => i_s,
                WindowFrameBoundSpec::Following(n) => i_s + (n as isize),
                WindowFrameBoundSpec::UnboundedFollowing => last,
            };
            let hi = match frame.end {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::Preceding(n) => i_s - (n as isize),
                WindowFrameBoundSpec::CurrentRow => i_s,
                WindowFrameBoundSpec::Following(n) => i_s + (n as isize),
                WindowFrameBoundSpec::UnboundedFollowing => last,
            };
            (lo, hi)
        }
        WindowFrameUnits::Range => {
            let lo = match frame.start {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::CurrentRow => peer_start_local as isize,
                WindowFrameBoundSpec::UnboundedFollowing => last,
                _ => 0,
            };
            let hi = match frame.end {
                WindowFrameBoundSpec::UnboundedPreceding => 0,
                WindowFrameBoundSpec::CurrentRow => peer_end_local as isize,
                WindowFrameBoundSpec::UnboundedFollowing => last,
                _ => last,
            };
            (lo, hi)
        }
    }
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
                    let (lo, hi) =
                        resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g]);
                    if lo > hi || lo >= part_len as isize || hi < 0 {
                        vals.push(0i64);
                    } else {
                        let lo_u = lo.max(0) as usize;
                        let hi_u = (hi as usize).min(part_len - 1);
                        vals.push((hi_u - lo_u + 1) as i64);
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
    let is_lag = wf.func == WindowFuncKind::Lag;

    // Evaluate offset column (arg 1) if present.
    let offsets: Vec<Option<usize>> = if wf.args.len() >= 2 {
        let off_cv = wf.args[1].eval(sorted_batch, params)?;
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            match off_cv.value_at(i)? {
                Value::Null => out.push(None),
                other => match coerce_value(other, DataType::Int64)? {
                    Value::Int64(k) if k >= 0 => out.push(Some(k as usize)),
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
                target_idx[g] = Some((span.start + tp) as u32);
            }
        }
    }

    let val_arr = wf.args[0].eval_array(sorted_batch, params, wf.output_type)?;
    let default_arr = if wf.args.len() == 3 {
        Some(wf.args[2].eval_array(sorted_batch, params, wf.output_type)?)
    } else {
        None
    };

    // Fast path when no default argument is supplied: single Arrow `take` with nullable UInt32Array!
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
    let is_first = wf.func == WindowFuncKind::FirstValue;
    let val_arr = wf.args[0].eval_array(sorted_batch, params, wf.output_type)?;

    let mut pick_idx: Vec<Option<u32>> = Vec::with_capacity(n);
    for span in partitions {
        let part_len = span.end - span.start;
        for pos in 0..part_len {
            let g = span.start + pos;
            let (lo, hi) =
                resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g]);
            if lo > hi || lo >= part_len as isize || hi < 0 {
                pick_idx.push(None);
            } else {
                let lo_u = lo.max(0) as usize;
                let hi_u = (hi as usize).min(part_len - 1);
                let chosen = if is_first { lo_u } else { hi_u };
                pick_idx.push(Some((span.start + chosen) as u32));
            }
        }
    }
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
    let cv = wf.args[0].eval(sorted_batch, params)?;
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
            let (lo, hi) =
                resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g]);
            if lo > hi || lo >= part_len as isize || hi < 0 {
                vals.push(0i64);
            } else {
                let lo_u = lo.max(0) as usize;
                let hi_u = (hi as usize).min(part_len - 1);
                vals.push(prefix[hi_u + 1] - prefix[lo_u]);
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

    match wf.output_type {
        DataType::Float64 | DataType::Float32 => {
            let arr = wf.args[0].eval_array(sorted_batch, params, DataType::Float64)?;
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
                        let (lo, hi) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        );
                        if lo > hi || lo >= part_len as isize || hi < 0 {
                            has_null = true;
                            continue;
                        }
                        let hi_u = (hi as usize).min(part_len - 1);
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
                        let (lo, hi) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        );
                        if lo > hi || lo >= part_len as isize || hi < 0 {
                            has_null = true;
                            continue;
                        }
                        let lo_u = lo.max(0) as usize;
                        let hi_u = (hi as usize).min(part_len - 1);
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
            let arr = wf.args[0].eval_array(sorted_batch, params, DataType::UInt64)?;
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
                        let (lo, hi) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        );
                        if lo > hi || lo >= part_len as isize || hi < 0 {
                            has_null = true;
                            continue;
                        }
                        let hi_u = (hi as usize).min(part_len - 1);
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
                        let (lo, hi) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        );
                        if lo > hi || lo >= part_len as isize || hi < 0 {
                            has_null = true;
                            continue;
                        }
                        let lo_u = lo.max(0) as usize;
                        let hi_u = (hi as usize).min(part_len - 1);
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
            let arr = wf.args[0].eval_array(sorted_batch, params, DataType::Int64)?;
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            let av = a.values();
            let mut vals = vec![0i64; n];
            let mut valid = BooleanBufferBuilder::new(n);
            valid.append_n(n, false);
            let mut has_null = false;

            for span in partitions {
                let part_len = span.end - span.start;
                if is_unbounded_prefix {
                    let mut running = 0i64;
                    let mut saw = false;
                    let mut cursor = 0usize;
                    for pos in 0..part_len {
                        let g = span.start + pos;
                        let (lo, hi) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        );
                        if lo > hi || lo >= part_len as isize || hi < 0 {
                            has_null = true;
                            continue;
                        }
                        let hi_u = (hi as usize).min(part_len - 1);
                        while cursor <= hi_u {
                            let cg = span.start + cursor;
                            if !a.is_null(cg) {
                                running = running
                                    .checked_add(av[cg])
                                    .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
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
                        let (lo, hi) = resolve_frame_bounds(
                            wf.frame,
                            pos,
                            part_len,
                            peer_start[g],
                            peer_end[g],
                        );
                        if lo > hi || lo >= part_len as isize || hi < 0 {
                            has_null = true;
                            continue;
                        }
                        let lo_u = lo.max(0) as usize;
                        let hi_u = (hi as usize).min(part_len - 1);
                        let mut sum = 0i64;
                        let mut saw = false;
                        for p in lo_u..=hi_u {
                            let pg = span.start + p;
                            if !a.is_null(pg) {
                                sum = sum
                                    .checked_add(av[pg])
                                    .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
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
    let cv = wf.args[0].eval(sorted_batch, params)?;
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
                let (lo, hi) =
                    resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g]);
                if lo > hi || lo >= part_len as isize || hi < 0 {
                    has_null = true;
                    continue;
                }
                let hi_u = (hi as usize).min(part_len - 1);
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
                let (lo, hi) =
                    resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g]);
                if lo > hi || lo >= part_len as isize || hi < 0 {
                    has_null = true;
                    continue;
                }
                let lo_u = lo.max(0) as usize;
                let hi_u = (hi as usize).min(part_len - 1);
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
    let is_min = wf.func == WindowFuncKind::Min;
    let want = if is_min {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    let is_unbounded_prefix = matches!(wf.frame.start, WindowFrameBoundSpec::UnboundedPreceding);
    let arr = wf.args[0].eval_array(sorted_batch, params, wf.output_type)?;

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
                let (lo, hi) =
                    resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g]);
                if lo > hi || lo >= part_len as isize || hi < 0 {
                    continue;
                }
                let hi_u = (hi as usize).min(part_len - 1);
                while cursor <= hi_u {
                    let cg = span.start + cursor;
                    if !arr.is_null(cg) && best.is_none_or(|b| cmp_at(cg, b) == want) {
                        best = Some(cg);
                    }
                    cursor += 1;
                }
                pick_idx[g] = best.map(|b| b as u32);
            }
        } else {
            for pos in 0..part_len {
                let g = span.start + pos;
                let (lo, hi) =
                    resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g]);
                if lo > hi || lo >= part_len as isize || hi < 0 {
                    continue;
                }
                let lo_u = lo.max(0) as usize;
                let hi_u = (hi as usize).min(part_len - 1);
                let mut best: Option<usize> = None;
                for p in lo_u..=hi_u {
                    let pg = span.start + p;
                    if !arr.is_null(pg) && best.is_none_or(|b| cmp_at(pg, b) == want) {
                        best = Some(pg);
                    }
                }
                pick_idx[g] = best.map(|b| b as u32);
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
}
