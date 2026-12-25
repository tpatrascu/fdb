use super::*;

/// Partition range `[start, end)` in the sorted batch.
#[derive(Debug, Clone, Copy)]
pub(super) struct PartitionSpan {
    pub(super) start: usize,
    pub(super) end: usize,
}

/// Sort `input_batch` by `(partition_by, order_by)` and compute partition spans + peer groups.
#[allow(clippy::type_complexity)]
pub(super) fn partition_and_sort(
    input_batch: &ExecBatch,
    partition_by: &[VecExpr],
    order_by: &[SortKeySpec],
    params: &[Value],
    ctx: Option<&ExecContext<'_>>,
    tie_rows: bool,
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
            memory.try_grow(crate::exec::pipeline::sort::owned_column_bytes(
                &cv,
                &input_batch.batch,
            ))?;
        }
        ord_evals.push(cv);
    }
    let has_dynamic = ord_evals
        .iter()
        .any(|cv| matches!(cv, ColumnarValue::Dynamic(_)));
    let mut perm: Vec<u32> = (0..n_u32).collect();
    let mut ord_keys = EncodedKeys::new();
    if !has_dynamic {
        let columns = ord_evals.iter().zip(order_by);
        let columns: Vec<_> = columns.map(|(cv, o)| KeyColumn::plain(cv, o)).collect();
        ord_keys = encode_keys(&columns, None, n, memory.as_mut())?;
    } else if let Some(memory) = memory.as_mut() {
        let max_payload = crate::exec::pipeline::sort::max_value_heap_bytes(&ord_evals, n)?;
        memory.try_grow(max_payload.saturating_mul(2))?;
    }

    let compare_order = |a: usize, b: usize| -> Result<Ordering> {
        if !has_dynamic {
            return Ok(ord_keys.key_at(a).cmp(ord_keys.key_at(b)));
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

    let ties = match tie_rows {
        true => Some(encode_keys(
            &[],
            Some(&input_batch.batch),
            n,
            memory.as_mut(),
        )?),
        false => None,
    };
    let tie = |a: u32, b: u32| {
        ties.as_ref().map_or(Ordering::Equal, |t| {
            t.key_at(a as usize).cmp(t.key_at(b as usize))
        })
    };
    let compare_part = |a: u32, b: u32| {
        part_keys
            .key_at(a as usize)
            .cmp(part_keys.key_at(b as usize))
    };
    if has_dynamic {
        try_sort_by(&mut perm, |a, b| {
            let part_order = compare_part(a, b);
            if part_order == Ordering::Equal {
                compare_order(a as usize, b as usize).map(|o| o.then_with(|| tie(a, b)))
            } else {
                Ok(part_order)
            }
        })?;
    } else {
        let tie_bytes = ties.as_ref().map_or(0, |ties| ties.bytes.len());
        let key_bytes = part_keys.bytes.len() + ord_keys.bytes.len() + tie_bytes;
        stop::sort(&mut perm, key_bytes, |&a, &b| {
            compare_part(a, b)
                .then_with(|| ord_keys.key_at(a as usize).cmp(ord_keys.key_at(b as usize)))
                .then_with(|| tie(a, b))
        })?;
    }

    let mut copies = 0;
    if stop::copies_twice(n) {
        let columns = input_batch.batch.columns().iter();
        let largest = columns.map(|column| column.get_array_memory_size()).max();
        copies = largest.unwrap_or_default();
    }
    if let Some(memory) = memory.as_mut() {
        memory.try_grow(copies)?;
    }
    let sorted_batch = reorder_batch(input_batch, &perm)?;
    if let Some(memory) = memory.as_mut() {
        memory.shrink(copies);
    }

    let mut partitions = Vec::new();
    let mut p_start = 0usize;
    let mut poller = Poller::default();
    for i in 1..n {
        poller.spend(16)?;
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
                poller.spend(16)?;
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

pub(super) fn reorder_batch(batch: &ExecBatch, perm: &[u32]) -> Result<ExecBatch> {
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
    stop::take_batch(batch, &idx)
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
                .runtime_type()
                .is_some_and(|dt| coercion_is_infallible(dt, target_type)))
}

/// Compute the exact per-row active mask for rows referenced by at least one non-empty frame.
fn frame_active_rows(
    frame: WindowFrameSpec,
    n: usize,
    partitions: &[PartitionSpan],
    peer_start: &[usize],
    peer_end: &[usize],
) -> Result<Vec<bool>> {
    let mut poller = Poller::default();
    let mut diff = vec![0i64; n + 1];
    for span in partitions {
        let part_len = span.end - span.start;
        for pos in 0..part_len {
            poller.spend(0)?;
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
    Ok(active)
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
    stop::take(sub_arr.as_ref(), &scatter)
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
            Ok(ColumnarValue::Array(stop::take(
                sub_arr.as_ref(),
                &scatter,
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
pub(super) fn resolve_frame_bounds(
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
        WindowFrameUnits::Range | WindowFrameUnits::RangeMicros => {
            // Offset frames receive their precomputed endpoints here.
            let lo = if frame.start == WindowFrameBoundSpec::UnboundedPreceding
                && !frame.has_range_offset()
            {
                0
            } else {
                peer_start_local
            };
            let hi = if frame.end == WindowFrameBoundSpec::UnboundedFollowing
                && !frame.has_range_offset()
            {
                part_len - 1
            } else {
                peer_end_local
            };
            (lo as i128, hi as i128)
        }
    };
    if lo > hi || lo > last || hi < 0 {
        return None;
    }
    let lo_u = lo.max(0) as usize;
    let hi_u = hi.min(last) as usize;
    Some((lo_u, hi_u))
}

pub(super) fn eval_window_column(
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
        WindowFuncKind::FirstValue | WindowFuncKind::LastValue | WindowFuncKind::NthValue => {
            eval_first_last_value(wf, sorted_batch, partitions, peer_start, peer_end, params)
        }
        WindowFuncKind::CountStar => {
            let mut vals = Vec::with_capacity(n);
            let mut poller = Poller::default();
            for span in partitions {
                let part_len = span.end - span.start;
                for pos in 0..part_len {
                    poller.spend(0)?;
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
        let mut poller = Poller::default();
        for i in 0..n {
            poller.spend(64)?;
            out.push(window_offset(off_cv.value_at(i)?)?);
        }
        out
    } else {
        vec![Some(1); n]
    };

    // Determine target row index for each row (`None` => use default / NULL).
    let mut target_idx: Vec<Option<u32>> = vec![None; n];
    let mut offset_is_null: Vec<bool> = vec![false; n];
    let mut poller = Poller::default();
    for span in partitions {
        let part_len = span.end - span.start;
        for pos in 0..part_len {
            poller.spend(0)?;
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
        return stop::take(val_arr.as_ref(), &idx);
    };

    let values = ColumnReader::from_array(val_arr.as_ref())?;
    let defaults = ColumnReader::from_array(default_arr.as_ref())?;
    let mut vals = Vec::with_capacity(n);
    for i in 0..n {
        poller.spend(64)?;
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

pub(super) fn window_offset(value: Value) -> Result<Option<usize>> {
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

/// Position of the `n`th row of the frame `lo..=hi`, or `None` past its end or for NULL `n`.
pub(super) fn nth_target(n: Value, lo: usize, hi: usize) -> Result<Option<usize>> {
    match coerce_value(n, DataType::Int64)? {
        Value::Null => Ok(None),
        Value::Int64(n) if n > 0 => Ok(usize::try_from(n - 1)
            .ok()
            .and_then(|skip| lo.checked_add(skip))
            .filter(|&target| target <= hi)),
        _ => Err(Error::SqlExec(
            "argument of NTH_VALUE must be greater than zero".into(),
        )),
    }
}

pub(super) fn offset_target(is_lag: bool, pos: usize, offset: usize, len: usize) -> Option<usize> {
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
    let nth = match wf.func {
        WindowFuncKind::NthValue => Some(wf.args[1].eval(sorted_batch, params)?),
        _ => None,
    };

    let mut pick_idx: Vec<Option<u32>> = Vec::with_capacity(n);
    let mut poller = Poller::default();
    for span in partitions {
        let part_len = span.end - span.start;
        for pos in 0..part_len {
            poller.spend(16)?;
            let g = span.start + pos;
            if let Some((lo_u, hi_u)) =
                resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g])
            {
                let chosen = match (&nth, wf.func) {
                    (Some(nth), _) => nth_target(nth.value_at(g)?, lo_u, hi_u)?,
                    (None, WindowFuncKind::FirstValue) => Some(lo_u),
                    (None, _) => Some(hi_u),
                };
                pick_idx.push(
                    chosen
                        .map(|pos| {
                            checked_row_count_u32(
                                span.start + pos,
                                "window first/last value target",
                            )
                        })
                        .transpose()?,
                );
            } else {
                if let Some(nth) = &nth {
                    nth_target(nth.value_at(g)?, 0, 0)?;
                }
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
    stop::take(val_arr.as_ref(), &idx)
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
        let active = frame_active_rows(wf.frame, n, partitions, peer_start, peer_end)?;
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
    let mut poller = Poller::default();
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
            poller.spend(16)?;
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
    let target = match wf.output_type {
        DataType::Float32 | DataType::Float64 => DataType::Float64,
        DataType::Int32 | DataType::Int64 => DataType::Int64,
        DataType::UInt64 => DataType::UInt64,
        _ => return Err(Error::InvalidSchema("non-numeric SUM window".into())),
    };
    let arr = if expr_array_may_fail(&wf.args[0], target) {
        let active = frame_active_rows(wf.frame, n, partitions, peer_start, peer_end)?;
        eval_array_active_mask(&wf.args[0], sorted_batch, &active, params, target)?
    } else {
        wf.args[0].eval_array(sorted_batch, params, target)?
    };
    // Bind the typed array once, outside both frame cursors.
    macro_rules! typed_sum {
        ($array:ty,$variant:ident) => {{
            let a = arr.as_any().downcast_ref::<$array>().unwrap();
            rolling_numeric(wf, n, partitions, peer_start, peer_end, |i| {
                Ok(if a.is_null(i) {
                    Value::Null
                } else {
                    Value::$variant(a.value(i))
                })
            })
        }};
    }
    match target {
        DataType::Float64 => typed_sum!(Float64Array, Float64),
        DataType::UInt64 => typed_sum!(UInt64Array, UInt64),
        _ => typed_sum!(Int64Array, Int64),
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
                wf.args[0].runtime_type(),
                Some(
                    DataType::Int32
                        | DataType::Int64
                        | DataType::UInt64
                        | DataType::Float32
                        | DataType::Float64
                )
            ));
    let cv = if avg_may_fail {
        let active = frame_active_rows(wf.frame, n, partitions, peer_start, peer_end)?;
        eval_cv_active_mask(&wf.args[0], sorted_batch, &active, params)?
    } else {
        wf.args[0].eval(sorted_batch, params)?
    };
    rolling_numeric(wf, n, partitions, peer_start, peer_end, |i| cv.value_at(i))
}

/// Both frame endpoints advance monotonically within each partition. Each
/// input enters and leaves at most once. Skip gaps entirely, so an excluded
/// row can never cause a conversion or arithmetic failure.
fn rolling_numeric(
    wf: &VecWindowFunc,
    n: usize,
    partitions: &[PartitionSpan],
    peer_start: &[usize],
    peer_end: &[usize],
    value: impl Fn(usize) -> Result<Value>,
) -> Result<ArrayRef> {
    use arrow_array::builder::{Float64Builder, Int64Builder, UInt64Builder};
    fn sweep(
        wf: &VecWindowFunc,
        partitions: &[PartitionSpan],
        peer_start: &[usize],
        peer_end: &[usize],
        value: impl Fn(usize) -> Result<Value>,
        mut emit: impl FnMut(Value),
    ) -> Result<()> {
        let mut poller = Poller::default();
        for span in partitions {
            let len = span.end - span.start;
            let mut acc = StreamAggAcc::new(wf.func, wf.output_type)
                .ok_or_else(|| Error::InvalidSchema("invalid numeric window".into()))?;
            let (mut start, mut end) = (0, 0);
            for pos in 0..len {
                let g = span.start + pos;
                let Some((lo, hi)) =
                    resolve_frame_bounds(wf.frame, pos, len, peer_start[g], peer_end[g])
                else {
                    emit(Value::Null);
                    continue;
                };
                poller.spend(64)?;
                for i in start..lo.min(end) {
                    poller.spend(64)?;
                    acc.apply(value(span.start + i)?, wf.output_type, -1)?;
                }
                for i in end.max(lo)..=hi {
                    poller.spend(64)?;
                    acc.update(value(span.start + i)?, wf.output_type)?;
                }
                (start, end) = (lo, hi + 1);
                emit(acc.current_value()?);
            }
        }
        Ok(())
    }
    macro_rules! collect {
        ($builder:ty,$variant:ident) => {{
            let mut out = <$builder>::with_capacity(n);
            sweep(wf, partitions, peer_start, peer_end, value, |v| match v {
                Value::$variant(x) => out.append_value(x),
                Value::Null => out.append_null(),
                _ => unreachable!("numeric window output must match its accumulator"),
            })?;
            Ok(Arc::new(out.finish()))
        }};
    }
    match wf.output_type {
        DataType::Float32 | DataType::Float64 => collect!(Float64Builder, Float64),
        DataType::UInt64 => collect!(UInt64Builder, UInt64),
        _ => collect!(Int64Builder, Int64),
    }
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
    let arr = if expr_array_may_fail(&wf.args[0], wf.output_type) {
        let active = frame_active_rows(wf.frame, n, partitions, peer_start, peer_end)?;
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
            DataType::List { .. } => {
                let va = crate::exec::batch::extract_value_at(arr.as_ref(), a_idx).unwrap();
                let vb = crate::exec::batch::extract_value_at(arr.as_ref(), b_idx).unwrap();
                crate::sql::expr::sql_compare(&va, &vb).unwrap().unwrap()
            }
        }
    };

    let mut poller = Poller::default();
    for span in partitions {
        let part_len = span.end - span.start;
        let mut queue = VecDeque::new();
        let mut next = 0;
        for pos in 0..part_len {
            poller.spend(16)?;
            let g = span.start + pos;
            let Some((lo, hi)) =
                resolve_frame_bounds(wf.frame, pos, part_len, peer_start[g], peer_end[g])
            else {
                continue;
            };
            while queue.front().is_some_and(|&i| i < span.start + lo) {
                queue.pop_front();
            }
            next = next.max(lo);
            while next <= hi {
                poller.spend(16)?;
                let i = span.start + next;
                if !arr.is_null(i) {
                    while queue.back().is_some_and(|&j| cmp_at(i, j) == want) {
                        queue.pop_back();
                    }
                    queue.push_back(i);
                }
                next += 1;
            }
            pick_idx[g] = queue.front().map(|&i| i as u32);
        }
    }

    let idx = UInt32Array::from(pick_idx);
    stop::take(arr.as_ref(), &idx)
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
        dt @ DataType::List { .. } => crate::exec::batch::values_to_arrow_array(vals, dt),
    }
}
