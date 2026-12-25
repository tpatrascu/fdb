use super::*;

pub(super) fn eval_binary_concat(
    lhs: &ColumnarValue,
    rhs: &ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if matches!(lhs, ColumnarValue::Scalar(Value::Null))
        || matches!(rhs, ColumnarValue::Scalar(Value::Null))
    {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if let (ColumnarValue::Scalar(a), ColumnarValue::Scalar(b)) = (lhs, rhs) {
        return Ok(ColumnarValue::Scalar(Value::VarChar(format!(
            "{}{}",
            format_value(a),
            format_value(b)
        ))));
    }

    match (string_views(lhs), string_views(rhs), lhs, rhs) {
        (Some(left), Some(right), _, _) => {
            return Ok(concat_string_views(left.iter().zip(right.iter()), len));
        }
        (Some(left), _, _, ColumnarValue::Scalar(Value::VarChar(right))) => {
            let right = std::iter::repeat(Some(right.as_str()));
            return Ok(concat_string_views(left.iter().zip(right), len));
        }
        (_, Some(right), ColumnarValue::Scalar(Value::VarChar(left)), _) => {
            let left = std::iter::repeat(Some(left.as_str()));
            return Ok(concat_string_views(left.zip(right.iter()), len));
        }
        _ => {}
    }

    let mut builder = StringViewBuilder::with_capacity(len);
    let mut buf = String::new();
    for i in 0..len {
        let lv = lhs.value_at(i)?;
        let rv = rhs.value_at(i)?;
        if matches!(lv, Value::Null) || matches!(rv, Value::Null) {
            builder.append_null();
        } else {
            buf.clear();
            buf.push_str(&format_value(&lv));
            buf.push_str(&format_value(&rv));
            builder.append_value(&buf);
        }
    }
    Ok(ColumnarValue::Array(Arc::new(builder.finish())))
}

fn concat_string_views<'a>(
    pairs: impl Iterator<Item = (Option<&'a str>, Option<&'a str>)>,
    len: usize,
) -> ColumnarValue {
    let mut builder = StringViewBuilder::with_capacity(len);
    let mut buf = String::new();
    for (left, right) in pairs {
        if let (Some(left), Some(right)) = (left, right) {
            buf.clear();
            buf.push_str(left);
            buf.push_str(right);
            builder.append_value(&buf);
        } else {
            builder.append_null();
        }
    }
    ColumnarValue::Array(Arc::new(builder.finish()))
}

// =========================================================================
// Active-Row Short-Circuiting CASE WHEN
// =========================================================================

pub(super) fn take_columnar_value(val: &ColumnarValue, indices: &[u32]) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(v.clone())),
        ColumnarValue::Array(arr) => {
            let idx_arr = UInt32Array::from(indices.to_vec());
            Ok(ColumnarValue::Array(take::take(
                arr.as_ref(),
                &idx_arr,
                None,
            )?))
        }
        ColumnarValue::Dynamic(vals) => {
            let mut sub = Vec::with_capacity(indices.len());
            for &idx in indices {
                sub.push(vals[idx as usize].clone());
            }
            Ok(ColumnarValue::Dynamic(sub))
        }
    }
}

pub(super) fn eval_case(
    operand: Option<&VecExpr>,
    when_then: &[(VecExpr, VecExpr)],
    else_expr: Option<&VecExpr>,
    batch: &RecordBatch,
    params: &[Value],
    branch_types: BranchTypes,
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let op_val = operand
        .map(|o| o.eval_non_empty(batch, params))
        .transpose()?;
    let op_type = operand.map(|expr| expr.eval_properties().runtime_type);

    let mut remaining: Vec<u32> = (0..len as u32).collect();
    let mut segments: Vec<(Vec<u32>, ColumnarValue)> = Vec::new();

    for (when_e, then_e) in when_then {
        if remaining.is_empty() {
            break;
        }
        let properties = when_e.eval_properties();
        let needs_selection = match op_type {
            Some(lhs) => properties.needs_comparison_selection(lhs),
            None => properties.needs_predicate_selection(),
        };
        let sub = (remaining.len() < len && needs_selection)
            .then(|| take_sub_batch(when_e, batch, &remaining))
            .transpose()?;
        let when_batch = sub.as_ref().unwrap_or(batch);
        let when_val = when_e.eval_non_empty(when_batch, params)?;
        let when_len = when_batch.num_rows();
        let cond_mask = match &op_val {
            Some(lhs) => {
                let selected_lhs = sub
                    .as_ref()
                    .map(|_| take_columnar_value(lhs, &remaining))
                    .transpose()?;
                let lhs = selected_lhs.as_ref().unwrap_or(lhs);
                bool_3vl_to_mask(&eval_binary_cmp(lhs, BinaryOp::Eq, &when_val, when_len)?)
            }
            None => when_val.into_bool_mask(when_len)?,
        };
        let matched_at = |pos, orig| cond_mask.value(if sub.is_some() { pos } else { orig });
        let true_count = if when_len == remaining.len() {
            cond_mask.true_count()
        } else {
            remaining
                .iter()
                .filter(|&&orig| cond_mask.value(orig as usize))
                .count()
        };
        if true_count == 0 {
            continue;
        }

        if true_count == remaining.len() {
            let taken = std::mem::take(&mut remaining);
            let result = eval_case_result(then_e, batch, params, &taken)?;
            segments.push((taken, result));
            break;
        }

        let mut matched = Vec::with_capacity(true_count);
        let mut next_remaining = Vec::with_capacity(remaining.len() - true_count);
        for (pos, &orig) in remaining.iter().enumerate() {
            if matched_at(pos, orig as usize) {
                matched.push(orig);
            } else {
                next_remaining.push(orig);
            }
        }
        let result = eval_case_result(then_e, batch, params, &matched)?;
        segments.push((matched, result));
        remaining = next_remaining;
    }

    if !remaining.is_empty() {
        let result = match else_expr {
            Some(expr) => eval_case_result(expr, batch, params, &remaining)?,
            None => ColumnarValue::Scalar(Value::Null),
        };
        segments.push((remaining, result));
    }

    assemble_segments(segments, len, branch_types)
}

fn eval_case_result(
    expr: &VecExpr,
    batch: &RecordBatch,
    params: &[Value],
    matched: &[u32],
) -> Result<ColumnarValue> {
    if matched.len() == batch.num_rows() {
        expr.eval_non_empty(batch, params)
    } else if !expr.eval_properties().needs_selection() {
        let result = expr.eval_non_empty(batch, params)?;
        take_columnar_value(&result, matched)
    } else {
        // WHEN and THEN can reference different operands even when every
        // remaining row matched. Gather the result's dependencies separately.
        let sub = take_sub_batch(expr, batch, matched)?;
        expr.eval_non_empty(&sub, params)
    }
}

pub(super) fn assemble_segments(
    mut segments: Vec<(Vec<u32>, ColumnarValue)>,
    len: usize,
    branch_types: BranchTypes,
) -> Result<ColumnarValue> {
    if segments.is_empty() {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    // A single full segment is already in row order. Only revisit its type if it is
    // dynamic and this is the result boundary.
    let single_full_segment = segments.len() == 1 && segments[0].0.len() == len;
    if single_full_segment
        && (branch_types == BranchTypes::Exact
            || !matches!(segments[0].1, ColumnarValue::Dynamic(_)))
    {
        return Ok(segments.pop().unwrap().1);
    }

    let common = {
        let mut types = segments.iter().flat_map(|(_, segment)| {
            let values = match segment {
                ColumnarValue::Dynamic(values) => values.as_slice(),
                _ => &[],
            };
            segment
                .data_type()
                .into_iter()
                .chain(values.iter().filter_map(value_data_type))
        });
        let Some(first) = types.next() else {
            return Ok(ColumnarValue::Scalar(Value::Null));
        };
        types.try_fold(first, |a, b| match branch_types {
            BranchTypes::Exact => (a == b).then_some(a),
            BranchTypes::LosslessArrow => lossless_common_type(a, b),
        })
    };

    let Some(target_dt) = common else {
        if single_full_segment {
            return Ok(segments.pop().unwrap().1);
        }
        let mut out = vec![Value::Null; len];
        for (indices, seg_val) in segments {
            for (pos, &orig) in indices.iter().enumerate() {
                out[orig as usize] = seg_val.value_at(pos)?;
            }
        }
        return Ok(ColumnarValue::Dynamic(out));
    };
    if single_full_segment {
        let arr = segments.pop().unwrap().1.into_array(len, target_dt)?;
        return Ok(ColumnarValue::Array(arr));
    }

    // Scatter typed Arrow segments into one concrete Arrow array of `target_dt`.
    let mut out_arrays: Vec<(Vec<u32>, ArrayRef)> = Vec::with_capacity(segments.len());
    for (indices, seg_val) in segments {
        let seg_len = indices.len();
        let arr = seg_val.into_array(seg_len, target_dt)?;
        out_arrays.push((indices, arr));
    }
    let scattered = scatter_typed_segments(&out_arrays, target_dt, len);
    Ok(ColumnarValue::Array(scattered))
}

fn scatter_typed_segments(segments: &[(Vec<u32>, ArrayRef)], dt: DataType, len: usize) -> ArrayRef {
    macro_rules! scatter_prim {
        ($arr_ty:ty, $val_ty:ty, $zero:expr) => {{
            let mut vals = vec![$zero; len];
            let mut valid = BooleanBufferBuilder::new(len);
            valid.append_n(len, false);
            let mut has_nulls = false;
            for (indices, arr) in segments {
                let a = arr.as_any().downcast_ref::<$arr_ty>().unwrap();
                let av = a.values();
                for (pos, &orig) in indices.iter().enumerate() {
                    if a.is_null(pos) {
                        has_nulls = true;
                    } else {
                        vals[orig as usize] = av[pos];
                        valid.set_bit(orig as usize, true);
                    }
                }
            }
            let nulls = has_nulls.then(|| NullBuffer::new(valid.finish()));
            Arc::new(<$arr_ty>::new(ScalarBuffer::from(vals), nulls)) as ArrayRef
        }};
    }

    match dt {
        DataType::Bool => {
            let mut vals = vec![None; len];
            for (indices, arr) in segments {
                let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                for (pos, &orig) in indices.iter().enumerate() {
                    vals[orig as usize] = (!a.is_null(pos)).then(|| a.value(pos));
                }
            }
            Arc::new(BooleanArray::from(vals))
        }
        DataType::Int32 => scatter_prim!(Int32Array, i32, 0i32),
        DataType::Int64 => scatter_prim!(Int64Array, i64, 0i64),
        DataType::UInt64 => scatter_prim!(UInt64Array, u64, 0u64),
        DataType::Float32 => scatter_prim!(Float32Array, f32, 0.0f32),
        DataType::Float64 => scatter_prim!(Float64Array, f64, 0.0f64),
        DataType::Timestamp => scatter_prim!(TimestampMicrosecondArray, i64, 0i64),
        DataType::VarChar => {
            let mut slots: Vec<Option<(usize, usize)>> = vec![None; len];
            for (seg_idx, (indices, arr)) in segments.iter().enumerate() {
                let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                for (pos, &orig) in indices.iter().enumerate() {
                    if !a.is_null(pos) {
                        slots[orig as usize] = Some((seg_idx, pos));
                    }
                }
            }
            let mut builder = StringViewBuilder::with_capacity(len);
            for slot in slots {
                match slot {
                    None => builder.append_null(),
                    Some((seg_idx, pos)) => {
                        let a = segments[seg_idx]
                            .1
                            .as_any()
                            .downcast_ref::<StringViewArray>()
                            .unwrap();
                        builder.append_value(a.value(pos));
                    }
                }
            }
            Arc::new(builder.finish())
        }
        DataType::VarBytes => {
            let mut slots: Vec<Option<(usize, usize)>> = vec![None; len];
            for (seg_idx, (indices, arr)) in segments.iter().enumerate() {
                let a = arr.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                for (pos, &orig) in indices.iter().enumerate() {
                    if !a.is_null(pos) {
                        slots[orig as usize] = Some((seg_idx, pos));
                    }
                }
            }
            let mut builder = BinaryViewBuilder::with_capacity(len);
            for slot in slots {
                match slot {
                    None => builder.append_null(),
                    Some((seg_idx, pos)) => {
                        let a = segments[seg_idx]
                            .1
                            .as_any()
                            .downcast_ref::<BinaryViewArray>()
                            .unwrap();
                        builder.append_value(a.value(pos));
                    }
                }
            }
            Arc::new(builder.finish())
        }
        dt @ DataType::List { .. } => {
            let mut vals = vec![Value::Null; len];
            for (indices, arr) in segments {
                let reader = ColumnReader::from_array(arr.as_ref()).expect("validated List array");
                for (pos, &orig) in indices.iter().enumerate() {
                    if !arr.is_null(pos) {
                        vals[orig as usize] = reader.get(pos);
                    }
                }
            }
            crate::exec::batch::values_to_arrow_array(&vals, dt)
                .expect("validated scattered List values")
        }
    }
}

// =========================================================================
// Vectorized CAST (1-for-1 with `sql::types::coerce_value`)
// =========================================================================

pub(super) fn eval_cast(val: ColumnarValue, target: DataType) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(coerce_value(v, target)?)),
        ColumnarValue::Array(arr) => {
            if matches!(arr.data_type(), ArrowDataType::Null) {
                return Ok(ColumnarValue::Array(new_null_array(
                    &target.to_arrow_type(),
                    arr.len(),
                )));
            }
            if arrow_type_to_fdb(arr.data_type())? == target {
                return Ok(ColumnarValue::Array(arr));
            }
            Ok(ColumnarValue::Array(cast_array(arr.as_ref(), target)?))
        }
        ColumnarValue::Dynamic(vals) => Ok(ColumnarValue::Array(dynamic_values_to_array(
            &vals, target,
        )?)),
    }
}

pub(super) fn dynamic_values_to_inferred_array(vals: &[Value], len: usize) -> Result<ArrayRef> {
    let mut types = vals.iter().filter_map(value_data_type);
    let Some(first) = types.next() else {
        return Ok(Arc::new(NullArray::new(len)));
    };
    let target = types.try_fold(first, |a, b| {
        if a == b {
            return Ok(a);
        }
        promote_numeric_type(a, b).ok_or_else(|| {
            Error::SqlExec(format!(
                "cannot infer a common array type for {} and {}",
                a.name(),
                b.name()
            ))
        })
    })?;

    let array = dynamic_values_to_array(vals, target)?;
    // Integer narrowing is range-checked by coercion. Successful FLOAT64 casts can
    // still round wide integers or change the signaling bit of a FLOAT32 NaN.
    if target == DataType::Float64 {
        let floats = array.as_primitive::<Float64Type>();
        for (value, &cast_value) in vals.iter().zip(floats.values().iter()) {
            if matches!(
                value,
                Value::Int64(_) | Value::UInt64(_) | Value::Float32(_)
            ) {
                let original = SqlNumber::from_value(value).unwrap();
                let converted = SqlNumber::from_f64(cast_value);
                if original.cmp(converted) != Ordering::Equal {
                    return Err(Error::SqlExec(format!(
                        "inferred FLOAT64 array would change a {} value",
                        value.type_name()
                    )));
                }
            }
        }
    }

    Ok(array)
}

pub(super) fn dynamic_values_to_array(vals: &[Value], target: DataType) -> Result<ArrayRef> {
    let n = vals.len();
    if n == 0 {
        return Ok(new_empty_array(&target.to_arrow_type()));
    }
    macro_rules! build_prim {
        ($arr_ty:ty, $pat:path) => {{
            let mut out = Vec::with_capacity(n);
            for v in vals {
                match coerce_value(v.clone(), target)? {
                    Value::Null => out.push(None),
                    $pat(x) => out.push(Some(x)),
                    _ => unreachable!(),
                }
            }
            Ok(Arc::new(<$arr_ty>::from(out)) as ArrayRef)
        }};
    }
    match target {
        DataType::Bool => build_prim!(BooleanArray, Value::Bool),
        DataType::Int32 => build_prim!(Int32Array, Value::Int32),
        DataType::Int64 => build_prim!(Int64Array, Value::Int64),
        DataType::UInt64 => build_prim!(UInt64Array, Value::UInt64),
        DataType::Float32 => build_prim!(Float32Array, Value::Float32),
        DataType::Float64 => build_prim!(Float64Array, Value::Float64),
        DataType::Timestamp => build_prim!(TimestampMicrosecondArray, Value::Timestamp),
        DataType::VarChar => {
            let mut b = StringViewBuilder::with_capacity(n);
            for v in vals {
                match coerce_value(v.clone(), target)? {
                    Value::Null => b.append_null(),
                    Value::VarChar(s) => b.append_value(&s),
                    _ => unreachable!(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::VarBytes => {
            let mut b = BinaryViewBuilder::with_capacity(n);
            for v in vals {
                match coerce_value(v.clone(), target)? {
                    Value::Null => b.append_null(),
                    Value::VarBytes(bytes) => b.append_value(&bytes),
                    _ => unreachable!(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        dt @ DataType::List { .. } => crate::exec::batch::values_to_arrow_array(vals, dt),
    }
}

pub(super) fn cast_uint64_to_int64(a: &UInt64Array, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
    let mut vals = Vec::with_capacity(a.len());
    for (i, &x) in a.values().iter().enumerate() {
        if nulls.as_ref().is_some_and(|nulls| nulls.is_null(i)) {
            vals.push(0);
        } else {
            vals.push(
                i64::try_from(x)
                    .map_err(|_| Error::SqlExec(format!("integer {x} out of range for INT64")))?,
            );
        }
    }
    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls)))
}
