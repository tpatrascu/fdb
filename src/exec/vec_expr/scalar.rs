use super::*;

pub(crate) fn cast_array(arr: &dyn Array, target: DataType) -> Result<ArrayRef> {
    let src_dt = arrow_type_to_fdb(arr.data_type())?;
    let len = arr.len();
    if src_dt == target {
        return Ok(arr.slice(0, len));
    }
    let nulls = arr.nulls().cloned();

    match (src_dt, target) {
        // --- Int32 -> * ---
        (DataType::Int32, DataType::Int64) => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            let vals: Vec<i64> = a.values().iter().map(|&x| i64::from(x)).collect();
            Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::Int32, DataType::UInt64) => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    let x = a.value(i);
                    vals.push(u64::try_from(x).map_err(|_| {
                        Error::SqlExec(format!("integer {x} out of range for UINT64"))
                    })?);
                }
            }
            Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::Int32, DataType::Float32) => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            let vals: Vec<f32> = a.values().iter().map(|&x| x as f32).collect();
            Ok(Arc::new(Float32Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::Int32, DataType::Float64) => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            let vals: Vec<f64> = a.values().iter().map(|&x| f64::from(x)).collect();
            Ok(Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::Int32, DataType::Timestamp) => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            let vals: Vec<i64> = a.values().iter().map(|&x| i64::from(x)).collect();
            Ok(Arc::new(TimestampMicrosecondArray::new(
                ScalarBuffer::from(vals),
                nulls,
            )))
        }

        // --- Int64 -> * ---
        (DataType::Int64, DataType::Int32) => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    let x = a.value(i);
                    vals.push(i32::try_from(x).map_err(|_| {
                        Error::SqlExec(format!("integer {x} out of range for INT32"))
                    })?);
                }
            }
            Ok(Arc::new(Int32Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::Int64, DataType::UInt64) => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    let x = a.value(i);
                    vals.push(u64::try_from(x).map_err(|_| {
                        Error::SqlExec(format!("integer {x} out of range for UINT64"))
                    })?);
                }
            }
            Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::Int64, DataType::Float32) => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            let vals: Vec<f32> = a.values().iter().map(|&x| x as f32).collect();
            Ok(Arc::new(Float32Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::Int64, DataType::Float64) => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            let vals: Vec<f64> = a.values().iter().map(|&x| x as f64).collect();
            Ok(Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::Int64, DataType::Timestamp) => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(Arc::new(TimestampMicrosecondArray::new(
                a.values().clone(),
                nulls,
            )))
        }

        // --- UInt64 -> * ---
        (DataType::UInt64, DataType::Int32) => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    let x = a.value(i);
                    vals.push(i32::try_from(x).map_err(|_| {
                        Error::SqlExec(format!("integer {x} out of range for INT32"))
                    })?);
                }
            }
            Ok(Arc::new(Int32Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::UInt64, DataType::Int64) => {
            cast_uint64_to_int64(arr.as_primitive::<UInt64Type>(), nulls)
        }
        (DataType::UInt64, DataType::Float32) => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let vals: Vec<f32> = a.values().iter().map(|&x| x as f32).collect();
            Ok(Arc::new(Float32Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::UInt64, DataType::Float64) => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let vals: Vec<f64> = a.values().iter().map(|&x| x as f64).collect();
            Ok(Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::UInt64, DataType::Timestamp) => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    let x = a.value(i);
                    vals.push(i64::try_from(x).map_err(|_| {
                        Error::SqlExec(format!("integer {x} out of range for TIMESTAMP"))
                    })?);
                }
            }
            Ok(Arc::new(TimestampMicrosecondArray::new(
                ScalarBuffer::from(vals),
                nulls,
            )))
        }

        // --- Float32 / Float64 -> * ---
        (DataType::Float32, DataType::Float64) => {
            let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            let vals: Vec<f64> = a.values().iter().map(|&x| f64::from(x)).collect();
            Ok(Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::Float64, DataType::Float32) => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            let vals: Vec<f32> = a.values().iter().map(|&x| x as f32).collect();
            Ok(Arc::new(Float32Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (
            DataType::Float32 | DataType::Float64,
            DataType::Int32 | DataType::Int64 | DataType::UInt64,
        ) => {
            let f64_at = |i: usize| -> f64 {
                if src_dt == DataType::Float32 {
                    f64::from(
                        arr.as_any()
                            .downcast_ref::<Float32Array>()
                            .unwrap()
                            .value(i),
                    )
                } else {
                    arr.as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(i)
                }
            };
            match target {
                DataType::Int32 => {
                    let mut vals = Vec::with_capacity(len);
                    for i in 0..len {
                        if arr.is_null(i) {
                            vals.push(0);
                        } else if let Value::Int32(n) = float_to_integer(f64_at(i), target)? {
                            vals.push(n);
                        }
                    }
                    Ok(Arc::new(Int32Array::new(ScalarBuffer::from(vals), nulls)))
                }
                DataType::Int64 => {
                    let mut vals = Vec::with_capacity(len);
                    for i in 0..len {
                        if arr.is_null(i) {
                            vals.push(0);
                        } else if let Value::Int64(n) = float_to_integer(f64_at(i), target)? {
                            vals.push(n);
                        }
                    }
                    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls)))
                }
                DataType::UInt64 => {
                    let mut vals = Vec::with_capacity(len);
                    for i in 0..len {
                        if arr.is_null(i) {
                            vals.push(0);
                        } else if let Value::UInt64(n) = float_to_integer(f64_at(i), target)? {
                            vals.push(n);
                        }
                    }
                    Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(vals), nulls)))
                }
                _ => unreachable!(),
            }
        }

        // --- Timestamp -> Int64 ---
        (DataType::Timestamp, DataType::Int64) => {
            let a = arr
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            Ok(Arc::new(Int64Array::new(a.values().clone(), nulls)))
        }

        // --- VarChar -> * ---
        (DataType::VarChar, DataType::Bool) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut b = BooleanBufferBuilder::new(len);
            for i in 0..len {
                if a.is_null(i) {
                    b.append(false);
                } else {
                    let s = a.value(i);
                    let v = match s.trim().to_ascii_lowercase().as_str() {
                        "true" | "t" | "1" | "yes" => true,
                        "false" | "f" | "0" | "no" => false,
                        _ => return Err(Error::SqlExec(format!("cannot cast '{s}' to BOOL"))),
                    };
                    b.append(v);
                }
            }
            Ok(Arc::new(BooleanArray::new(b.finish(), nulls)))
        }
        (DataType::VarChar, DataType::Int32) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    let s = a.value(i);
                    vals.push(
                        s.trim()
                            .parse::<i32>()
                            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to INT32")))?,
                    );
                }
            }
            Ok(Arc::new(Int32Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::VarChar, DataType::Int64) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    let s = a.value(i);
                    vals.push(
                        s.trim()
                            .parse::<i64>()
                            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to INT64")))?,
                    );
                }
            }
            Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::VarChar, DataType::UInt64) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    let s = a.value(i);
                    vals.push(
                        s.trim()
                            .parse::<u64>()
                            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to UINT64")))?,
                    );
                }
            }
            Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::VarChar, DataType::Float32) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0.0);
                } else {
                    let s = a.value(i);
                    vals.push(
                        s.trim()
                            .parse::<f32>()
                            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to FLOAT32")))?,
                    );
                }
            }
            Ok(Arc::new(Float32Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::VarChar, DataType::Float64) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0.0);
                } else {
                    let s = a.value(i);
                    vals.push(
                        s.trim()
                            .parse::<f64>()
                            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to FLOAT64")))?,
                    );
                }
            }
            Ok(Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls)))
        }
        (DataType::VarChar, DataType::Timestamp) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    vals.push(parse_timestamp_micros(a.value(i))?);
                }
            }
            Ok(Arc::new(TimestampMicrosecondArray::new(
                ScalarBuffer::from(vals),
                nulls,
            )))
        }
        (DataType::VarChar, DataType::VarBytes) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut b = BinaryViewBuilder::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i).as_bytes());
                }
            }
            Ok(Arc::new(b.finish()))
        }

        // --- VarBytes -> VarChar ---
        (DataType::VarBytes, DataType::VarChar) => {
            let a = arr.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            let mut b = StringViewBuilder::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    let s = std::str::from_utf8(a.value(i)).map_err(|e| {
                        Error::SqlExec(format!("invalid UTF-8 casting VARBYTES to VARCHAR: {e}"))
                    })?;
                    b.append_value(s);
                }
            }
            Ok(Arc::new(b.finish()))
        }

        // --- Any other type -> VarChar (using `format_value` for exact `-NaN` / timestamp formatting) ---
        (_, DataType::VarChar) => {
            let mut b = StringViewBuilder::with_capacity(len);
            let reader = ColumnReader::from_array(arr)?;
            for i in 0..len {
                let v = reader.get(i);
                if matches!(v, Value::Null) {
                    b.append_null();
                } else {
                    b.append_value(format_value(&v));
                }
            }
            Ok(Arc::new(b.finish()))
        }

        // --- Unsupported conversion (only errors if any non-null element exists!) ---
        (src, dst) => {
            if arr.null_count() == len {
                Ok(new_null_array(&dst.to_arrow_type(), len))
            } else {
                Err(Error::SqlExec(format!(
                    "cannot convert {} to {}",
                    src.name(),
                    dst.name()
                )))
            }
        }
    }
}

// =========================================================================
// Vectorized Scalar Functions
// =========================================================================

pub(super) fn scalar_func_has_valid_arity(func: ScalarFunc, count: usize) -> bool {
    match func {
        ScalarFunc::Coalesce | ScalarFunc::Concat => true,
        ScalarFunc::Substring => matches!(count, 2 | 3),
        ScalarFunc::NullIf => count == 2,
        ScalarFunc::Lower
        | ScalarFunc::Upper
        | ScalarFunc::Trim
        | ScalarFunc::Length
        | ScalarFunc::Abs => count == 1,
    }
}

pub(super) fn eval_scalar_func(
    func: ScalarFunc,
    args: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
    branch_types: BranchTypes,
) -> Result<ColumnarValue> {
    if !scalar_func_has_valid_arity(func, args.len()) {
        return Err(Error::SqlExec(format!(
            "invalid number of arguments for {func:?}: {}",
            args.len()
        )));
    }
    let len = batch.num_rows();
    match func {
        ScalarFunc::Coalesce => eval_coalesce(args, batch, params, branch_types),
        ScalarFunc::NullIf => {
            let a = args[0].eval_non_empty(batch, params)?;
            let b = args[1].eval_non_empty(batch, params)?;
            eval_nullif(a, b, len)
        }
        ScalarFunc::Lower => {
            let v = args[0].eval_non_empty(batch, params)?;
            eval_string_transform(v, "LOWER", |s| s.to_lowercase())
        }
        ScalarFunc::Upper => {
            let v = args[0].eval_non_empty(batch, params)?;
            eval_string_transform(v, "UPPER", |s| s.to_uppercase())
        }
        ScalarFunc::Trim => {
            let v = args[0].eval_non_empty(batch, params)?;
            eval_string_transform(v, "TRIM", |s| s.trim().to_string())
        }
        ScalarFunc::Length => {
            let v = args[0].eval_non_empty(batch, params)?;
            eval_length(v, len)
        }
        ScalarFunc::Concat => eval_fn_concat(args, batch, params),
        ScalarFunc::Substring => eval_substring(args, batch, params),
        ScalarFunc::Abs => {
            let v = args[0].eval_non_empty(batch, params)?;
            eval_abs(v)
        }
    }
}

fn eval_coalesce(
    args: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
    branch_types: BranchTypes,
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    if args.is_empty() {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }

    let mut remaining: Vec<u32> = (0..len as u32).collect();
    let mut segments: Vec<(Vec<u32>, ColumnarValue)> = Vec::new();

    for arg in args {
        if remaining.is_empty() {
            break;
        }
        let rem_len = remaining.len();
        let sub = (rem_len < len && arg.eval_properties().needs_selection())
            .then(|| take_sub_batch(arg, batch, &remaining))
            .transpose()?;
        let arg_batch = sub.as_ref().unwrap_or(batch);
        let arg_len = arg_batch.num_rows();
        let val = arg.eval_non_empty(arg_batch, params)?;
        let is_null = eval_is_null_bool_buf(&val, arg_len);
        let null_cnt = is_null.count_set_bits();
        if null_cnt == arg_len {
            continue;
        }
        if null_cnt == 0 {
            let val = if arg_len == rem_len {
                val
            } else {
                take_columnar_value(&val, &remaining)?
            };
            let taken = std::mem::take(&mut remaining);
            segments.push((taken, val));
            break;
        }
        let max_resolved = rem_len.min(arg_len - null_cnt);
        let mut resolved_pos = Vec::with_capacity(max_resolved);
        let mut resolved_orig = Vec::with_capacity(max_resolved);
        let mut next_remaining = Vec::with_capacity(rem_len.min(null_cnt));
        for (pos, &orig) in remaining.iter().enumerate() {
            let pos = if sub.is_some() { pos } else { orig as usize };
            if is_null.value(pos) {
                next_remaining.push(orig);
            } else {
                resolved_pos.push(pos as u32);
                resolved_orig.push(orig);
            }
        }
        if resolved_pos.is_empty() {
            continue;
        }
        let resolved_val = take_columnar_value(&val, &resolved_pos)?;
        segments.push((resolved_orig, resolved_val));
        remaining = next_remaining;
    }

    if !remaining.is_empty() {
        segments.push((remaining, ColumnarValue::Scalar(Value::Null)));
    }
    assemble_segments(segments, len, branch_types)
}

fn eval_nullif(a: ColumnarValue, b: ColumnarValue, len: usize) -> Result<ColumnarValue> {
    if matches!(a, ColumnarValue::Scalar(Value::Null)) {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if matches!(b, ColumnarValue::Scalar(Value::Null)) {
        return Ok(a);
    }
    let eq = eval_binary_cmp(&a, BinaryOp::Eq, &b, len)?;
    let eq_mask = bool_3vl_to_mask(&eq);
    if eq_mask.true_count() == 0 {
        return Ok(a);
    }
    if eq_mask.true_count() == len {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    match a {
        ColumnarValue::Dynamic(mut vals) => {
            for (i, slot) in vals.iter_mut().enumerate() {
                if eq_mask.value(i) {
                    *slot = Value::Null;
                }
            }
            Ok(ColumnarValue::Dynamic(vals))
        }
        other => {
            let Some(dt) = other.data_type() else {
                return Ok(ColumnarValue::Scalar(Value::Null));
            };
            let arr = other.into_array(len, dt)?;
            let keep_valid = !eq_mask.values();
            let new_nulls = match arr.nulls() {
                None => Some(NullBuffer::new(keep_valid)),
                Some(prev) => Some(NullBuffer::new(prev.inner() & &keep_valid)),
            };
            let masked = replace_null_buffer(arr.as_ref(), new_nulls);
            Ok(ColumnarValue::Array(masked))
        }
    }
}

fn replace_null_buffer(arr: &dyn Array, nulls: Option<NullBuffer>) -> ArrayRef {
    match arr.data_type() {
        ArrowDataType::Boolean => {
            let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            Arc::new(BooleanArray::new(a.values().clone(), nulls))
        }
        ArrowDataType::Int32 => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            Arc::new(Int32Array::new(a.values().clone(), nulls))
        }
        ArrowDataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            Arc::new(Int64Array::new(a.values().clone(), nulls))
        }
        ArrowDataType::UInt64 => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            Arc::new(UInt64Array::new(a.values().clone(), nulls))
        }
        ArrowDataType::Float32 => {
            let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            Arc::new(Float32Array::new(a.values().clone(), nulls))
        }
        ArrowDataType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            Arc::new(Float64Array::new(a.values().clone(), nulls))
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => {
            let a = arr
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            Arc::new(TimestampMicrosecondArray::new(a.values().clone(), nulls))
        }
        ArrowDataType::Utf8View => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            // SAFETY: `a` was already validated and `nulls` only marks additional rows as null
            // without exposing any uninitialized views.
            unsafe {
                Arc::new(StringViewArray::new_unchecked(
                    a.views().clone(),
                    Arc::clone(a.data_buffers()),
                    nulls,
                ))
            }
        }
        ArrowDataType::BinaryView => {
            let a = arr.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            // SAFETY: `a` was already validated and `nulls` only marks additional rows as null
            // without exposing any uninitialized views.
            unsafe {
                Arc::new(BinaryViewArray::new_unchecked(
                    a.views().clone(),
                    Arc::clone(a.data_buffers()),
                    nulls,
                ))
            }
        }
        _ => unreachable!(),
    }
}

fn eval_string_transform(
    val: ColumnarValue,
    fn_name: &'static str,
    f: impl Fn(&str) -> String,
) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(Value::Null) => Ok(ColumnarValue::Scalar(Value::Null)),
        ColumnarValue::Scalar(Value::VarChar(s)) => {
            Ok(ColumnarValue::Scalar(Value::VarChar(f(&s))))
        }
        ColumnarValue::Scalar(other) => Err(Error::SqlExec(format!(
            "{fn_name} expects VARCHAR, got {}",
            other.type_name()
        ))),
        ColumnarValue::Array(arr) => match arr.data_type() {
            ArrowDataType::Null => Ok(ColumnarValue::Array(arr)),
            ArrowDataType::Utf8View => {
                let sv = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                let mut builder = StringViewBuilder::with_capacity(sv.len());
                for i in 0..sv.len() {
                    if sv.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(f(sv.value(i)));
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(builder.finish())))
            }
            _ if arr.null_count() == arr.len() => Ok(ColumnarValue::Array(new_null_array(
                &ArrowDataType::Utf8View,
                arr.len(),
            ))),
            other => {
                let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                Err(Error::SqlExec(format!(
                    "{fn_name} expects VARCHAR, got {name}"
                )))
            }
        },
        ColumnarValue::Dynamic(vals) => {
            let mut builder = StringViewBuilder::with_capacity(vals.len());
            for v in vals {
                match v {
                    Value::Null => builder.append_null(),
                    Value::VarChar(s) => builder.append_value(f(&s)),
                    other => {
                        return Err(Error::SqlExec(format!(
                            "{fn_name} expects VARCHAR, got {}",
                            other.type_name()
                        )));
                    }
                }
            }
            Ok(ColumnarValue::Array(Arc::new(builder.finish())))
        }
    }
}

fn eval_length(val: ColumnarValue, len: usize) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(Value::Null) => Ok(ColumnarValue::Scalar(Value::Null)),
        ColumnarValue::Scalar(Value::VarChar(s)) => Ok(ColumnarValue::Scalar(Value::Int64(
            s.chars().count() as i64,
        ))),
        ColumnarValue::Scalar(Value::VarBytes(b)) => {
            Ok(ColumnarValue::Scalar(Value::Int64(b.len() as i64)))
        }
        ColumnarValue::Scalar(other) => Err(Error::SqlExec(format!(
            "LENGTH expects VARCHAR or VARBYTES, got {}",
            other.type_name()
        ))),
        ColumnarValue::Array(arr) => match arr.data_type() {
            ArrowDataType::Null => Ok(ColumnarValue::Array(new_null_array(
                &ArrowDataType::Int64,
                len,
            ))),
            ArrowDataType::Utf8View => {
                let sv = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                let mut out = Vec::with_capacity(sv.len());
                for i in 0..sv.len() {
                    if sv.is_null(i) {
                        out.push(0);
                    } else {
                        out.push(sv.value(i).chars().count() as i64);
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::new(
                    ScalarBuffer::from(out),
                    sv.nulls().cloned(),
                ))))
            }
            ArrowDataType::BinaryView => {
                let bv = arr.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                let mut out = Vec::with_capacity(bv.len());
                for i in 0..bv.len() {
                    if bv.is_null(i) {
                        out.push(0);
                    } else {
                        out.push(bv.value(i).len() as i64);
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::new(
                    ScalarBuffer::from(out),
                    bv.nulls().cloned(),
                ))))
            }
            _ if arr.null_count() == arr.len() => Ok(ColumnarValue::Array(new_null_array(
                &ArrowDataType::Int64,
                len,
            ))),
            other => {
                let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                Err(Error::SqlExec(format!(
                    "LENGTH expects VARCHAR or VARBYTES, got {name}"
                )))
            }
        },
        ColumnarValue::Dynamic(vals) => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                match v {
                    Value::Null => out.push(None),
                    Value::VarChar(s) => out.push(Some(s.chars().count() as i64)),
                    Value::VarBytes(b) => out.push(Some(b.len() as i64)),
                    other => {
                        return Err(Error::SqlExec(format!(
                            "LENGTH expects VARCHAR or VARBYTES, got {}",
                            other.type_name()
                        )));
                    }
                }
            }
            Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
        }
    }
}

fn eval_fn_concat(
    args: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let mut evaled = Vec::with_capacity(args.len());
    for arg in args {
        evaled.push(arg.eval_non_empty(batch, params)?);
    }
    if evaled.iter().all(|v| matches!(v, ColumnarValue::Scalar(_))) {
        let mut s = String::new();
        for cv in &evaled {
            if let ColumnarValue::Scalar(v) = cv
                && !matches!(v, Value::Null)
            {
                s.push_str(&format_value(v));
            }
        }
        return Ok(ColumnarValue::Scalar(Value::VarChar(s)));
    }
    let mut builder = StringViewBuilder::with_capacity(len);
    let mut buf = String::new();
    for i in 0..len {
        buf.clear();
        for cv in &evaled {
            match cv {
                ColumnarValue::Array(arr) if matches!(arr.data_type(), ArrowDataType::Utf8View) => {
                    let sv = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                    if !sv.is_null(i) {
                        buf.push_str(sv.value(i));
                    }
                }
                ColumnarValue::Scalar(Value::Null) => {}
                ColumnarValue::Scalar(Value::VarChar(s)) => buf.push_str(s),
                _ => {
                    let v = cv.value_at(i)?;
                    if !matches!(v, Value::Null) {
                        buf.push_str(&format_value(&v));
                    }
                }
            }
        }
        builder.append_value(&buf);
    }
    Ok(ColumnarValue::Array(Arc::new(builder.finish())))
}

fn eval_substring(
    args: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let s_val = args[0].eval_non_empty(batch, params)?;
    let s_null = eval_is_null_bool_buf(&s_val, len);
    if s_null.count_set_bits() == len {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }

    // Evaluate `start` only on rows where `s` is non-null (matching `expr.rs` short-circuit).
    let mut active1 = Vec::new();
    for i in 0..len {
        if !s_null.value(i) {
            active1.push(i as u32);
        }
    }
    let non_string_type = match s_val.data_type() {
        Some(DataType::VarChar) => None,
        Some(dt) => Some(dt.name()),
        None => match &s_val {
            ColumnarValue::Dynamic(vals) => vals.iter().find_map(|value| match value {
                Value::Null | Value::VarChar(_) => None,
                other => Some(other.type_name()),
            }),
            _ => Some(s_val.value_at(active1[0] as usize)?.type_name()),
        },
    };
    if let Some(name) = non_string_type {
        return Err(Error::SqlExec(format!(
            "SUBSTRING expects VARCHAR, got {name}"
        )));
    }
    let start_sub = if active1.len() == len {
        args[1].eval_non_empty(batch, params)?
    } else {
        let sub = take_sub_batch(&args[1], batch, &active1)?;
        args[1].eval_non_empty(&sub, params)?
    };
    let start_arr = start_sub.into_array(active1.len(), DataType::Int64)?;
    let starts = start_arr.as_any().downcast_ref::<Int64Array>().unwrap();

    // Evaluate optional `length` only on rows where both `s` and `start` are non-null.
    let mut active2_pos = Vec::new();
    let mut active2_orig = Vec::new();
    for (pos, &orig) in active1.iter().enumerate() {
        if !starts.is_null(pos) {
            active2_pos.push(pos);
            active2_orig.push(orig);
        }
    }

    let len_arr_opt = if args.len() == 3 && !active2_orig.is_empty() {
        let len_val = if active2_orig.len() == len {
            args[2].eval_non_empty(batch, params)?
        } else {
            let sub = take_sub_batch(&args[2], batch, &active2_orig)?;
            args[2].eval_non_empty(&sub, params)?
        };
        let arr = len_val.into_array(active2_orig.len(), DataType::Int64)?;
        Some(arr.as_any().downcast_ref::<Int64Array>().unwrap().clone())
    } else {
        None
    };

    let mut row_out: Vec<Option<String>> = vec![None; len];
    for (p2, (&pos1, &orig)) in active2_pos.iter().zip(active2_orig.iter()).enumerate() {
        let Value::VarChar(s) = s_val.value_at(orig as usize)? else {
            unreachable!("non-null substring inputs were checked before evaluating start");
        };
        let start = starts.value(pos1);
        let start_offset = i128::from(start) - 1;
        let first = start_offset.max(0);
        let chars = s.chars().skip(usize::try_from(first).unwrap_or(usize::MAX));
        let sub_str = if let Some(ref la) = len_arr_opt {
            if la.is_null(p2) {
                continue;
            }
            let n = la.value(p2);
            if n < 0 {
                return Err(Error::SqlExec("negative substring length".into()));
            }
            let count = (start_offset + i128::from(n)).max(0) - first;
            chars
                .take(usize::try_from(count).unwrap_or(usize::MAX))
                .collect()
        } else {
            chars.collect()
        };
        row_out[orig as usize] = Some(sub_str);
    }

    let mut builder = StringViewBuilder::with_capacity(len);
    for opt in row_out {
        match opt {
            Some(s) => builder.append_value(&s),
            None => builder.append_null(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(builder.finish())))
}

fn eval_abs(val: ColumnarValue) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(eval_abs_scalar(v)?)),
        ColumnarValue::Dynamic(vals) => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                out.push(eval_abs_scalar(v)?);
            }
            Ok(ColumnarValue::Dynamic(out))
        }
        ColumnarValue::Array(arr) => match arr.data_type() {
            ArrowDataType::Null | ArrowDataType::UInt64 => Ok(ColumnarValue::Array(arr)),
            ArrowDataType::Int32 => {
                let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                let mut out = Vec::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        out.push(0);
                    } else {
                        out.push(
                            a.value(i)
                                .checked_abs()
                                .ok_or_else(|| Error::SqlExec("ABS(INT32) overflow".into()))?,
                        );
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(Int32Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            ArrowDataType::Int64 => {
                let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                let mut out = Vec::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        out.push(0);
                    } else {
                        out.push(
                            a.value(i)
                                .checked_abs()
                                .ok_or_else(|| Error::SqlExec("ABS(INT64) overflow".into()))?,
                        );
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            ArrowDataType::Float32 => {
                let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
                let out: Vec<f32> = a.values().iter().map(|&x| x.abs()).collect();
                Ok(ColumnarValue::Array(Arc::new(Float32Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            ArrowDataType::Float64 => {
                let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                let out: Vec<f64> = a.values().iter().map(|&x| x.abs()).collect();
                Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            _ if arr.null_count() == arr.len() => Ok(ColumnarValue::Scalar(Value::Null)),
            other => {
                let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                Err(Error::SqlExec(format!(
                    "ABS expects numeric argument, got {name}"
                )))
            }
        },
    }
}
