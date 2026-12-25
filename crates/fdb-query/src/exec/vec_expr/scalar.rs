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

        // --- Cast to List (VarChar -> List or List -> List) ---
        (_, target @ DataType::List { .. }) => cast_to_list_array(arr, src_dt, target),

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
        ScalarFunc::Pi | ScalarFunc::Random => count == 0,
        ScalarFunc::Coalesce | ScalarFunc::Concat | ScalarFunc::MakeArray(_) => true,
        ScalarFunc::Greatest
        | ScalarFunc::Least
        | ScalarFunc::Hash64
        | ScalarFunc::RowKey
        | ScalarFunc::RowText => count >= 1,
        ScalarFunc::Substring => matches!(count, 2 | 3),
        ScalarFunc::Round | ScalarFunc::Trunc => matches!(count, 1 | 2),
        ScalarFunc::ArraySlice | ScalarFunc::Ntile => count == 3,
        ScalarFunc::NullIf
        | ScalarFunc::Power
        | ScalarFunc::LogBase
        | ScalarFunc::Mod
        | ScalarFunc::ArrayCat
        | ScalarFunc::ArrayAppend
        | ScalarFunc::ArrayPrepend
        | ScalarFunc::ArrayIndex
        | ScalarFunc::ArrayLength
        | ScalarFunc::ArrayPosition
        | ScalarFunc::ArrayContains
        | ScalarFunc::ArrayContainsAll
        | ScalarFunc::ArrayContainedBy
        | ScalarFunc::ArrayOverlap
        | ScalarFunc::ArrayAny(_)
        | ScalarFunc::ArrayAll(_) => count == 2,
        ScalarFunc::Lower
        | ScalarFunc::Upper
        | ScalarFunc::Trim
        | ScalarFunc::Length
        | ScalarFunc::Abs
        | ScalarFunc::Sqrt
        | ScalarFunc::Cbrt
        | ScalarFunc::Exp
        | ScalarFunc::Ln
        | ScalarFunc::Log10
        | ScalarFunc::Log2
        | ScalarFunc::Floor
        | ScalarFunc::Ceil
        | ScalarFunc::Sign
        | ScalarFunc::BitCount
        | ScalarFunc::Degrees
        | ScalarFunc::Radians
        | ScalarFunc::Cardinality
        | ScalarFunc::ArrayDistinct
        | ScalarFunc::ArraySort
        | ScalarFunc::SetSeed => count == 1,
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
        ScalarFunc::Pi => Ok(ColumnarValue::Scalar(Value::Float64(std::f64::consts::PI))),
        ScalarFunc::Sqrt
        | ScalarFunc::Cbrt
        | ScalarFunc::Exp
        | ScalarFunc::Ln
        | ScalarFunc::Log10
        | ScalarFunc::Log2
        | ScalarFunc::Degrees
        | ScalarFunc::Radians => {
            let v = args[0].eval_non_empty(batch, params)?;
            eval_unary_float_math(func, v)
        }
        ScalarFunc::Power | ScalarFunc::LogBase => {
            let a = args[0].eval_non_empty(batch, params)?;
            let b = args[1].eval_non_empty(batch, params)?;
            eval_binary_float_math(func, a, b, len)
        }
        ScalarFunc::Floor => {
            let v = args[0].eval_non_empty(batch, params)?;
            eval_floor_ceil(v, false)
        }
        ScalarFunc::Ceil => {
            let v = args[0].eval_non_empty(batch, params)?;
            eval_floor_ceil(v, true)
        }
        ScalarFunc::Sign => {
            let v = args[0].eval_non_empty(batch, params)?;
            eval_sign(v)
        }
        ScalarFunc::BitCount => {
            let v = args[0].eval_non_empty(batch, params)?;
            super::bitwise::eval_bit_count(v)
        }
        ScalarFunc::Round | ScalarFunc::Trunc => {
            let v = args[0].eval_non_empty(batch, params)?;
            let scale = if args.len() == 2 {
                Some(args[1].eval_non_empty(batch, params)?)
            } else {
                None
            };
            eval_round_trunc(v, scale, func == ScalarFunc::Round, len)
        }
        ScalarFunc::Mod => {
            let a = args[0].eval_non_empty(batch, params)?;
            let b = args[1].eval_non_empty(batch, params)?;
            eval_mod(a, b, len)
        }
        ScalarFunc::Greatest | ScalarFunc::Least => eval_greatest_least(
            args,
            batch,
            params,
            branch_types,
            func == ScalarFunc::Greatest,
        ),
        ScalarFunc::MakeArray(dt) => eval_make_array(dt, args, batch, params),
        ScalarFunc::ArrayCat => {
            let a = args[0].eval_non_empty(batch, params)?;
            let b = args[1].eval_non_empty(batch, params)?;
            eval_array_cat(a, b, len)
        }
        ScalarFunc::ArrayAppend => {
            let a = args[0].eval_non_empty(batch, params)?;
            let e = args[1].eval_non_empty(batch, params)?;
            eval_array_append_prepend(a, e, true, len)
        }
        ScalarFunc::ArrayPrepend => {
            let e = args[0].eval_non_empty(batch, params)?;
            let a = args[1].eval_non_empty(batch, params)?;
            eval_array_append_prepend(a, e, false, len)
        }
        ScalarFunc::ArrayIndex => {
            let a = args[0].eval_non_empty(batch, params)?;
            let idx = args[1].eval_non_empty(batch, params)?;
            eval_array_index(a, idx, len)
        }
        ScalarFunc::ArraySlice => {
            let a = args[0].eval_non_empty(batch, params)?;
            let lo = args[1].eval_non_empty(batch, params)?;
            let hi = args[2].eval_non_empty(batch, params)?;
            eval_array_slice(a, lo, hi, len)
        }
        ScalarFunc::ArrayDistinct | ScalarFunc::ArraySort => {
            let a = args[0].eval_non_empty(batch, params)?;
            eval_array_sort_distinct(a, func == ScalarFunc::ArrayDistinct, len)
        }
        ScalarFunc::Ntile => {
            let [rn, count, n] = [0, 1, 2].map(|i| args[i].eval_non_empty(batch, params));
            let (rn, count, n) = (rn?, count?, n?);
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                let bucket = crate::sql::expr::eval_ntile_scalar(
                    &rn.value_at(i)?,
                    &count.value_at(i)?,
                    &n.value_at(i)?,
                )?;
                out.push(match bucket {
                    Value::Int64(v) => Some(v),
                    _ => None,
                });
            }
            Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
        }
        ScalarFunc::RowKey | ScalarFunc::RowText => {
            let mut cols = Vec::with_capacity(args.len());
            for a in args {
                cols.push(a.eval_non_empty(batch, params)?);
            }
            let row =
                |i: usize| -> Result<Vec<Value>> { cols.iter().map(|c| c.value_at(i)).collect() };
            Ok(ColumnarValue::Array(if func == ScalarFunc::RowKey {
                let mut out = arrow_array::builder::BinaryViewBuilder::with_capacity(len);
                for i in 0..len {
                    out.append_option(crate::sql::expr::row_key(&row(i)?));
                }
                Arc::new(out.finish())
            } else {
                let mut out = arrow_array::builder::StringViewBuilder::with_capacity(len);
                for i in 0..len {
                    out.append_value(crate::sql::expr::row_text(&row(i)?));
                }
                Arc::new(out.finish())
            }))
        }
        ScalarFunc::Cardinality => {
            let a = args[0].eval_non_empty(batch, params)?;
            eval_cardinality(a, len)
        }
        ScalarFunc::ArrayLength => {
            let a = args[0].eval_non_empty(batch, params)?;
            let dim = args[1].eval_non_empty(batch, params)?;
            eval_array_length(a, dim, len)
        }
        ScalarFunc::ArrayPosition => {
            let a = args[0].eval_non_empty(batch, params)?;
            let e = args[1].eval_non_empty(batch, params)?;
            eval_array_position(a, e, len)
        }
        ScalarFunc::ArrayContains => {
            let a = args[0].eval_non_empty(batch, params)?;
            let e = args[1].eval_non_empty(batch, params)?;
            eval_array_contains(a, e, len)
        }
        ScalarFunc::ArrayContainsAll => {
            let a = args[0].eval_non_empty(batch, params)?;
            let b = args[1].eval_non_empty(batch, params)?;
            eval_array_contains_all(a, b, len)
        }
        ScalarFunc::ArrayContainedBy => {
            let a = args[0].eval_non_empty(batch, params)?;
            let b = args[1].eval_non_empty(batch, params)?;
            eval_array_contains_all(b, a, len)
        }
        ScalarFunc::ArrayOverlap => {
            let a = args[0].eval_non_empty(batch, params)?;
            let b = args[1].eval_non_empty(batch, params)?;
            eval_array_overlap(a, b, len)
        }
        ScalarFunc::ArrayAny(op) => {
            let lhs = args[0].eval_non_empty(batch, params)?;
            let arr = args[1].eval_non_empty(batch, params)?;
            eval_array_quantified(lhs, op, arr, false, len)
        }
        ScalarFunc::ArrayAll(op) => {
            let lhs = args[0].eval_non_empty(batch, params)?;
            let arr = args[1].eval_non_empty(batch, params)?;
            eval_array_quantified(lhs, op, arr, true, len)
        }
        ScalarFunc::Hash64 => eval_hash64(args, batch, params, len),
        ScalarFunc::Random => {
            let mut vals = Vec::with_capacity(len);
            crate::exec::xxh3::fill_random_f64(&mut vals, len);
            Ok(ColumnarValue::Array(Arc::new(Float64Array::from(vals))))
        }
        ScalarFunc::SetSeed => {
            let cv = args[0].eval_non_empty(batch, params)?;
            match cv {
                ColumnarValue::Scalar(v) => {
                    crate::sql::expr::eval_setseed_scalar(&v)?;
                    Ok(ColumnarValue::Scalar(Value::Null))
                }
                other => {
                    for i in 0..len {
                        let v = other.value_at(i)?;
                        crate::sql::expr::eval_setseed_scalar(&v)?;
                    }
                    Ok(ColumnarValue::Array(new_null_array(
                        &ArrowDataType::Boolean,
                        len,
                    )))
                }
            }
        }
    }
}

fn eval_hash64(
    args: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
    len: usize,
) -> Result<ColumnarValue> {
    let mut evaled = Vec::with_capacity(args.len());
    let mut all_scalar = true;
    for a in args {
        let cv = a.eval_non_empty(batch, params)?;
        if !matches!(cv, ColumnarValue::Scalar(_)) {
            all_scalar = false;
        }
        evaled.push(cv);
    }
    if all_scalar {
        let vals: Vec<Value> = evaled
            .into_iter()
            .map(|cv| match cv {
                ColumnarValue::Scalar(v) => v,
                _ => unreachable!(),
            })
            .collect();
        return Ok(ColumnarValue::Scalar(Value::UInt64(
            crate::sql::expr::eval_hash64_scalar(&vals),
        )));
    }

    // Vectorized fast path reusing one scratch buffer across all rows (zero per-row allocation).
    // Handles integer fast-lanes (e.g. W14 `hash64($seed, walk_id, step, dst)`) without boxing `Value`.
    enum HashArg<'a> {
        Int64Arr(&'a Int64Array),
        UInt64Arr(&'a UInt64Array),
        Int32Arr(&'a Int32Array),
        ScalarBytes(Vec<u8>),
        Generic(&'a ColumnarValue),
    }

    let prepared: Vec<HashArg<'_>> = evaled
        .iter()
        .map(|cv| match cv {
            ColumnarValue::Scalar(v) => {
                let mut b = Vec::with_capacity(20);
                crate::exec::join_core::encode_join_key_value(v, true, &mut b, true);
                HashArg::ScalarBytes(b)
            }
            ColumnarValue::Array(arr) => match arr.data_type() {
                ArrowDataType::Int64 => {
                    HashArg::Int64Arr(arr.as_any().downcast_ref::<Int64Array>().unwrap())
                }
                ArrowDataType::UInt64 => {
                    HashArg::UInt64Arr(arr.as_any().downcast_ref::<UInt64Array>().unwrap())
                }
                ArrowDataType::Int32 => {
                    HashArg::Int32Arr(arr.as_any().downcast_ref::<Int32Array>().unwrap())
                }
                _ => HashArg::Generic(cv),
            },
            ColumnarValue::Dynamic(_) => HashArg::Generic(cv),
        })
        .collect();

    let arity_bytes = (evaled.len() as u32).to_le_bytes();
    let mut buf = Vec::with_capacity(4 + evaled.len() * 12);
    let mut out = Vec::with_capacity(len);
    for row in 0..len {
        buf.clear();
        buf.extend_from_slice(&arity_bytes);
        for arg in &prepared {
            match arg {
                HashArg::ScalarBytes(b) => buf.extend_from_slice(b),
                HashArg::Int64Arr(a) => {
                    if a.is_null(row) {
                        buf.push(0x00);
                    } else {
                        buf.push(0x10);
                        buf.extend_from_slice(&a.value(row).to_be_bytes());
                    }
                }
                HashArg::UInt64Arr(a) => {
                    if a.is_null(row) {
                        buf.push(0x00);
                    } else {
                        let u = a.value(row);
                        match i64::try_from(u) {
                            Ok(i) => {
                                buf.push(0x10);
                                buf.extend_from_slice(&i.to_be_bytes());
                            }
                            Err(_) => {
                                buf.push(0x11);
                                buf.extend_from_slice(&u.to_be_bytes());
                            }
                        }
                    }
                }
                HashArg::Int32Arr(a) => {
                    if a.is_null(row) {
                        buf.push(0x00);
                    } else {
                        buf.push(0x10);
                        buf.extend_from_slice(&i64::from(a.value(row)).to_be_bytes());
                    }
                }
                HashArg::Generic(cv) => {
                    let v = cv.value_at(row)?;
                    crate::exec::join_core::encode_join_key_value(&v, true, &mut buf, true);
                }
            }
        }
        out.push(crate::exec::xxh3::xxh3_64(&buf));
    }
    Ok(ColumnarValue::Array(Arc::new(UInt64Array::from(out))))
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

pub(super) fn replace_null_buffer(arr: &dyn Array, nulls: Option<NullBuffer>) -> ArrayRef {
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
        ArrowDataType::List(field) => {
            let a = arr
                .as_any()
                .downcast_ref::<arrow_array::ListArray>()
                .unwrap();
            Arc::new(arrow_array::ListArray::new(
                Arc::clone(field),
                a.offsets().clone(),
                Arc::clone(a.values()),
                nulls,
            ))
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

// =========================================================================
// Vectorized Math Functions (FN-1) & GREATEST / LEAST (FN-2)
// =========================================================================

fn apply_unary_f64_op(func: ScalarFunc, x: f64) -> Result<f64> {
    match func {
        ScalarFunc::Sqrt => eval_sqrt_f64(x),
        ScalarFunc::Cbrt => Ok(x.cbrt()),
        ScalarFunc::Exp => Ok(x.exp()),
        ScalarFunc::Ln => eval_ln_f64(x),
        ScalarFunc::Log10 => eval_log10_f64(x),
        ScalarFunc::Log2 => eval_log2_f64(x),
        ScalarFunc::Degrees => Ok(x.to_degrees()),
        ScalarFunc::Radians => Ok(x.to_radians()),
        _ => unreachable!(),
    }
}

fn unary_float_math_name(func: ScalarFunc) -> &'static str {
    match func {
        ScalarFunc::Sqrt => "SQRT",
        ScalarFunc::Cbrt => "CBRT",
        ScalarFunc::Exp => "EXP",
        ScalarFunc::Ln => "LN",
        ScalarFunc::Log10 => "LOG10",
        ScalarFunc::Log2 => "LOG2",
        ScalarFunc::Degrees => "DEGREES",
        ScalarFunc::Radians => "RADIANS",
        _ => unreachable!(),
    }
}

fn eval_unary_float_math(func: ScalarFunc, val: ColumnarValue) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(eval_unary_float_math_scalar(
            func, &v,
        )?)),
        ColumnarValue::Dynamic(vals) => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                match eval_unary_float_math_scalar(func, &v)? {
                    Value::Null => out.push(None),
                    Value::Float64(f) => out.push(Some(f)),
                    _ => unreachable!(),
                }
            }
            Ok(ColumnarValue::Array(Arc::new(Float64Array::from(out))))
        }
        ColumnarValue::Array(arr) => {
            let len = arr.len();
            if matches!(arr.data_type(), ArrowDataType::Null) {
                return Ok(ColumnarValue::Array(arr));
            }
            let mut out = Vec::with_capacity(len);
            match arr.data_type() {
                ArrowDataType::Int32 => {
                    let a = arr.as_primitive::<Int32Type>();
                    for i in 0..len {
                        if a.is_null(i) {
                            out.push(0.0);
                        } else {
                            out.push(apply_unary_f64_op(func, f64::from(a.value(i)))?);
                        }
                    }
                }
                ArrowDataType::Int64 => {
                    let a = arr.as_primitive::<Int64Type>();
                    for i in 0..len {
                        if a.is_null(i) {
                            out.push(0.0);
                        } else {
                            out.push(apply_unary_f64_op(func, a.value(i) as f64)?);
                        }
                    }
                }
                ArrowDataType::UInt64 => {
                    let a = arr.as_primitive::<UInt64Type>();
                    for i in 0..len {
                        if a.is_null(i) {
                            out.push(0.0);
                        } else {
                            out.push(apply_unary_f64_op(func, a.value(i) as f64)?);
                        }
                    }
                }
                ArrowDataType::Float32 => {
                    let a = arr.as_primitive::<Float32Type>();
                    for i in 0..len {
                        if a.is_null(i) {
                            out.push(0.0);
                        } else {
                            out.push(apply_unary_f64_op(func, f64::from(a.value(i)))?);
                        }
                    }
                }
                ArrowDataType::Float64 => {
                    let a = arr.as_primitive::<Float64Type>();
                    for i in 0..len {
                        if a.is_null(i) {
                            out.push(0.0);
                        } else {
                            out.push(apply_unary_f64_op(func, a.value(i))?);
                        }
                    }
                }
                _ if arr.null_count() == len => {
                    return Ok(ColumnarValue::Array(new_null_array(
                        &ArrowDataType::Float64,
                        len,
                    )));
                }
                other => {
                    let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                    return Err(Error::SqlExec(format!(
                        "{} expects numeric argument, got {name}",
                        unary_float_math_name(func)
                    )));
                }
            }
            Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                ScalarBuffer::from(out),
                arr.nulls().cloned(),
            ))))
        }
    }
}

fn array_to_f64_values(arr: &dyn Array) -> Option<Vec<f64>> {
    match arr.data_type() {
        ArrowDataType::Int32 => Some(
            arr.as_primitive::<Int32Type>()
                .values()
                .iter()
                .map(|&x| f64::from(x))
                .collect(),
        ),
        ArrowDataType::Int64 => Some(
            arr.as_primitive::<Int64Type>()
                .values()
                .iter()
                .map(|&x| x as f64)
                .collect(),
        ),
        ArrowDataType::UInt64 => Some(
            arr.as_primitive::<UInt64Type>()
                .values()
                .iter()
                .map(|&x| x as f64)
                .collect(),
        ),
        ArrowDataType::Float32 => Some(
            arr.as_primitive::<Float32Type>()
                .values()
                .iter()
                .map(|&x| f64::from(x))
                .collect(),
        ),
        ArrowDataType::Float64 => Some(arr.as_primitive::<Float64Type>().values().to_vec()),
        _ => None,
    }
}

fn apply_binary_f64_op(func: ScalarFunc, a: f64, b: f64) -> Result<f64> {
    match func {
        ScalarFunc::Power => eval_power_f64(a, b),
        ScalarFunc::LogBase => eval_log_base_f64(a, b),
        _ => unreachable!(),
    }
}

fn eval_binary_float_math(
    func: ScalarFunc,
    lhs: ColumnarValue,
    rhs: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if matches!(lhs, ColumnarValue::Scalar(Value::Null))
        || matches!(rhs, ColumnarValue::Scalar(Value::Null))
    {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if let (ColumnarValue::Scalar(a), ColumnarValue::Scalar(b)) = (&lhs, &rhs) {
        return Ok(ColumnarValue::Scalar(eval_binary_float_math_scalar(
            func, a, b,
        )?));
    }
    match (&lhs, &rhs) {
        (ColumnarValue::Array(la), ColumnarValue::Array(ra))
            if la.data_type() != &ArrowDataType::Null
                && ra.data_type() != &ArrowDataType::Null
                && lhs.data_type().is_some_and(is_numeric)
                && rhs.data_type().is_some_and(is_numeric) =>
        {
            let lv = array_to_f64_values(la.as_ref()).unwrap();
            let rv = array_to_f64_values(ra.as_ref()).unwrap();
            let nulls = NullBuffer::union(la.nulls(), ra.nulls());
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                    out.push(0.0);
                } else {
                    out.push(apply_binary_f64_op(func, lv[i], rv[i])?);
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                ScalarBuffer::from(out),
                nulls,
            ))));
        }
        (ColumnarValue::Array(la), ColumnarValue::Scalar(rv))
            if lhs.data_type().is_some_and(is_numeric)
                && value_data_type(rv).is_some_and(is_numeric) =>
        {
            let lv = array_to_f64_values(la.as_ref()).unwrap();
            let b = value_to_f64(rv, "")?.unwrap();
            let nulls = la.nulls().cloned();
            let mut out = Vec::with_capacity(len);
            for (i, &a) in lv.iter().enumerate() {
                if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                    out.push(0.0);
                } else {
                    out.push(apply_binary_f64_op(func, a, b)?);
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                ScalarBuffer::from(out),
                nulls,
            ))));
        }
        (ColumnarValue::Scalar(lv), ColumnarValue::Array(ra))
            if value_data_type(lv).is_some_and(is_numeric)
                && rhs.data_type().is_some_and(is_numeric) =>
        {
            let a = value_to_f64(lv, "")?.unwrap();
            let rv = array_to_f64_values(ra.as_ref()).unwrap();
            let nulls = ra.nulls().cloned();
            let mut out = Vec::with_capacity(len);
            for (i, &b) in rv.iter().enumerate() {
                if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                    out.push(0.0);
                } else {
                    out.push(apply_binary_f64_op(func, a, b)?);
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                ScalarBuffer::from(out),
                nulls,
            ))));
        }
        _ => {}
    }

    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let a = lhs.value_at(i)?;
        let b = rhs.value_at(i)?;
        match eval_binary_float_math_scalar(func, &a, &b)? {
            Value::Null => out.push(None),
            Value::Float64(f) => out.push(Some(f)),
            _ => unreachable!(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(Float64Array::from(out))))
}

fn eval_floor_ceil(val: ColumnarValue, is_ceil: bool) -> Result<ColumnarValue> {
    let fn_name = if is_ceil { "CEIL" } else { "FLOOR" };
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(eval_floor_ceil_scalar(v, is_ceil)?)),
        ColumnarValue::Dynamic(vals) => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                out.push(eval_floor_ceil_scalar(v, is_ceil)?);
            }
            Ok(ColumnarValue::Dynamic(out))
        }
        ColumnarValue::Array(arr) => match arr.data_type() {
            ArrowDataType::Null
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt64 => Ok(ColumnarValue::Array(arr)),
            ArrowDataType::Float32 => {
                let a = arr.as_primitive::<Float32Type>();
                let out: Vec<f32> = a
                    .values()
                    .iter()
                    .map(|&x| if is_ceil { x.ceil() } else { x.floor() })
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(Float32Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            ArrowDataType::Float64 => {
                let a = arr.as_primitive::<Float64Type>();
                let out: Vec<f64> = a
                    .values()
                    .iter()
                    .map(|&x| if is_ceil { x.ceil() } else { x.floor() })
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            _ if arr.null_count() == arr.len() => Ok(ColumnarValue::Scalar(Value::Null)),
            other => {
                let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                Err(Error::SqlExec(format!(
                    "{fn_name} expects numeric argument, got {name}"
                )))
            }
        },
    }
}

fn eval_sign(val: ColumnarValue) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(eval_sign_scalar(v)?)),
        ColumnarValue::Dynamic(vals) => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                out.push(eval_sign_scalar(v)?);
            }
            Ok(ColumnarValue::Dynamic(out))
        }
        ColumnarValue::Array(arr) => match arr.data_type() {
            ArrowDataType::Null => Ok(ColumnarValue::Array(arr)),
            ArrowDataType::Int32 => {
                let a = arr.as_primitive::<Int32Type>();
                let out: Vec<i32> = a.values().iter().map(|&x| x.signum()).collect();
                Ok(ColumnarValue::Array(Arc::new(Int32Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            ArrowDataType::Int64 => {
                let a = arr.as_primitive::<Int64Type>();
                let out: Vec<i64> = a.values().iter().map(|&x| x.signum()).collect();
                Ok(ColumnarValue::Array(Arc::new(Int64Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            ArrowDataType::UInt64 => {
                let a = arr.as_primitive::<UInt64Type>();
                let out: Vec<u64> = a.values().iter().map(|&x| u64::from(x > 0)).collect();
                Ok(ColumnarValue::Array(Arc::new(UInt64Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            ArrowDataType::Float32 => {
                let a = arr.as_primitive::<Float32Type>();
                let out: Vec<f32> = a
                    .values()
                    .iter()
                    .map(|&x| {
                        if x.is_nan() {
                            x
                        } else if x > 0.0 {
                            1.0
                        } else if x < 0.0 {
                            -1.0
                        } else {
                            0.0
                        }
                    })
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(Float32Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            ArrowDataType::Float64 => {
                let a = arr.as_primitive::<Float64Type>();
                let out: Vec<f64> = a
                    .values()
                    .iter()
                    .map(|&x| {
                        if x.is_nan() {
                            x
                        } else if x > 0.0 {
                            1.0
                        } else if x < 0.0 {
                            -1.0
                        } else {
                            0.0
                        }
                    })
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                    ScalarBuffer::from(out),
                    a.nulls().cloned(),
                ))))
            }
            _ if arr.null_count() == arr.len() => Ok(ColumnarValue::Scalar(Value::Null)),
            other => {
                let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                Err(Error::SqlExec(format!(
                    "SIGN expects numeric argument, got {name}"
                )))
            }
        },
    }
}

fn eval_round_trunc(
    val: ColumnarValue,
    scale_val: Option<ColumnarValue>,
    is_round: bool,
    len: usize,
) -> Result<ColumnarValue> {
    let fn_name = if is_round { "ROUND" } else { "TRUNC" };
    let Some(sv) = scale_val else {
        return match val {
            ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(eval_round_trunc_scalar(
                v, None, is_round,
            )?)),
            ColumnarValue::Dynamic(vals) => {
                let mut out = Vec::with_capacity(vals.len());
                for v in vals {
                    out.push(eval_round_trunc_scalar(v, None, is_round)?);
                }
                Ok(ColumnarValue::Dynamic(out))
            }
            ColumnarValue::Array(arr) => match arr.data_type() {
                ArrowDataType::Null
                | ArrowDataType::Int32
                | ArrowDataType::Int64
                | ArrowDataType::UInt64 => Ok(ColumnarValue::Array(arr)),
                ArrowDataType::Float32 => {
                    let a = arr.as_primitive::<Float32Type>();
                    let out: Vec<f32> = a
                        .values()
                        .iter()
                        .map(|&x| eval_round_trunc_f64(f64::from(x), 0, is_round) as f32)
                        .collect();
                    Ok(ColumnarValue::Array(Arc::new(Float32Array::new(
                        ScalarBuffer::from(out),
                        a.nulls().cloned(),
                    ))))
                }
                ArrowDataType::Float64 => {
                    let a = arr.as_primitive::<Float64Type>();
                    let out: Vec<f64> = a
                        .values()
                        .iter()
                        .map(|&x| eval_round_trunc_f64(x, 0, is_round))
                        .collect();
                    Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                        ScalarBuffer::from(out),
                        a.nulls().cloned(),
                    ))))
                }
                _ if arr.null_count() == arr.len() => Ok(ColumnarValue::Scalar(Value::Null)),
                other => {
                    let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                    Err(Error::SqlExec(format!(
                        "{fn_name} expects numeric argument, got {name}"
                    )))
                }
            },
        };
    };

    if matches!(val, ColumnarValue::Scalar(Value::Null))
        || matches!(sv, ColumnarValue::Scalar(Value::Null))
    {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if let (ColumnarValue::Scalar(v), ColumnarValue::Scalar(s)) = (&val, &sv) {
        return Ok(ColumnarValue::Scalar(eval_round_trunc_scalar(
            v.clone(),
            Some(s),
            is_round,
        )?));
    }

    // Fast path: numeric value array/scalar + integer scale array/scalar.
    let val_is_num = val.data_type().is_some_and(is_numeric);
    let scale_is_int = sv
        .data_type()
        .is_some_and(|dt| matches!(dt, DataType::Int32 | DataType::Int64 | DataType::UInt64));
    if val_is_num
        && scale_is_int
        && !matches!(val, ColumnarValue::Dynamic(_))
        && !matches!(sv, ColumnarValue::Dynamic(_))
    {
        let val_dt = val.data_type().unwrap();
        let val_arr = val.into_array(len, val_dt)?;
        let scale_dt = sv.data_type().unwrap();
        let scale_arr = sv.into_array(len, scale_dt)?;
        let nulls = NullBuffer::union(val_arr.nulls(), scale_arr.nulls());
        let get_scale = |i: usize| -> Result<i64> {
            match scale_dt {
                DataType::Int32 => Ok(i64::from(scale_arr.as_primitive::<Int32Type>().value(i))),
                DataType::Int64 => Ok(scale_arr.as_primitive::<Int64Type>().value(i)),
                DataType::UInt64 => {
                    let u = scale_arr.as_primitive::<UInt64Type>().value(i);
                    i64::try_from(u).map_err(|_| {
                        Error::SqlExec(format!("{fn_name} scale {u} out of range for INT64"))
                    })
                }
                _ => unreachable!(),
            }
        };
        let out_arr: ArrayRef =
            match val_dt {
                DataType::Int32 => {
                    let a = val_arr.as_primitive::<Int32Type>();
                    let mut out = Vec::with_capacity(len);
                    for i in 0..len {
                        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                            out.push(0);
                        } else {
                            let s = get_scale(i)?;
                            let res = eval_round_trunc_int128(i128::from(a.value(i)), s, is_round);
                            out.push(i32::try_from(res).map_err(|_| {
                                Error::SqlExec(format!("{fn_name}(INT32) overflow"))
                            })?);
                        }
                    }
                    Arc::new(Int32Array::new(ScalarBuffer::from(out), nulls))
                }
                DataType::Int64 => {
                    let a = val_arr.as_primitive::<Int64Type>();
                    let mut out = Vec::with_capacity(len);
                    for i in 0..len {
                        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                            out.push(0);
                        } else {
                            let s = get_scale(i)?;
                            let res = eval_round_trunc_int128(i128::from(a.value(i)), s, is_round);
                            out.push(i64::try_from(res).map_err(|_| {
                                Error::SqlExec(format!("{fn_name}(INT64) overflow"))
                            })?);
                        }
                    }
                    Arc::new(Int64Array::new(ScalarBuffer::from(out), nulls))
                }
                DataType::UInt64 => {
                    let a = val_arr.as_primitive::<UInt64Type>();
                    let mut out = Vec::with_capacity(len);
                    for i in 0..len {
                        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                            out.push(0);
                        } else {
                            let s = get_scale(i)?;
                            let res = eval_round_trunc_int128(i128::from(a.value(i)), s, is_round);
                            out.push(u64::try_from(res).map_err(|_| {
                                Error::SqlExec(format!("{fn_name}(UINT64) overflow"))
                            })?);
                        }
                    }
                    Arc::new(UInt64Array::new(ScalarBuffer::from(out), nulls))
                }
                DataType::Float32 => {
                    let a = val_arr.as_primitive::<Float32Type>();
                    let mut out = Vec::with_capacity(len);
                    for i in 0..len {
                        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                            out.push(0.0);
                        } else {
                            let s = get_scale(i)?;
                            out.push(
                                eval_round_trunc_f64(f64::from(a.value(i)), s, is_round) as f32
                            );
                        }
                    }
                    Arc::new(Float32Array::new(ScalarBuffer::from(out), nulls))
                }
                DataType::Float64 => {
                    let a = val_arr.as_primitive::<Float64Type>();
                    let mut out = Vec::with_capacity(len);
                    for i in 0..len {
                        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                            out.push(0.0);
                        } else {
                            let s = get_scale(i)?;
                            out.push(eval_round_trunc_f64(a.value(i), s, is_round));
                        }
                    }
                    Arc::new(Float64Array::new(ScalarBuffer::from(out), nulls))
                }
                _ => unreachable!(),
            };
        return Ok(ColumnarValue::Array(out_arr));
    }

    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let v = val.value_at(i)?;
        let s = sv.value_at(i)?;
        out.push(eval_round_trunc_scalar(v, Some(&s), is_round)?);
    }
    Ok(ColumnarValue::Dynamic(out))
}

fn eval_mod(lhs: ColumnarValue, rhs: ColumnarValue, len: usize) -> Result<ColumnarValue> {
    if matches!(lhs, ColumnarValue::Scalar(Value::Null))
        || matches!(rhs, ColumnarValue::Scalar(Value::Null))
    {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if let (ColumnarValue::Scalar(a), ColumnarValue::Scalar(b)) = (&lhs, &rhs) {
        return Ok(ColumnarValue::Scalar(eval_mod_scalar(a, b)?));
    }
    if let (Some(ta), Some(tb)) = (lhs.data_type(), rhs.data_type())
        && let Some(common) = promote_numeric_type(ta, tb)
        && !matches!(lhs, ColumnarValue::Dynamic(_))
        && !matches!(rhs, ColumnarValue::Dynamic(_))
        // Avoid eager UInt64->Int64 coercion on rows where the other side is NULL.
        && !(common == DataType::Int64 && (ta == DataType::UInt64 || tb == DataType::UInt64))
    {
        let la = lhs.into_array(len, common)?;
        let ra = rhs.into_array(len, common)?;
        let nulls = NullBuffer::union(la.nulls(), ra.nulls());
        let out_arr: ArrayRef = match common {
            DataType::Int32 => {
                let l = la.as_primitive::<Int32Type>();
                let r = ra.as_primitive::<Int32Type>();
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                        out.push(0);
                    } else {
                        let y = r.value(i);
                        if y == 0 {
                            return Err(Error::SqlExec("modulo by zero".into()));
                        }
                        out.push(if y == -1 { 0 } else { l.value(i) % y });
                    }
                }
                Arc::new(Int32Array::new(ScalarBuffer::from(out), nulls))
            }
            DataType::Int64 => {
                let l = la.as_primitive::<Int64Type>();
                let r = ra.as_primitive::<Int64Type>();
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                        out.push(0);
                    } else {
                        let y = r.value(i);
                        if y == 0 {
                            return Err(Error::SqlExec("modulo by zero".into()));
                        }
                        out.push(if y == -1 { 0 } else { l.value(i) % y });
                    }
                }
                Arc::new(Int64Array::new(ScalarBuffer::from(out), nulls))
            }
            DataType::UInt64 => {
                let l = la.as_primitive::<UInt64Type>();
                let r = ra.as_primitive::<UInt64Type>();
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                        out.push(0);
                    } else {
                        let y = r.value(i);
                        if y == 0 {
                            return Err(Error::SqlExec("modulo by zero".into()));
                        }
                        out.push(l.value(i) % y);
                    }
                }
                Arc::new(UInt64Array::new(ScalarBuffer::from(out), nulls))
            }
            DataType::Float32 => {
                let l = la.as_primitive::<Float32Type>();
                let r = ra.as_primitive::<Float32Type>();
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                        out.push(0.0);
                    } else {
                        let y = r.value(i);
                        if y == 0.0 {
                            return Err(Error::SqlExec("modulo by zero".into()));
                        }
                        out.push(l.value(i) % y);
                    }
                }
                Arc::new(Float32Array::new(ScalarBuffer::from(out), nulls))
            }
            DataType::Float64 => {
                let l = la.as_primitive::<Float64Type>();
                let r = ra.as_primitive::<Float64Type>();
                let mut out = Vec::with_capacity(len);
                for i in 0..len {
                    if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                        out.push(0.0);
                    } else {
                        let y = r.value(i);
                        if y == 0.0 {
                            return Err(Error::SqlExec("modulo by zero".into()));
                        }
                        out.push(l.value(i) % y);
                    }
                }
                Arc::new(Float64Array::new(ScalarBuffer::from(out), nulls))
            }
            _ => unreachable!(),
        };
        return Ok(ColumnarValue::Array(out_arr));
    }

    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let a = lhs.value_at(i)?;
        let b = rhs.value_at(i)?;
        out.push(eval_mod_scalar(&a, &b)?);
    }
    Ok(ColumnarValue::Dynamic(out))
}

fn eval_greatest_least_prim<T>(
    evaled: &[ColumnarValue],
    len: usize,
    is_greatest: bool,
    cmp_fn: fn(T::Native, T::Native) -> Ordering,
    extract_scalar: fn(&Value) -> Option<T::Native>,
) -> ColumnarValue
where
    T: ArrowPrimitiveType,
    T::Native: Copy + Default,
{
    let mut best = vec![T::Native::default(); len];
    let mut valid = vec![false; len];

    for cv in evaled {
        match cv {
            ColumnarValue::Scalar(Value::Null) => {}
            ColumnarValue::Scalar(v) => {
                let s = extract_scalar(v).unwrap();
                for i in 0..len {
                    if !valid[i] {
                        best[i] = s;
                        valid[i] = true;
                    } else {
                        let ord = cmp_fn(s, best[i]);
                        if (is_greatest && ord == Ordering::Greater)
                            || (!is_greatest && ord == Ordering::Less)
                        {
                            best[i] = s;
                        }
                    }
                }
            }
            ColumnarValue::Array(arr) if matches!(arr.data_type(), ArrowDataType::Null) => {}
            ColumnarValue::Array(arr) => {
                let a = arr.as_primitive::<T>();
                if a.null_count() == 0 {
                    let slice = a.values();
                    for i in 0..len {
                        let v = slice[i];
                        if !valid[i] {
                            best[i] = v;
                            valid[i] = true;
                        } else {
                            let ord = cmp_fn(v, best[i]);
                            if (is_greatest && ord == Ordering::Greater)
                                || (!is_greatest && ord == Ordering::Less)
                            {
                                best[i] = v;
                            }
                        }
                    }
                } else {
                    for i in 0..len {
                        if !a.is_null(i) {
                            let v = a.value(i);
                            if !valid[i] {
                                best[i] = v;
                                valid[i] = true;
                            } else {
                                let ord = cmp_fn(v, best[i]);
                                if (is_greatest && ord == Ordering::Greater)
                                    || (!is_greatest && ord == Ordering::Less)
                                {
                                    best[i] = v;
                                }
                            }
                        }
                    }
                }
            }
            ColumnarValue::Dynamic(_) => unreachable!(),
        }
    }

    let mut null_builder = BooleanBufferBuilder::new(len);
    let mut any_null = false;
    for &v in &valid {
        null_builder.append(v);
        if !v {
            any_null = true;
        }
    }
    let nulls = any_null.then(|| NullBuffer::new(null_builder.finish()));
    ColumnarValue::Array(Arc::new(PrimitiveArray::<T>::new(
        ScalarBuffer::from(best),
        nulls,
    )))
}

fn eval_greatest_least(
    args: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
    branch_types: BranchTypes,
    is_greatest: bool,
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let mut evaled = Vec::with_capacity(args.len());
    for arg in args {
        evaled.push(arg.eval_non_empty(batch, params)?);
    }

    if evaled.iter().all(|v| matches!(v, ColumnarValue::Scalar(_))) {
        let mut best: Option<Value> = None;
        for cv in &evaled {
            let ColumnarValue::Scalar(v) = cv else {
                unreachable!();
            };
            if matches!(v, Value::Null) {
                continue;
            }
            match &best {
                None => best = Some(v.clone()),
                Some(cur) => {
                    let ord = sql_compare(v, cur)?.unwrap();
                    if (is_greatest && ord == Ordering::Greater)
                        || (!is_greatest && ord == Ordering::Less)
                    {
                        best = Some(v.clone());
                    }
                }
            }
        }
        return Ok(ColumnarValue::Scalar(best.unwrap_or(Value::Null)));
    }

    // Check if all non-null arguments share a single concrete non-Dynamic DataType.
    let mut homogeneous: Option<DataType> = None;
    let mut is_homogeneous = true;
    for cv in &evaled {
        if matches!(cv, ColumnarValue::Dynamic(_)) {
            is_homogeneous = false;
            break;
        }
        if let Some(dt) = cv.data_type() {
            match homogeneous {
                None => homogeneous = Some(dt),
                Some(prev) if prev == dt => {}
                Some(_) => {
                    is_homogeneous = false;
                    break;
                }
            }
        }
    }

    if is_homogeneous {
        let Some(dt) = homogeneous else {
            return Ok(ColumnarValue::Scalar(Value::Null));
        };
        match dt {
            DataType::Int32 => {
                return Ok(eval_greatest_least_prim::<Int32Type>(
                    &evaled,
                    len,
                    is_greatest,
                    |a, b| a.cmp(&b),
                    |v| match v {
                        Value::Int32(x) => Some(*x),
                        _ => None,
                    },
                ));
            }
            DataType::Int64 => {
                return Ok(eval_greatest_least_prim::<Int64Type>(
                    &evaled,
                    len,
                    is_greatest,
                    |a, b| a.cmp(&b),
                    |v| match v {
                        Value::Int64(x) => Some(*x),
                        _ => None,
                    },
                ));
            }
            DataType::UInt64 => {
                return Ok(eval_greatest_least_prim::<UInt64Type>(
                    &evaled,
                    len,
                    is_greatest,
                    |a, b| a.cmp(&b),
                    |v| match v {
                        Value::UInt64(x) => Some(*x),
                        _ => None,
                    },
                ));
            }
            DataType::Float32 => {
                return Ok(eval_greatest_least_prim::<Float32Type>(
                    &evaled,
                    len,
                    is_greatest,
                    |a, b| a.total_cmp(&b),
                    |v| match v {
                        Value::Float32(x) => Some(*x),
                        _ => None,
                    },
                ));
            }
            DataType::Float64 => {
                return Ok(eval_greatest_least_prim::<Float64Type>(
                    &evaled,
                    len,
                    is_greatest,
                    |a, b| a.total_cmp(&b),
                    |v| match v {
                        Value::Float64(x) => Some(*x),
                        _ => None,
                    },
                ));
            }
            DataType::Timestamp => {
                return Ok(eval_greatest_least_prim::<
                    arrow_array::types::TimestampMicrosecondType,
                >(
                    &evaled,
                    len,
                    is_greatest,
                    |a, b| a.cmp(&b),
                    |v| match v {
                        Value::Timestamp(x) => Some(*x),
                        _ => None,
                    },
                ));
            }
            _ => {}
        }
    }

    // General path (homogeneous Bool/VarChar/VarBytes or mixed/Dynamic types):
    // track winning argument index per row and assemble via `assemble_segments`.
    let n_args = evaled.len();
    let mut arg_buckets: Vec<Vec<u32>> = vec![Vec::new(); n_args];
    let mut null_rows: Vec<u32> = Vec::new();

    for i in 0..len {
        let mut best: Option<(usize, Value)> = None;
        for (arg_idx, cv) in evaled.iter().enumerate() {
            let v = cv.value_at(i)?;
            if matches!(v, Value::Null) {
                continue;
            }
            match &best {
                None => best = Some((arg_idx, v)),
                Some((_, cur)) => {
                    let ord = sql_compare(&v, cur)?.unwrap();
                    if (is_greatest && ord == Ordering::Greater)
                        || (!is_greatest && ord == Ordering::Less)
                    {
                        best = Some((arg_idx, v));
                    }
                }
            }
        }
        match best {
            Some((win_idx, _)) => arg_buckets[win_idx].push(i as u32),
            None => null_rows.push(i as u32),
        }
    }

    let mut segments: Vec<(Vec<u32>, ColumnarValue)> = Vec::new();
    for (arg_idx, indices) in arg_buckets.into_iter().enumerate() {
        if indices.is_empty() {
            continue;
        }
        let seg_val = if indices.len() == len {
            evaled[arg_idx].clone()
        } else {
            take_columnar_value(&evaled[arg_idx], &indices)?
        };
        segments.push((indices, seg_val));
    }
    if !null_rows.is_empty() {
        segments.push((null_rows, ColumnarValue::Scalar(Value::Null)));
    }
    assemble_segments(segments, len, branch_types)
}
