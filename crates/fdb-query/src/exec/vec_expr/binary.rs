use super::*;

#[inline]
pub(super) fn is_numeric(dt: DataType) -> bool {
    matches!(
        dt,
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

pub(super) fn take_sub_batch(
    expr: &VecExpr,
    batch: &RecordBatch,
    indices: &[u32],
) -> Result<RecordBatch> {
    if let Some(&start) = indices.first()
        && indices
            .windows(2)
            .all(|p| p[0].checked_add(1) == Some(p[1]))
    {
        return Ok(batch.slice(start as usize, indices.len()));
    }
    expr.active_operands(batch, &UInt32Array::from(indices.to_vec()))
}

// =========================================================================
// Unary Operations
// =========================================================================

pub(super) fn eval_unary(op: UnaryOp, val: ColumnarValue) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(eval_unary_scalar(op, v)?)),
        ColumnarValue::Dynamic(vals) => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                out.push(eval_unary_scalar(op, v)?);
            }
            Ok(ColumnarValue::Dynamic(out))
        }
        ColumnarValue::Array(arr) => {
            if matches!(arr.data_type(), ArrowDataType::Null) {
                return Ok(ColumnarValue::Array(arr));
            }
            match op {
                UnaryOp::BitwiseNot => super::bitwise::eval_bitwise_not_array(arr),
                UnaryOp::Not => match arr.data_type() {
                    ArrowDataType::Boolean => {
                        let b = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                        Ok(ColumnarValue::Array(Arc::new(not(b)?)))
                    }
                    _ if arr.null_count() == arr.len() => Ok(ColumnarValue::Array(Arc::new(
                        BooleanArray::new_null(arr.len()),
                    ))),
                    other => {
                        let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                        Err(Error::SqlExec(format!(
                            "unary operator {op:?} unsupported for {name}"
                        )))
                    }
                },
                UnaryOp::Pos => match arrow_type_to_fdb(arr.data_type()) {
                    Ok(dt) if is_numeric(dt) => Ok(ColumnarValue::Array(arr)),
                    _ if arr.null_count() == arr.len() => Ok(ColumnarValue::Scalar(Value::Null)),
                    dt => Err(Error::SqlExec(format!(
                        "unary operator {op:?} unsupported for {}",
                        dt?.name()
                    ))),
                },
                UnaryOp::Neg => match arr.data_type() {
                    ArrowDataType::Int32 => {
                        let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                        let mut out = Vec::with_capacity(a.len());
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                out.push(0);
                            } else {
                                out.push(a.value(i).checked_neg().ok_or_else(|| {
                                    Error::SqlExec("INT32 negation overflow".into())
                                })?);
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
                                out.push(a.value(i).checked_neg().ok_or_else(|| {
                                    Error::SqlExec("INT64 negation overflow".into())
                                })?);
                            }
                        }
                        Ok(ColumnarValue::Array(Arc::new(Int64Array::new(
                            ScalarBuffer::from(out),
                            a.nulls().cloned(),
                        ))))
                    }
                    ArrowDataType::UInt64 => {
                        let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                        let mut out = Vec::with_capacity(a.len());
                        for i in 0..a.len() {
                            if a.is_null(i) {
                                out.push(0i64);
                            } else {
                                let nv = i64::try_from(a.value(i))
                                    .ok()
                                    .and_then(i64::checked_neg)
                                    .ok_or_else(|| {
                                        Error::SqlExec("UINT64 negation overflow".into())
                                    })?;
                                out.push(nv);
                            }
                        }
                        Ok(ColumnarValue::Array(Arc::new(Int64Array::new(
                            ScalarBuffer::from(out),
                            a.nulls().cloned(),
                        ))))
                    }
                    ArrowDataType::Float32 => {
                        let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
                        let out: Vec<f32> = a.values().iter().map(|&x| -x).collect();
                        Ok(ColumnarValue::Array(Arc::new(Float32Array::new(
                            ScalarBuffer::from(out),
                            a.nulls().cloned(),
                        ))))
                    }
                    ArrowDataType::Float64 => {
                        let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                        let out: Vec<f64> = a.values().iter().map(|&x| -x).collect();
                        Ok(ColumnarValue::Array(Arc::new(Float64Array::new(
                            ScalarBuffer::from(out),
                            a.nulls().cloned(),
                        ))))
                    }
                    _ if arr.null_count() == arr.len() => Ok(ColumnarValue::Scalar(Value::Null)),
                    other => {
                        let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                        Err(Error::SqlExec(format!(
                            "unary operator {op:?} unsupported for {name}"
                        )))
                    }
                },
            }
        }
    }
}

// =========================================================================
// Kleene 3-Valued Boolean Chains (with Fallible-Branch Short-Circuiting)
// =========================================================================

pub(super) fn eval_bool_chain<'a>(
    terms: impl IntoIterator<Item = &'a VecExpr>,
    stop_value: bool,
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let mut terms = terms.into_iter();
    let Some(first) = terms.next() else {
        return Ok(ColumnarValue::Scalar(Value::Bool(!stop_value)));
    };
    let mut acc = first.eval_non_empty(batch, params)?.into_bool_3vl(len)?;

    for term in terms {
        let true_count = acc.true_count();
        let resolved = if stop_value {
            true_count
        } else {
            len - true_count - acc.null_count()
        };
        if resolved == len {
            break;
        }

        if resolved == 0 || !term.eval_properties().needs_predicate_selection() {
            let rhs = term.eval_non_empty(batch, params)?.into_bool_3vl(len)?;
            #[cfg(any(test, feature = "test-hooks"))]
            crate::exec::profile::event("arrow_kleene", len.div_ceil(8));
            acc = if stop_value {
                or_kleene(&acc, &rhs)?
            } else {
                and_kleene(&acc, &rhs)?
            };
            continue;
        }

        // NULL remains active in both chains. Only FALSE (AND) or TRUE (OR) resolves a row.
        let mut active = Vec::with_capacity(len - resolved);
        for (i, value) in acc.iter().enumerate() {
            if value != Some(stop_value) {
                active.push(i as u32);
            }
        }
        let indices = UInt32Array::from(active);
        let sub = term.active_operands(batch, &indices)?;
        let rhs = term
            .eval_non_empty(&sub, params)?
            .into_bool_3vl(indices.len())?;
        let mut merged: Vec<_> = acc.iter().collect();
        for (&orig, r) in indices.values().iter().zip(rhs.iter()) {
            let l = &mut merged[orig as usize];
            if r == Some(stop_value) || l.is_some() {
                *l = r;
            }
        }
        acc = BooleanArray::from(merged);
    }
    Ok(ColumnarValue::Array(Arc::new(acc)))
}

// =========================================================================
// Checked Vectorized Arithmetic
// =========================================================================

pub(super) fn eval_binary_ts_arith(
    lhs: ColumnarValue,
    op: BinaryOp,
    rhs: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if matches!(lhs, ColumnarValue::Scalar(Value::Null))
        || matches!(rhs, ColumnarValue::Scalar(Value::Null))
    {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }

    if let (ColumnarValue::Scalar(a), ColumnarValue::Scalar(b)) = (&lhs, &rhs) {
        return Ok(ColumnarValue::Scalar(eval_ts_arith_scalar(a, op, b)?));
    }

    if matches!(lhs, ColumnarValue::Dynamic(_)) || matches!(rhs, ColumnarValue::Dynamic(_)) {
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let lv = lhs.value_at(i)?;
            let rv = rhs.value_at(i)?;
            out.push(eval_ts_arith_scalar(&lv, op, &rv)?);
        }
        return Ok(ColumnarValue::Dynamic(out));
    }

    let Some(ta) = lhs.data_type() else {
        return Ok(ColumnarValue::Scalar(Value::Null));
    };
    let Some(tb) = rhs.data_type() else {
        return Ok(ColumnarValue::Scalar(Value::Null));
    };

    let result_type = match (op, ta, tb) {
        (BinaryOp::TsAdd, DataType::Timestamp, DataType::Int64)
        | (BinaryOp::TsAdd, DataType::Int64, DataType::Timestamp)
        | (BinaryOp::TsSub, DataType::Timestamp, DataType::Int64) => Some(DataType::Timestamp),
        (BinaryOp::TsDiff, DataType::Timestamp, DataType::Timestamp) => Some(DataType::Int64),
        _ => None,
    };

    let Some(result_type) = result_type else {
        let pair_nulls = match (&lhs, &rhs) {
            (ColumnarValue::Array(a), ColumnarValue::Array(b)) => {
                NullBuffer::union(a.nulls(), b.nulls())
            }
            (ColumnarValue::Array(a), _) | (_, ColumnarValue::Array(a)) => a.nulls().cloned(),
            _ => unreachable!(),
        };
        if pair_nulls
            .as_ref()
            .is_some_and(|nulls| nulls.null_count() == len)
        {
            return Ok(ColumnarValue::Scalar(Value::Null));
        }
        return Err(Error::SqlExec(format!(
            "arithmetic {op:?} unsupported for {} and {}",
            ta.name(),
            tb.name()
        )));
    };

    // Reinterpret TimestampMicrosecondArray buffers as Int64Array with zero buffer copy,
    // preserving slices (offsets) and null bitmaps identically.
    let as_i64_array = |arr: ArrayRef, dt: DataType| -> ArrayRef {
        match dt {
            DataType::Int64 => arr,
            DataType::Timestamp => {
                let ts = arr
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                Arc::new(Int64Array::new(ts.values().clone(), ts.nulls().cloned()))
            }
            _ => unreachable!(),
        }
    };
    let as_i64_scalar = |val: &Value| -> Scalar<Int64Array> {
        let v = match val {
            Value::Timestamp(us) | Value::Int64(us) => *us,
            _ => unreachable!(),
        };
        Scalar::new(Int64Array::from(vec![v]))
    };

    let raw_result = match (lhs, rhs) {
        (ColumnarValue::Array(a), ColumnarValue::Array(b)) => {
            let la = as_i64_array(a, ta);
            let rb = as_i64_array(b, tb);
            match op {
                BinaryOp::TsAdd => add(&la, &rb),
                BinaryOp::TsSub | BinaryOp::TsDiff => sub(&la, &rb),
                _ => unreachable!(),
            }
        }
        (ColumnarValue::Array(a), ColumnarValue::Scalar(b)) => {
            let la = as_i64_array(a, ta);
            let rb = as_i64_scalar(&b);
            match op {
                BinaryOp::TsAdd => add(&la, &rb),
                BinaryOp::TsSub | BinaryOp::TsDiff => sub(&la, &rb),
                _ => unreachable!(),
            }
        }
        (ColumnarValue::Scalar(a), ColumnarValue::Array(b)) => {
            let la = as_i64_scalar(&a);
            let rb = as_i64_array(b, tb);
            match op {
                BinaryOp::TsAdd => add(&la, &rb),
                BinaryOp::TsSub | BinaryOp::TsDiff => sub(&la, &rb),
                _ => unreachable!(),
            }
        }
        _ => unreachable!(),
    };

    #[cfg(any(test, feature = "test-hooks"))]
    if let Ok(arr) = &raw_result {
        crate::exec::profile::event(
            "arrow_arith",
            crate::exec::spill::memory::logical_array_bytes(arr),
        );
    }

    let arr = raw_result.map_err(|err| match err {
        ArrowError::ArithmeticOverflow(_) => Error::SqlExec("TIMESTAMP arithmetic overflow".into()),
        other => Error::Arrow(other),
    })?;

    let final_arr: ArrayRef = match result_type {
        DataType::Timestamp => {
            let i64_arr = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            Arc::new(TimestampMicrosecondArray::new(
                i64_arr.values().clone(),
                i64_arr.nulls().cloned(),
            ))
        }
        DataType::Int64 => arr,
        _ => unreachable!(),
    };
    Ok(ColumnarValue::Array(final_arr))
}

pub(super) fn eval_binary_arith(
    lhs: ColumnarValue,
    op: BinaryOp,
    rhs: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if matches!(lhs, ColumnarValue::Scalar(Value::Null))
        || matches!(rhs, ColumnarValue::Scalar(Value::Null))
    {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }

    if let (ColumnarValue::Scalar(a), ColumnarValue::Scalar(b)) = (&lhs, &rhs) {
        return Ok(ColumnarValue::Scalar(eval_arith_scalar(a, op, b)?));
    }

    if matches!(lhs, ColumnarValue::Dynamic(_)) || matches!(rhs, ColumnarValue::Dynamic(_)) {
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let lv = lhs.value_at(i)?;
            let rv = rhs.value_at(i)?;
            out.push(eval_arith_scalar(&lv, op, &rv)?);
        }
        return Ok(ColumnarValue::Dynamic(out));
    }

    let Some(ta) = lhs.data_type() else {
        return Ok(ColumnarValue::Scalar(Value::Null));
    };
    let Some(tb) = rhs.data_type() else {
        return Ok(ColumnarValue::Scalar(Value::Null));
    };
    let common = promote_numeric_type(ta, tb);
    let narrows_unsigned =
        common == Some(DataType::Int64) && (ta == DataType::UInt64 || tb == DataType::UInt64);
    // Kernels handle NULL lanes directly. Check the pair validity here only when type
    // resolution or a narrowing cast could fail before the kernel sees those lanes.
    let pair_nulls = if common.is_none() || narrows_unsigned {
        match (&lhs, &rhs) {
            (ColumnarValue::Array(a), ColumnarValue::Array(b)) => {
                NullBuffer::union(a.nulls(), b.nulls())
            }
            (ColumnarValue::Array(a), _) | (_, ColumnarValue::Array(a)) => a.nulls().cloned(),
            _ => unreachable!(),
        }
    } else {
        None
    };
    if pair_nulls
        .as_ref()
        .is_some_and(|nulls| nulls.null_count() == len)
    {
        return Ok(match common {
            Some(common) => ColumnarValue::Array(new_null_array(&common.to_arrow_type(), len)),
            None => ColumnarValue::Scalar(Value::Null),
        });
    }
    let common = common.ok_or_else(|| {
        Error::SqlExec(format!(
            "arithmetic {op:?} unsupported for {} and {}",
            ta.name(),
            tb.name()
        ))
    })?;

    let cast = |arr: ArrayRef, source| {
        if source == common {
            Ok(arr)
        } else if source == DataType::UInt64 && narrows_unsigned {
            cast_uint64_to_int64(arr.as_primitive::<UInt64Type>(), pair_nulls.clone())
        } else {
            cast_array(arr.as_ref(), common)
        }
    };
    let result = match (lhs, rhs) {
        (ColumnarValue::Array(a), ColumnarValue::Array(b)) => {
            eval_arith_datums(&cast(a, ta)?, op, &cast(b, tb)?, common)?
        }
        (ColumnarValue::Array(a), ColumnarValue::Scalar(b)) => {
            let a = cast(a, ta)?;
            let b = Scalar::new(value_to_array(&b, common, 1)?);
            eval_arith_datums(&a, op, &b, common)?
        }
        (ColumnarValue::Scalar(a), ColumnarValue::Array(b)) => {
            let a = Scalar::new(value_to_array(&a, common, 1)?);
            eval_arith_datums(&a, op, &cast(b, tb)?, common)?
        }
        _ => unreachable!(),
    };
    Ok(ColumnarValue::Array(result))
}

fn eval_arith_datums(
    lhs: &dyn Datum,
    op: BinaryOp,
    rhs: &dyn Datum,
    common: DataType,
) -> Result<ArrayRef> {
    let result = match op {
        BinaryOp::Add => add(lhs, rhs),
        BinaryOp::Sub => sub(lhs, rhs),
        BinaryOp::Mul => mul(lhs, rhs),
        BinaryOp::Div | BinaryOp::Mod => match common {
            DataType::Int32 => eval_div_rem::<Int32Type>(lhs, op, rhs),
            DataType::Int64 => eval_div_rem::<Int64Type>(lhs, op, rhs),
            DataType::UInt64 => eval_div_rem::<UInt64Type>(lhs, op, rhs),
            DataType::Float32 => eval_div_rem::<Float32Type>(lhs, op, rhs),
            DataType::Float64 => eval_div_rem::<Float64Type>(lhs, op, rhs),
            _ => unreachable!(),
        },
        _ => unreachable!(),
    };
    #[cfg(any(test, feature = "test-hooks"))]
    if let Ok(arr) = &result {
        crate::exec::profile::event(
            if matches!(op, BinaryOp::Div | BinaryOp::Mod) {
                "checked_div_rem"
            } else {
                "arrow_arith"
            },
            crate::exec::spill::memory::logical_array_bytes(arr),
        );
    }
    result.map_err(|err| match err {
        ArrowError::DivideByZero => {
            let message = if op == BinaryOp::Mod
                && matches!(common, DataType::Int32 | DataType::Int64 | DataType::UInt64)
            {
                "modulo by zero"
            } else {
                "division by zero"
            };
            Error::SqlExec(message.into())
        }
        ArrowError::ArithmeticOverflow(_) => {
            Error::SqlExec(format!("{} arithmetic overflow", common.name()))
        }
        other => Error::Arrow(other),
    })
}

fn eval_div_rem<T: ArrowPrimitiveType>(
    lhs: &dyn Datum,
    op: BinaryOp,
    rhs: &dyn Datum,
) -> std::result::Result<ArrayRef, ArrowError> {
    // Use checked native operations: Arrow's numeric rem kernel wraps MIN % -1,
    // and its float div/rem kernels accept signed zero.
    match op {
        BinaryOp::Div => apply_checked_binary::<T>(lhs, rhs, T::Native::div_checked),
        BinaryOp::Mod => apply_checked_binary::<T>(lhs, rhs, T::Native::mod_checked),
        _ => unreachable!(),
    }
}

fn apply_checked_binary<T: ArrowPrimitiveType>(
    lhs: &dyn Datum,
    rhs: &dyn Datum,
    operation: impl Fn(T::Native, T::Native) -> std::result::Result<T::Native, ArrowError>,
) -> std::result::Result<ArrayRef, ArrowError> {
    let (a, a_scalar) = lhs.get();
    let (b, b_scalar) = rhs.get();
    let a = a.as_primitive::<T>();
    let b = b.as_primitive::<T>();

    let result: PrimitiveArray<T> = match (a_scalar, b_scalar) {
        (false, false) => try_binary(a, b, operation)?,
        (true, false) => {
            let value = a.value(0);
            b.try_unary(|b| operation(value, b))?
        }
        (false, true) => {
            let value = b.value(0);
            a.try_unary(|a| operation(a, value))?
        }
        (true, true) => unreachable!(),
    };
    Ok(Arc::new(result))
}

// =========================================================================
// Vectorized Comparisons (`arrow_ord::cmp`, `total_cmp` floats, `SqlNumber`)
// =========================================================================

#[inline]
fn ordering_matches(ord: Ordering, op: BinaryOp) -> bool {
    match op {
        BinaryOp::Eq | BinaryOp::IsNotDistinctFrom => ord == Ordering::Equal,
        BinaryOp::Ne | BinaryOp::IsDistinctFrom => ord != Ordering::Equal,
        BinaryOp::Lt => ord == Ordering::Less,
        BinaryOp::Le => ord != Ordering::Greater,
        BinaryOp::Gt => ord == Ordering::Greater,
        BinaryOp::Ge => ord != Ordering::Less,
        _ => unreachable!(),
    }
}

pub(super) fn eval_binary_cmp(
    lhs: &ColumnarValue,
    op: BinaryOp,
    rhs: &ColumnarValue,
    len: usize,
) -> Result<BooleanArray> {
    let is_null_safe = matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);

    // Scalar vs Scalar fast path
    if let (ColumnarValue::Scalar(a), ColumnarValue::Scalar(b)) = (lhs, rhs) {
        return eval_cmp_scalar_scalar(a, op, b, len);
    }

    // Dynamic fallback (preserves exact per-row heterogeneous types)
    if matches!(lhs, ColumnarValue::Dynamic(_)) || matches!(rhs, ColumnarValue::Dynamic(_)) {
        return eval_cmp_dynamic(lhs, op, rhs, len);
    }

    // Either side is untyped NULL (Scalar(Null) or NullArray)
    let lt = lhs.data_type();
    let rt = rhs.data_type();
    match (lt, rt) {
        (None, None) => Ok(if is_null_safe {
            let eq = op == BinaryOp::IsNotDistinctFrom;
            BooleanArray::new(
                if eq {
                    BooleanBuffer::new_set(len)
                } else {
                    BooleanBuffer::new_unset(len)
                },
                None,
            )
        } else {
            BooleanArray::new_null(len)
        }),
        (None, Some(_)) => Ok(if !is_null_safe {
            BooleanArray::new_null(len)
        } else {
            let rhs_is_null = eval_is_null_bool_buf(rhs, len);
            let bb = if op == BinaryOp::IsNotDistinctFrom {
                rhs_is_null
            } else {
                !&rhs_is_null
            };
            BooleanArray::new(bb, None)
        }),
        (Some(_), None) => Ok(if !is_null_safe {
            BooleanArray::new_null(len)
        } else {
            let lhs_is_null = eval_is_null_bool_buf(lhs, len);
            let bb = if op == BinaryOp::IsNotDistinctFrom {
                lhs_is_null
            } else {
                !&lhs_is_null
            };
            BooleanArray::new(bb, None)
        }),
        (Some(a), Some(b)) => eval_cmp_typed(lhs, a, op, rhs, b, len),
    }
}

fn eval_cmp_scalar_scalar(a: &Value, op: BinaryOp, b: &Value, len: usize) -> Result<BooleanArray> {
    let res: Option<bool> = match op {
        BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => {
            let eq = match (a, b) {
                (Value::Null, Value::Null) => true,
                (Value::Null, _) | (_, Value::Null) => false,
                _ => matches!(sql_compare(a, b)?, Some(Ordering::Equal)),
            };
            Some(if op == BinaryOp::IsDistinctFrom {
                !eq
            } else {
                eq
            })
        }
        _ => sql_compare(a, b)?.map(|ord| ordering_matches(ord, op)),
    };
    Ok(match res {
        None => BooleanArray::new_null(len),
        Some(true) => BooleanArray::new(BooleanBuffer::new_set(len), None),
        Some(false) => BooleanArray::new(BooleanBuffer::new_unset(len), None),
    })
}

fn eval_cmp_dynamic(
    lhs: &ColumnarValue,
    op: BinaryOp,
    rhs: &ColumnarValue,
    len: usize,
) -> Result<BooleanArray> {
    let is_null_safe = matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let lv = lhs.value_at(i)?;
        let rv = rhs.value_at(i)?;
        if is_null_safe {
            let eq = match (&lv, &rv) {
                (Value::Null, Value::Null) => true,
                (Value::Null, _) | (_, Value::Null) => false,
                _ => matches!(sql_compare(&lv, &rv)?, Some(Ordering::Equal)),
            };
            out.push(Some(if op == BinaryOp::IsDistinctFrom {
                !eq
            } else {
                eq
            }));
        } else {
            out.push(sql_compare(&lv, &rv)?.map(|ord| ordering_matches(ord, op)));
        }
    }
    Ok(BooleanArray::from(out))
}

fn eval_cmp_typed(
    lhs: &ColumnarValue,
    lt: DataType,
    op: BinaryOp,
    rhs: &ColumnarValue,
    rt: DataType,
    len: usize,
) -> Result<BooleanArray> {
    // 0. List comparisons (Arrow `arrow_ord::cmp` does not support nested ListArrays)
    if let (
        DataType::List {
            elem: e1,
            depth: d1,
        },
        DataType::List {
            elem: e2,
            depth: d2,
        },
    ) = (lt, rt)
        && d1 == d2
        && (e1 == e2 || (e1.is_numeric() && e2.is_numeric()))
    {
        return eval_cmp_list(lhs, lt, op, rhs, rt, len);
    }

    // 1. Same-type fast paths
    if lt == rt {
        // Arrow 60's comparisons (including DISTINCT) implement IEEE totalOrder.
        return eval_cmp_arrow_same_type(lhs, lt, op, rhs, len);
    }

    // 2. Int32 vs Int64: exact widening to Int64 + Arrow kernel
    if matches!(
        (lt, rt),
        (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32)
    ) {
        let l64 = lhs.clone().into_array(len, DataType::Int64)?;
        let r64 = rhs.clone().into_array(len, DataType::Int64)?;
        return apply_arrow_cmp(&l64, &r64, op);
    }

    // 3. Cross-numeric exact SqlNumber slice comparison
    if is_numeric(lt) && is_numeric(rt) {
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::event("exact_numeric", len.div_ceil(8));
        return eval_cmp_cross_numeric(lhs, lt, op, rhs, rt, len);
    }

    // 4. Timestamp vs VarChar (parse string into Timestamp, skipping rows where the other side is NULL)
    if matches!(
        (lt, rt),
        (DataType::Timestamp, DataType::VarChar) | (DataType::VarChar, DataType::Timestamp)
    ) {
        return eval_cmp_timestamp_varchar(lhs, lt, op, rhs, rt, len);
    }

    // 5. Incompatible types: only error if any non-null pair exists (matching scalar `sql_compare`!).
    let is_null_safe = matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let lv = lhs.value_at(i)?;
        let rv = rhs.value_at(i)?;
        if is_null_safe {
            let eq = match (&lv, &rv) {
                (Value::Null, Value::Null) => true,
                (Value::Null, _) | (_, Value::Null) => false,
                _ => {
                    return Err(Error::SqlExec(format!(
                        "cannot compare {} and {}",
                        lv.type_name(),
                        rv.type_name()
                    )));
                }
            };
            out.push(Some(if op == BinaryOp::IsDistinctFrom {
                !eq
            } else {
                eq
            }));
        } else if matches!(lv, Value::Null) || matches!(rv, Value::Null) {
            out.push(None);
        } else {
            return Err(Error::SqlExec(format!(
                "cannot compare {} and {}",
                lv.type_name(),
                rv.type_name()
            )));
        }
    }
    Ok(BooleanArray::from(out))
}

fn apply_arrow_cmp(lhs: &dyn Datum, rhs: &dyn Datum, op: BinaryOp) -> Result<BooleanArray> {
    let res = match op {
        BinaryOp::Eq => cmp::eq(lhs, rhs)?,
        BinaryOp::Ne => cmp::neq(lhs, rhs)?,
        BinaryOp::Lt => cmp::lt(lhs, rhs)?,
        BinaryOp::Le => cmp::lt_eq(lhs, rhs)?,
        BinaryOp::Gt => cmp::gt(lhs, rhs)?,
        BinaryOp::Ge => cmp::gt_eq(lhs, rhs)?,
        BinaryOp::IsDistinctFrom => cmp::distinct(lhs, rhs)?,
        BinaryOp::IsNotDistinctFrom => cmp::not_distinct(lhs, rhs)?,
        _ => unreachable!(),
    };
    #[cfg(any(test, feature = "test-hooks"))]
    crate::exec::profile::event("arrow_cmp", res.len().div_ceil(8));
    Ok(res)
}

fn eval_cmp_arrow_same_type(
    lhs: &ColumnarValue,
    dt: DataType,
    op: BinaryOp,
    rhs: &ColumnarValue,
    len: usize,
) -> Result<BooleanArray> {
    match (lhs, rhs) {
        (ColumnarValue::Array(la), ColumnarValue::Array(ra)) => apply_arrow_cmp(la, ra, op),
        (ColumnarValue::Array(la), ColumnarValue::Scalar(sv)) => {
            eval_cmp_array_scalar_arrow(la, sv, op, false)
        }
        (ColumnarValue::Scalar(sv), ColumnarValue::Array(ra)) => {
            eval_cmp_array_scalar_arrow(ra, sv, op, true)
        }
        _ => {
            let la = lhs.clone().into_array(len, dt)?;
            let ra = rhs.clone().into_array(len, dt)?;
            apply_arrow_cmp(&la, &ra, op)
        }
    }
}

fn eval_cmp_array_scalar_arrow(
    arr: &ArrayRef,
    scalar: &Value,
    op: BinaryOp,
    scalar_on_left: bool,
) -> Result<BooleanArray> {
    let apply = |s: &dyn Datum| -> Result<BooleanArray> {
        if scalar_on_left {
            apply_arrow_cmp(s, arr, op)
        } else {
            apply_arrow_cmp(arr, s, op)
        }
    };
    match scalar {
        Value::Bool(v) => apply(&BooleanArray::new_scalar(*v)),
        Value::Int32(v) => apply(&Int32Array::new_scalar(*v)),
        Value::Int64(v) => apply(&Int64Array::new_scalar(*v)),
        Value::UInt64(v) => apply(&UInt64Array::new_scalar(*v)),
        Value::Float32(v) => apply(&Float32Array::new_scalar(*v)),
        Value::Float64(v) => apply(&Float64Array::new_scalar(*v)),
        Value::Timestamp(v) => apply(&TimestampMicrosecondArray::new_scalar(*v)),
        Value::VarChar(v) => apply(&StringViewArray::new_scalar(v.as_str())),
        Value::VarBytes(v) => apply(&BinaryViewArray::new_scalar(v.as_slice())),
        other => Err(Error::SqlExec(format!(
            "unexpected scalar {} in same-type Arrow comparison",
            other.type_name()
        ))),
    }
}

enum NumSlice<'a> {
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    U64(&'a UInt64Array),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    Scalar(SqlNumber),
}

impl<'a> NumSlice<'a> {
    fn from_col(cv: &'a ColumnarValue, dt: DataType) -> Self {
        match cv {
            ColumnarValue::Scalar(v) => Self::Scalar(SqlNumber::from_value(v).unwrap()),
            ColumnarValue::Array(arr) => match dt {
                DataType::Int32 => Self::I32(arr.as_any().downcast_ref().unwrap()),
                DataType::Int64 => Self::I64(arr.as_any().downcast_ref().unwrap()),
                DataType::UInt64 => Self::U64(arr.as_any().downcast_ref().unwrap()),
                DataType::Float32 => Self::F32(arr.as_any().downcast_ref().unwrap()),
                DataType::Float64 => Self::F64(arr.as_any().downcast_ref().unwrap()),
                _ => unreachable!(),
            },
            ColumnarValue::Dynamic(_) => unreachable!(),
        }
    }

    #[inline]
    fn nulls(&self) -> Option<&NullBuffer> {
        match self {
            Self::I32(a) => a.nulls(),
            Self::I64(a) => a.nulls(),
            Self::U64(a) => a.nulls(),
            Self::F32(a) => a.nulls(),
            Self::F64(a) => a.nulls(),
            Self::Scalar(_) => None,
        }
    }

    #[inline]
    fn is_null(&self, i: usize) -> bool {
        match self {
            Self::I32(a) => a.is_null(i),
            Self::I64(a) => a.is_null(i),
            Self::U64(a) => a.is_null(i),
            Self::F32(a) => a.is_null(i),
            Self::F64(a) => a.is_null(i),
            Self::Scalar(_) => false,
        }
    }

    #[inline]
    fn get(&self, i: usize) -> SqlNumber {
        match self {
            Self::I32(a) => SqlNumber::from_i32(a.value(i)),
            Self::I64(a) => SqlNumber::from_i64(a.value(i)),
            Self::U64(a) => SqlNumber::from_u64(a.value(i)),
            Self::F32(a) => SqlNumber::from_f32(a.value(i)),
            Self::F64(a) => SqlNumber::from_f64(a.value(i)),
            Self::Scalar(n) => *n,
        }
    }
}

fn eval_cmp_cross_numeric(
    lhs: &ColumnarValue,
    lt: DataType,
    op: BinaryOp,
    rhs: &ColumnarValue,
    rt: DataType,
    len: usize,
) -> Result<BooleanArray> {
    let ls = NumSlice::from_col(lhs, lt);
    let rs = NumSlice::from_col(rhs, rt);
    let is_null_safe = matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);
    if is_null_safe {
        let ne = op == BinaryOp::IsDistinctFrom;
        let mut b = BooleanBufferBuilder::new(len);
        for i in 0..len {
            let eq = match (ls.is_null(i), rs.is_null(i)) {
                (true, true) => true,
                (true, false) | (false, true) => false,
                (false, false) => ls.get(i).cmp(rs.get(i)) == Ordering::Equal,
            };
            b.append(if ne { !eq } else { eq });
        }
        Ok(BooleanArray::new(b.finish(), None))
    } else {
        let nulls = NullBuffer::union(ls.nulls(), rs.nulls());
        let mut b = BooleanBufferBuilder::new(len);
        for i in 0..len {
            if nulls.as_ref().is_some_and(|nb| nb.is_null(i)) {
                b.append(false);
            } else {
                b.append(ordering_matches(ls.get(i).cmp(rs.get(i)), op));
            }
        }
        Ok(BooleanArray::new(b.finish(), nulls))
    }
}

fn eval_cmp_timestamp_varchar(
    lhs: &ColumnarValue,
    lt: DataType,
    op: BinaryOp,
    rhs: &ColumnarValue,
    _rt: DataType,
    len: usize,
) -> Result<BooleanArray> {
    let is_null_safe = matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let (ts_opt, str_opt, flipped) = if lt == DataType::Timestamp {
            (lhs.value_at(i)?, rhs.value_at(i)?, false)
        } else {
            (rhs.value_at(i)?, lhs.value_at(i)?, true)
        };
        match (ts_opt, str_opt) {
            (Value::Null, Value::Null) => {
                out.push(is_null_safe.then_some(op == BinaryOp::IsNotDistinctFrom));
            }
            (Value::Null, _) | (_, Value::Null) => {
                out.push(is_null_safe.then_some(op == BinaryOp::IsDistinctFrom));
            }
            (Value::Timestamp(a), Value::VarChar(s)) => {
                let b = parse_timestamp_micros(&s)?;
                let ord = if flipped { b.cmp(&a) } else { a.cmp(&b) };
                out.push(Some(ordering_matches(ord, op)));
            }
            _ => unreachable!(),
        }
    }
    Ok(BooleanArray::from(out))
}

// =========================================================================
// IS [NOT] NULL, BETWEEN, IN, LIKE, CONCAT
// =========================================================================
