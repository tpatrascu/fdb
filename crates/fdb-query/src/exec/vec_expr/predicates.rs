use super::*;

pub(super) fn eval_is_null_bool_buf(val: &ColumnarValue, len: usize) -> BooleanBuffer {
    match val {
        ColumnarValue::Scalar(Value::Null) => BooleanBuffer::new_set(len),
        ColumnarValue::Scalar(_) => BooleanBuffer::new_unset(len),
        ColumnarValue::Array(arr) => {
            if matches!(arr.data_type(), ArrowDataType::Null) {
                BooleanBuffer::new_set(len)
            } else {
                match arr.nulls() {
                    None => BooleanBuffer::new_unset(len),
                    Some(nulls) => !nulls.inner(),
                }
            }
        }
        ColumnarValue::Dynamic(vals) => {
            BooleanBuffer::collect_bool(vals.len(), |i| matches!(vals[i], Value::Null))
        }
    }
}

pub(super) fn eval_is_null(val: &ColumnarValue, len: usize, negated: bool) -> ColumnarValue {
    let is_null_buf = eval_is_null_bool_buf(val, len);
    let buf = if negated { !&is_null_buf } else { is_null_buf };
    ColumnarValue::Array(Arc::new(BooleanArray::new(buf, None)))
}

pub(super) fn eval_in_list(
    expr: &VecExpr,
    list: &[VecExpr],
    negated: bool,
    const_set: Option<&ConstInSet>,
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let lhs = expr.eval_non_empty(batch, params)?;

    if matches!(lhs, ColumnarValue::Scalar(Value::Null)) {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if list.is_empty() {
        // `x IN ()` => FALSE for non-null x, NULL for null x; `x NOT IN ()` => TRUE / NULL.
        let is_null = eval_is_null_bool_buf(&lhs, len);
        let values = if negated {
            BooleanBuffer::new_set(len)
        } else {
            BooleanBuffer::new_unset(len)
        };
        let nulls = (is_null.count_set_bits() > 0).then(|| NullBuffer::new(!&is_null));
        return Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
            values, nulls,
        ))));
    }

    // Fast path: constant non-null same-type HashSet lookup directly on typed Arrow slices!
    if let (Some(cset), ColumnarValue::Array(arr)) = (const_set, &lhs)
        && let Some(res) = eval_in_const_set(arr.as_ref(), cset, negated)
    {
        return Ok(ColumnarValue::Array(Arc::new(res)));
    }

    // General SQL 3-valued IN semantics:
    // - lhs is NULL => NULL
    // - any item equals lhs => !negated (short-circuit remaining items for that row!)
    // - else any item is NULL => NULL
    // - else => negated
    let lhs_null = eval_is_null_bool_buf(&lhs, len);
    let mut matched = vec![false; len];
    let mut saw_null = vec![false; len];
    let mut unresolved = len - lhs_null.count_set_bits();
    let lhs_type = expr.eval_properties().runtime_type;

    for item in list {
        if unresolved == 0 {
            break;
        }

        if unresolved == len || !item.eval_properties().needs_comparison_selection(lhs_type) {
            let rv = item.eval_non_empty(batch, params)?;
            let eq = eval_binary_cmp(&lhs, BinaryOp::Eq, &rv, len)?;
            for (i, is_matched) in matched.iter_mut().enumerate() {
                if !lhs_null.value(i) && !*is_matched {
                    if eq.is_null(i) {
                        saw_null[i] = true;
                    } else if eq.value(i) {
                        *is_matched = true;
                        unresolved -= 1;
                    }
                }
            }
        } else {
            let mut active = Vec::with_capacity(unresolved);
            for (i, &is_matched) in matched.iter().enumerate() {
                if !lhs_null.value(i) && !is_matched {
                    active.push(i as u32);
                }
            }
            let sub_batch = take_sub_batch(item, batch, &active)?;
            let sub_lhs = take_columnar_value(&lhs, &active)?;
            let sub_rhs = item.eval_non_empty(&sub_batch, params)?;
            let eq = eval_binary_cmp(&sub_lhs, BinaryOp::Eq, &sub_rhs, active.len())?;
            for (sub_i, &idx) in active.iter().enumerate() {
                let i = idx as usize;
                if eq.is_null(sub_i) {
                    saw_null[i] = true;
                } else if eq.value(sub_i) {
                    matched[i] = true;
                    unresolved -= 1;
                }
            }
        }
    }

    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        if lhs_null.value(i) {
            out.push(None);
        } else if matched[i] {
            out.push(Some(!negated));
        } else if saw_null[i] {
            out.push(None);
        } else {
            out.push(Some(negated));
        }
    }
    Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
}

fn eval_in_const_set(arr: &dyn Array, cset: &ConstInSet, negated: bool) -> Option<BooleanArray> {
    let len = arr.len();
    let mut b = BooleanBufferBuilder::new(len);
    match (arr.data_type(), cset) {
        (ArrowDataType::Boolean, ConstInSet::Bool(set)) => {
            let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            for i in 0..len {
                let m = !a.is_null(i) && set.contains(&a.value(i));
                b.append(if negated { !m } else { m });
            }
        }
        (ArrowDataType::Int32, ConstInSet::Int32(set)) => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            let vals = a.values();
            for i in 0..len {
                let m = set.contains(&vals[i]);
                b.append(if negated { !m } else { m });
            }
        }
        (ArrowDataType::Int64, ConstInSet::Int64(set)) => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            let vals = a.values();
            for i in 0..len {
                let m = set.contains(&vals[i]);
                b.append(if negated { !m } else { m });
            }
        }
        (ArrowDataType::UInt64, ConstInSet::UInt64(set)) => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let vals = a.values();
            for i in 0..len {
                let m = set.contains(&vals[i]);
                b.append(if negated { !m } else { m });
            }
        }
        (ArrowDataType::Timestamp(TimeUnit::Microsecond, None), ConstInSet::Timestamp(set)) => {
            let a = arr
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            let vals = a.values();
            for i in 0..len {
                let m = set.contains(&vals[i]);
                b.append(if negated { !m } else { m });
            }
        }
        (ArrowDataType::Utf8View, ConstInSet::VarChar(set)) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            for i in 0..len {
                let m = !a.is_null(i) && set.contains(a.value(i));
                b.append(if negated { !m } else { m });
            }
        }
        (ArrowDataType::BinaryView, ConstInSet::VarBytes(set)) => {
            let a = arr.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            for i in 0..len {
                let m = !a.is_null(i) && set.contains(a.value(i));
                b.append(if negated { !m } else { m });
            }
        }
        _ => return None,
    }
    Some(BooleanArray::new(b.finish(), arr.nulls().cloned()))
}

pub(super) fn eval_like(
    expr: &VecExpr,
    pattern: &VecExpr,
    negated: bool,
    case_insensitive: bool,
    const_pattern: Option<&CompiledLike>,
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let text_val = expr.eval_non_empty(batch, params)?;
    let pat_val = if const_pattern.is_some() {
        None
    } else {
        Some(pattern.eval_non_empty(batch, params)?)
    };

    let mut matcher = LikeMatcher::default();
    let scalar_pattern = if let Some(ColumnarValue::Scalar(Value::VarChar(p))) = &pat_val {
        Some(CompiledLike::compile(p, case_insensitive))
    } else {
        None
    };
    let prepared = const_pattern.or(scalar_pattern.as_ref());

    if let Some(text) = string_views(&text_val) {
        if matches!(pat_val, Some(ColumnarValue::Scalar(Value::Null))) {
            return Ok(ColumnarValue::Array(Arc::new(BooleanArray::new_null(len))));
        }
        if let Some(pattern) = prepared {
            return Ok(match_like_rows(len, text.nulls().cloned(), |i| {
                pattern.matches(text.value(i), &mut matcher) ^ negated
            }));
        }
        if let Some(patterns) = pat_val.as_ref().and_then(string_views) {
            let nulls = NullBuffer::union(text.nulls(), patterns.nulls());
            return Ok(match_like_rows(len, nulls, |i| {
                matcher.matches(text.value(i), patterns.value(i), case_insensitive) ^ negated
            }));
        }
    }
    if let ColumnarValue::Scalar(Value::VarChar(text)) = &text_val {
        if let Some(compiled) = prepared
            && (const_pattern.is_none() || matches!(pattern, VecExpr::Literal(Value::VarChar(_))))
        {
            let matched = compiled.matches(text, &mut matcher) ^ negated;
            return Ok(match_like_rows(len, None, |_| matched));
        }
        if let Some(patterns) = pat_val.as_ref().and_then(string_views) {
            return Ok(match_like_rows(len, patterns.nulls().cloned(), |i| {
                matcher.matches(text, patterns.value(i), case_insensitive) ^ negated
            }));
        }
    }
    if matches!(text_val, ColumnarValue::Scalar(Value::Null))
        && pat_val.as_ref().and_then(string_views).is_some()
    {
        return Ok(ColumnarValue::Array(Arc::new(BooleanArray::new_null(len))));
    }

    // General path (NULLs, scalars, or type-error checking matching `expr.rs`).
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let tv = text_val.value_at(i)?;
        let pv = match (&pat_val, const_pattern) {
            (Some(p), _) => p.value_at(i)?,
            (None, Some(_)) => {
                if let VecExpr::Literal(v) = pattern {
                    v.clone()
                } else {
                    unreachable!()
                }
            }
            (None, None) => unreachable!(),
        };
        match (tv, pv) {
            (Value::Null, _) | (_, Value::Null) => out.push(None),
            (Value::VarChar(s), Value::VarChar(p)) => {
                let matched = match prepared {
                    Some(cp) => cp.matches(&s, &mut matcher),
                    None => matcher.matches(&s, &p, case_insensitive),
                };
                out.push(Some(matched ^ negated));
            }
            (a, b) => {
                return Err(Error::SqlExec(format!(
                    "LIKE expects VARCHAR arguments, got {} and {}",
                    a.type_name(),
                    b.type_name()
                )));
            }
        }
    }
    Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
}

pub(super) fn string_views(value: &ColumnarValue) -> Option<&StringViewArray> {
    match value {
        ColumnarValue::Array(array) => array.as_any().downcast_ref::<StringViewArray>(),
        _ => None,
    }
}

fn match_like_rows(
    len: usize,
    nulls: Option<NullBuffer>,
    mut matches: impl FnMut(usize) -> bool,
) -> ColumnarValue {
    let mut values = BooleanBufferBuilder::new(len);
    for i in 0..len {
        values.append(nulls.as_ref().is_none_or(|nulls| nulls.is_valid(i)) && matches(i));
    }
    ColumnarValue::Array(Arc::new(BooleanArray::new(values.finish(), nulls)))
}
