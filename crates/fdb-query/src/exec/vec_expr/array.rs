use super::*;
use arrow_array::ListArray;
use arrow_buffer::OffsetBuffer;
use arrow_schema::Field;

use crate::exec::batch::values_to_arrow_array;
use crate::sql::expr::{
    cmp_op_matches, eval_array_append_scalar, eval_array_cat_scalar,
    eval_array_contains_all_scalar, eval_array_contains_scalar, eval_array_distinct_scalar,
    eval_array_index_scalar, eval_array_length_scalar, eval_array_overlap_scalar,
    eval_array_position_scalar, eval_array_prepend_scalar, eval_array_quantified_scalar,
    eval_array_slice_scalar, eval_array_sort_scalar, eval_cardinality_scalar,
    eval_make_array_scalar, value_to_i64_index,
};
use crate::sql::types::parse_pg_array_literal;
use crate::types::{MAX_ARRAY_ELEMENTS, ScalarType};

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

/// Vectorized comparison (`=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`)
/// for compatible `List` operands (same depth, equal or cross-numeric leaf scalar types).
pub(super) fn eval_cmp_list(
    lhs: &ColumnarValue,
    lt: DataType,
    op: BinaryOp,
    rhs: &ColumnarValue,
    rt: DataType,
    len: usize,
) -> Result<BooleanArray> {
    let is_null_safe = matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);

    // Fast path: both are same-type 1-D primitive ListArrays.
    if lt == rt
        && let (DataType::List { elem, depth }, ColumnarValue::Array(la), ColumnarValue::Array(ra)) =
            (lt, lhs, rhs)
        && depth.get() == 1
        && let Some(res) = eval_cmp_list_1d_fast(
            la.as_any().downcast_ref::<ListArray>().unwrap(),
            ra.as_any().downcast_ref::<ListArray>().unwrap(),
            elem,
            op,
            is_null_safe,
        )
    {
        return Ok(res);
    }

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

fn eval_cmp_list_1d_fast(
    la: &ListArray,
    ra: &ListArray,
    elem: ScalarType,
    op: BinaryOp,
    is_null_safe: bool,
) -> Option<BooleanArray> {
    let len = la.len();
    let lo = la.value_offsets();
    let ro = ra.value_offsets();
    let lv = la.values().as_ref();
    let rv = ra.values().as_ref();

    macro_rules! cmp_prim_lists {
        ($arr_ty:ty, $cmp:expr) => {{
            let lchild = lv.as_any().downcast_ref::<$arr_ty>()?;
            let rchild = rv.as_any().downcast_ref::<$arr_ty>()?;
            let lvals = lchild.values();
            let rvals = rchild.values();
            let mut out = Vec::with_capacity(len);
            for row in 0..len {
                let ln = la.is_null(row);
                let rn = ra.is_null(row);
                if ln || rn {
                    if is_null_safe {
                        let eq = ln && rn;
                        out.push(Some(if op == BinaryOp::IsDistinctFrom {
                            !eq
                        } else {
                            eq
                        }));
                    } else {
                        out.push(None);
                    }
                    continue;
                }
                let ls = lo[row] as usize;
                let le = lo[row + 1] as usize;
                let rs = ro[row] as usize;
                let re = ro[row + 1] as usize;
                let llen = le - ls;
                let rlen = re - rs;
                let mut ord = Ordering::Equal;
                for k in 0..llen.min(rlen) {
                    let li = ls + k;
                    let ri = rs + k;
                    let eln = lchild.is_null(li);
                    let ern = rchild.is_null(ri);
                    ord = match (eln, ern) {
                        (true, true) => Ordering::Equal,
                        (true, false) => Ordering::Greater,
                        (false, true) => Ordering::Less,
                        (false, false) => ($cmp)(lvals[li], rvals[ri]),
                    };
                    if ord != Ordering::Equal {
                        break;
                    }
                }
                if ord == Ordering::Equal {
                    ord = llen.cmp(&rlen);
                }
                out.push(Some(ordering_matches(ord, op)));
            }
            Some(BooleanArray::from(out))
        }};
    }

    match elem {
        ScalarType::Int32 => cmp_prim_lists!(Int32Array, |a: i32, b: i32| a.cmp(&b)),
        ScalarType::Int64 => cmp_prim_lists!(Int64Array, |a: i64, b: i64| a.cmp(&b)),
        ScalarType::UInt64 => cmp_prim_lists!(UInt64Array, |a: u64, b: u64| a.cmp(&b)),
        ScalarType::Timestamp => {
            cmp_prim_lists!(TimestampMicrosecondArray, |a: i64, b: i64| a.cmp(&b))
        }
        ScalarType::Float32 => cmp_prim_lists!(Float32Array, |a: f32, b: f32| a.total_cmp(&b)),
        ScalarType::Float64 => cmp_prim_lists!(Float64Array, |a: f64, b: f64| a.total_cmp(&b)),
        _ => None,
    }
}

/// Vectorized cast for `VarChar -> List` and `List -> List`.
pub(super) fn cast_to_list_array(
    arr: &dyn Array,
    src_dt: DataType,
    target: DataType,
) -> Result<ArrayRef> {
    let len = arr.len();
    match (src_dt, target) {
        (DataType::VarChar, target @ DataType::List { .. }) => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(Value::Null);
                } else {
                    vals.push(parse_pg_array_literal(a.value(i), target)?);
                }
            }
            values_to_arrow_array(&vals, target)
        }
        (DataType::List { depth: d1, .. }, target @ DataType::List { depth: d2, .. })
            if d1 == d2 =>
        {
            let list = arr.as_any().downcast_ref::<ListArray>().unwrap();
            let child_target = target.element_type().unwrap();
            let nulls = list.nulls().cloned();
            let offs = list.value_offsets();
            let base = if len == 0 { 0 } else { offs[0] };
            let child_len = if len == 0 {
                0
            } else {
                (offs[len] - base) as usize
            };
            let sliced_child = if child_len == 0 {
                list.values().slice(0, 0)
            } else {
                list.values().slice(base as usize, child_len)
            };
            let cast_child = cast_array(sliced_child.as_ref(), child_target)?;
            let new_offsets = if base == 0 {
                list.offsets().clone()
            } else {
                let mut rel = Vec::with_capacity(len + 1);
                for &o in offs.iter().take(len + 1) {
                    rel.push(o - base);
                }
                OffsetBuffer::new(ScalarBuffer::from(rel))
            };
            let field = Arc::new(Field::new("item", child_target.to_arrow_type(), true));
            Ok(Arc::new(ListArray::try_new(
                field,
                new_offsets,
                cast_child,
                nulls,
            )?))
        }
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

/// Count total nested element slots across all list levels for row `row` of `list`.
fn list_row_nested_elements(list: &ListArray, row: usize) -> usize {
    if list.is_null(row) {
        return 0;
    }
    let offs = list.value_offsets();
    let start = offs[row] as usize;
    let end = offs[row + 1] as usize;
    let mut total = end - start;
    if let Some(child) = list.values().as_any().downcast_ref::<ListArray>() {
        for i in start..end {
            total = total.saturating_add(list_row_nested_elements(child, i));
        }
    }
    total
}

fn check_list_array_element_cap(list: &ListArray) -> Result<()> {
    let is_nested = matches!(list.values().data_type(), ArrowDataType::List(_));
    let offs = list.value_offsets();
    for row in 0..list.len() {
        if list.is_null(row) {
            continue;
        }
        let count = if is_nested {
            list_row_nested_elements(list, row)
        } else {
            (offs[row + 1] - offs[row]) as usize
        };
        if count > MAX_ARRAY_ELEMENTS {
            return Err(Error::SqlExec(format!(
                "array element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
            )));
        }
    }
    Ok(())
}

pub(super) fn eval_make_array(
    target_dt: DataType,
    args: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let Some((elem, depth)) = target_dt.list_parts() else {
        return Err(Error::SqlExec(format!(
            "MakeArray target must be an array type, got {}",
            target_dt.name()
        )));
    };
    if args.is_empty() {
        return Ok(ColumnarValue::Scalar(Value::List {
            elem,
            depth,
            values: Vec::new(),
        }));
    }
    let mut evaled = Vec::with_capacity(args.len());
    let mut all_scalar = true;
    for arg in args {
        let cv = arg.eval_non_empty(batch, params)?;
        if !matches!(cv, ColumnarValue::Scalar(_)) {
            all_scalar = false;
        }
        evaled.push(cv);
    }
    if all_scalar {
        let raw: Vec<Value> = evaled
            .into_iter()
            .map(|cv| match cv {
                ColumnarValue::Scalar(v) => v,
                _ => unreachable!(),
            })
            .collect();
        return Ok(ColumnarValue::Scalar(eval_make_array_scalar(
            target_dt, raw,
        )?));
    }
    let child_dt = target_dt.element_type().unwrap();
    let k = evaled.len();
    if k > MAX_ARRAY_ELEMENTS {
        return Err(Error::SqlExec(format!(
            "array element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
        )));
    }
    let mut col_arrays: Vec<ArrayRef> = Vec::with_capacity(k);
    for cv in evaled {
        col_arrays.push(cv.into_array(len, child_dt)?);
    }

    // Build interleaved child array row-major using typed primitive fast path or `concat` + `take`.
    let total_elems = len
        .checked_mul(k)
        .ok_or_else(|| Error::SqlExec("MakeArray total elements overflow".into()))?;
    let total_elems_i32 = i32::try_from(total_elems)
        .map_err(|_| Error::SqlExec("ListArray total elements exceed i32::MAX".into()))?;
    let mut offsets = Vec::with_capacity(len + 1);
    let mut cur = 0i32;
    offsets.push(0);
    let k_i32 = k as i32;
    for _ in 0..len {
        cur += k_i32;
        offsets.push(cur);
    }
    debug_assert_eq!(cur, total_elems_i32);

    let child_arr: ArrayRef = if child_dt == DataType::Int64 {
        let mut vals = Vec::with_capacity(total_elems);
        let has_nulls = col_arrays.iter().any(|a| a.null_count() > 0);
        let typed: Vec<&Int64Array> = col_arrays
            .iter()
            .map(|a| a.as_any().downcast_ref::<Int64Array>().unwrap())
            .collect();
        let mut valid = has_nulls.then(|| BooleanBufferBuilder::new(total_elems));
        for row in 0..len {
            for a in &typed {
                if a.is_null(row) {
                    vals.push(0);
                    if let Some(vb) = valid.as_mut() {
                        vb.append(false);
                    }
                } else {
                    vals.push(a.value(row));
                    if let Some(vb) = valid.as_mut() {
                        vb.append(true);
                    }
                }
            }
        }
        let nulls = valid.map(|mut vb| NullBuffer::new(vb.finish()));
        Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls))
    } else {
        // General vectorized interleave via Arrow `concat` + `take` (zero `Value` allocation!).
        let refs: Vec<&dyn Array> = col_arrays.iter().map(Arc::as_ref).collect();
        let stacked = arrow_select::concat::concat(&refs)?;
        let mut indices = Vec::with_capacity(total_elems);
        for row in 0..len {
            for c in 0..k {
                indices.push((c * len + row) as u32);
            }
        }
        take::take(stacked.as_ref(), &UInt32Array::from(indices), None)?
    };
    let field = Arc::new(Field::new("item", child_dt.to_arrow_type(), true));
    let list = ListArray::try_new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        child_arr,
        None,
    )?;
    check_list_array_element_cap(&list)?;
    Ok(ColumnarValue::Array(Arc::new(list)))
}

pub(super) fn eval_array_cat(
    a: ColumnarValue,
    b: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(av), ColumnarValue::Scalar(bv)) = (&a, &b) {
        return Ok(ColumnarValue::Scalar(eval_array_cat_scalar(
            av.clone(),
            bv.clone(),
        )?));
    }
    if matches!(a, ColumnarValue::Scalar(Value::Null))
        || matches!(b, ColumnarValue::Scalar(Value::Null))
    {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    // Fast path when both sides have known compatible List types.
    if let (Some(ta), Some(tb)) = (a.data_type(), b.data_type())
        && let (
            DataType::List {
                elem: e1,
                depth: d1,
            },
            DataType::List {
                elem: e2,
                depth: d2,
            },
        ) = (ta, tb)
        && d1 == d2
        && let Some(unified_elem) = lossless_common_type(e1.to_data_type(), e2.to_data_type())
    {
        let target = DataType::List {
            elem: ScalarType::from_data_type(unified_elem).unwrap(),
            depth: d1,
        };
        let la_ref = a.into_array(len, target)?;
        let rb_ref = b.into_array(len, target)?;
        let la = la_ref.as_any().downcast_ref::<ListArray>().unwrap();
        let rb = rb_ref.as_any().downcast_ref::<ListArray>().unwrap();
        let child_dt = target.element_type().unwrap();

        let lo = la.value_offsets();
        let ro = rb.value_offsets();
        let l_base = if len == 0 { 0 } else { lo[0] as usize };
        let l_end = if len == 0 { 0 } else { lo[len] as usize };
        let r_base = if len == 0 { 0 } else { ro[0] as usize };
        let r_end = if len == 0 { 0 } else { ro[len] as usize };
        let l_slice = la.values().slice(l_base, l_end - l_base);
        let r_slice = rb.values().slice(r_base, r_end - r_base);
        let combined_child = arrow_select::concat::concat(&[l_slice.as_ref(), r_slice.as_ref()])?;
        let r_shift = l_slice.len();

        let mut offsets = Vec::with_capacity(len + 1);
        offsets.push(0i32);
        let mut indices: Vec<u32> = Vec::with_capacity(l_slice.len().saturating_add(r_slice.len()));
        let mut valid = Vec::with_capacity(len);
        let mut has_nulls = false;
        let mut cur = 0i32;
        for row in 0..len {
            if la.is_null(row) || rb.is_null(row) {
                has_nulls = true;
                valid.push(false);
                offsets.push(cur);
            } else {
                valid.push(true);
                let ls = (lo[row] as usize) - l_base;
                let le = (lo[row + 1] as usize) - l_base;
                let rs = (ro[row] as usize) - r_base;
                let re = (ro[row + 1] as usize) - r_base;
                let row_len = (le - ls) + (re - rs);
                if row_len > MAX_ARRAY_ELEMENTS {
                    return Err(Error::SqlExec(format!(
                        "array element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
                    )));
                }
                for i in ls..le {
                    indices.push(i as u32);
                }
                for i in rs..re {
                    indices.push((r_shift + i) as u32);
                }
                let add = i32::try_from(row_len).map_err(|_| {
                    Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                })?;
                cur = cur.checked_add(add).ok_or_else(|| {
                    Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                })?;
                offsets.push(cur);
            }
        }
        let child_arr = take::take(combined_child.as_ref(), &UInt32Array::from(indices), None)?;
        let field = Arc::new(Field::new("item", child_dt.to_arrow_type(), true));
        let nulls = has_nulls.then(|| NullBuffer::from(valid));
        let list = ListArray::try_new(
            field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            child_arr,
            nulls,
        )?;
        check_list_array_element_cap(&list)?;
        return Ok(ColumnarValue::Array(Arc::new(list)));
    }

    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(eval_array_cat_scalar(a.value_at(i)?, b.value_at(i)?)?);
    }
    Ok(ColumnarValue::Dynamic(out))
}

pub(super) fn eval_array_append_prepend(
    arr_cv: ColumnarValue,
    elem_cv: ColumnarValue,
    is_append: bool,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(av), ColumnarValue::Scalar(ev)) = (&arr_cv, &elem_cv) {
        let res = if is_append {
            eval_array_append_scalar(av.clone(), ev.clone())?
        } else {
            eval_array_prepend_scalar(ev.clone(), av.clone())?
        };
        return Ok(ColumnarValue::Scalar(res));
    }
    if matches!(arr_cv, ColumnarValue::Scalar(Value::Null)) {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }

    // Fast vectorized path when `arr_cv` has a concrete `DataType::List` and element coercion
    // cannot fail on rows where `arr_cv` is NULL (preserving short-circuit parity with scalar).
    if let Some(arr_dt @ DataType::List { elem, depth }) = arr_cv.data_type() {
        let child_dt = arr_dt.element_type().unwrap();
        let elem_dt = elem_cv.data_type();
        let cast_infallible = matches!(elem_cv, ColumnarValue::Scalar(Value::Null))
            || matches!(&elem_cv, ColumnarValue::Array(a) if matches!(a.data_type(), ArrowDataType::Null))
            || elem_dt == Some(child_dt)
            || elem_dt
                .and_then(|src| lossless_common_type(src, child_dt))
                .is_some_and(|u| u == child_dt);
        let arr_has_nulls = match &arr_cv {
            ColumnarValue::Array(a) => a.null_count() > 0,
            ColumnarValue::Scalar(Value::Null) => true,
            ColumnarValue::Scalar(_) => false,
            ColumnarValue::Dynamic(_) => true,
        };
        if !arr_has_nulls || cast_infallible {
            let arr_ref = arr_cv.into_array(len, arr_dt)?;
            let list = arr_ref.as_any().downcast_ref::<ListArray>().unwrap();
            let elem_ref = elem_cv.into_array(len, child_dt)?;

            // Ultra-fast zero-take path for 1-D Int64[] || Int64 (W10 hot path!).
            if depth.get() == 1 && elem == ScalarType::Int64 {
                let child = list.values().as_any().downcast_ref::<Int64Array>().unwrap();
                let elem_arr = elem_ref.as_any().downcast_ref::<Int64Array>().unwrap();
                let offs = list.value_offsets();
                let total_est: usize = (0..len)
                    .map(|r| {
                        if list.is_null(r) {
                            0
                        } else {
                            (offs[r + 1] - offs[r]) as usize + 1
                        }
                    })
                    .sum();
                let mut out_vals = Vec::with_capacity(total_est);
                let mut out_offsets = Vec::with_capacity(len + 1);
                out_offsets.push(0i32);
                let child_has_nulls = child.null_count() > 0 || elem_arr.null_count() > 0;
                let mut child_valid = child_has_nulls.then(|| BooleanBufferBuilder::new(total_est));
                let cvals = child.values();
                let evals = elem_arr.values();
                let mut cur = 0i32;
                for row in 0..len {
                    if list.is_null(row) {
                        out_offsets.push(cur);
                        continue;
                    }
                    let s = offs[row] as usize;
                    let e = offs[row + 1] as usize;
                    let new_len = (e - s) + 1;
                    if new_len > MAX_ARRAY_ELEMENTS {
                        return Err(Error::SqlExec(format!(
                            "array element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
                        )));
                    }
                    let push_elem =
                        |out_vals: &mut Vec<i64>,
                         child_valid: &mut Option<BooleanBufferBuilder>| {
                            if elem_arr.is_null(row) {
                                out_vals.push(0);
                                if let Some(vb) = child_valid.as_mut() {
                                    vb.append(false);
                                }
                            } else {
                                out_vals.push(evals[row]);
                                if let Some(vb) = child_valid.as_mut() {
                                    vb.append(true);
                                }
                            }
                        };
                    if !is_append {
                        push_elem(&mut out_vals, &mut child_valid);
                    }
                    out_vals.extend_from_slice(&cvals[s..e]);
                    if let Some(vb) = child_valid.as_mut() {
                        if child.null_count() == 0 {
                            vb.append_n(e - s, true);
                        } else {
                            for i in s..e {
                                vb.append(child.is_valid(i));
                            }
                        }
                    }
                    if is_append {
                        push_elem(&mut out_vals, &mut child_valid);
                    }
                    let add = i32::try_from(new_len).map_err(|_| {
                        Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                    })?;
                    cur = cur.checked_add(add).ok_or_else(|| {
                        Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                    })?;
                    out_offsets.push(cur);
                }
                let child_nulls = child_valid.map(|mut vb| NullBuffer::new(vb.finish()));
                let new_child: ArrayRef =
                    Arc::new(Int64Array::new(ScalarBuffer::from(out_vals), child_nulls));
                let field = Arc::new(Field::new("item", ArrowDataType::Int64, true));
                let out_list = ListArray::try_new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(out_offsets)),
                    new_child,
                    list.nulls().cloned(),
                )?;
                return Ok(ColumnarValue::Array(Arc::new(out_list)));
            }

            // General vectorized concat + take path for all other element types & depths 1..=4.
            let offs = list.value_offsets();
            let base = if len == 0 { 0 } else { offs[0] as usize };
            let end = if len == 0 { 0 } else { offs[len] as usize };
            let child_slice = list.values().slice(base, end - base);
            let elem_shift = child_slice.len();
            let combined =
                arrow_select::concat::concat(&[child_slice.as_ref(), elem_ref.as_ref()])?;
            let mut out_offsets = Vec::with_capacity(len + 1);
            out_offsets.push(0i32);
            let mut indices: Vec<u32> = Vec::with_capacity(child_slice.len().saturating_add(len));
            let mut cur = 0i32;
            for row in 0..len {
                if list.is_null(row) {
                    out_offsets.push(cur);
                    continue;
                }
                let s = (offs[row] as usize) - base;
                let e = (offs[row + 1] as usize) - base;
                let new_len = (e - s) + 1;
                if new_len > MAX_ARRAY_ELEMENTS {
                    return Err(Error::SqlExec(format!(
                        "array element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
                    )));
                }
                if !is_append {
                    indices.push((elem_shift + row) as u32);
                }
                for i in s..e {
                    indices.push(i as u32);
                }
                if is_append {
                    indices.push((elem_shift + row) as u32);
                }
                let add = i32::try_from(new_len).map_err(|_| {
                    Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                })?;
                cur = cur.checked_add(add).ok_or_else(|| {
                    Error::SqlExec("ListArray total elements exceed i32::MAX".into())
                })?;
                out_offsets.push(cur);
            }
            let new_child = take::take(combined.as_ref(), &UInt32Array::from(indices), None)?;
            let field = Arc::new(Field::new("item", child_dt.to_arrow_type(), true));
            let out_list = ListArray::try_new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(out_offsets)),
                new_child,
                list.nulls().cloned(),
            )?;
            check_list_array_element_cap(&out_list)?;
            return Ok(ColumnarValue::Array(Arc::new(out_list)));
        }
    }

    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let av = arr_cv.value_at(i)?;
        let ev = elem_cv.value_at(i)?;
        out.push(if is_append {
            eval_array_append_scalar(av, ev)?
        } else {
            eval_array_prepend_scalar(ev, av)?
        });
    }
    Ok(ColumnarValue::Dynamic(out))
}

fn columnar_to_i64_indices(
    cv: &ColumnarValue,
    len: usize,
    skip_nulls: Option<&NullBuffer>,
    fn_name: &'static str,
) -> Result<Vec<Option<i64>>> {
    let mut out = Vec::with_capacity(len);
    match cv {
        ColumnarValue::Scalar(v) => {
            let all_skipped = skip_nulls.is_some_and(|n| n.null_count() == len);
            if all_skipped {
                out.resize(len, None);
            } else {
                let x = value_to_i64_index(v, fn_name)?;
                out.resize(len, x);
            }
        }
        ColumnarValue::Array(arr) => match arr.data_type() {
            ArrowDataType::Null => out.resize(len, None),
            ArrowDataType::Int32 => {
                let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                for i in 0..len {
                    if skip_nulls.is_some_and(|n| n.is_null(i)) || a.is_null(i) {
                        out.push(None);
                    } else {
                        out.push(Some(i64::from(a.value(i))));
                    }
                }
            }
            ArrowDataType::Int64 => {
                let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..len {
                    if skip_nulls.is_some_and(|n| n.is_null(i)) || a.is_null(i) {
                        out.push(None);
                    } else {
                        out.push(Some(a.value(i)));
                    }
                }
            }
            ArrowDataType::UInt64 => {
                let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                for i in 0..len {
                    if skip_nulls.is_some_and(|n| n.is_null(i)) || a.is_null(i) {
                        out.push(None);
                    } else {
                        let x = a.value(i);
                        out.push(Some(i64::try_from(x).map_err(|_| {
                            Error::SqlExec(format!("{fn_name} index {x} out of range for INT64"))
                        })?));
                    }
                }
            }
            _ => {
                for i in 0..len {
                    if skip_nulls.is_some_and(|n| n.is_null(i)) {
                        out.push(None);
                    } else {
                        out.push(value_to_i64_index(&cv.value_at(i)?, fn_name)?);
                    }
                }
            }
        },
        ColumnarValue::Dynamic(_) => {
            for i in 0..len {
                if skip_nulls.is_some_and(|n| n.is_null(i)) {
                    out.push(None);
                } else {
                    out.push(value_to_i64_index(&cv.value_at(i)?, fn_name)?);
                }
            }
        }
    }
    Ok(out)
}

pub(super) fn eval_array_index(
    arr_cv: ColumnarValue,
    idx_cv: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(av), ColumnarValue::Scalar(iv)) = (&arr_cv, &idx_cv) {
        return Ok(ColumnarValue::Scalar(eval_array_index_scalar(av, iv)?));
    }
    if matches!(arr_cv, ColumnarValue::Scalar(Value::Null)) {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if let ColumnarValue::Array(arr_ref) = &arr_cv
        && let Some(list) = arr_ref.as_any().downcast_ref::<ListArray>()
    {
        let indices = columnar_to_i64_indices(&idx_cv, len, list.nulls(), "array subscript")?;
        let offs = list.value_offsets();
        let mut take_idx: Vec<Option<u32>> = Vec::with_capacity(len);
        for (row, opt_i) in indices.into_iter().enumerate() {
            if list.is_null(row) {
                take_idx.push(None);
                continue;
            }
            let Some(i) = opt_i else {
                take_idx.push(None);
                continue;
            };
            let s = offs[row] as usize;
            let e = offs[row + 1] as usize;
            let row_len = e - s;
            if i < 1 || (i as usize) > row_len {
                take_idx.push(None);
            } else {
                take_idx.push(Some((s + (i - 1) as usize) as u32));
            }
        }
        let gathered = take::take(list.values().as_ref(), &UInt32Array::from(take_idx), None)?;
        return Ok(ColumnarValue::Array(gathered));
    }
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(eval_array_index_scalar(
            &arr_cv.value_at(i)?,
            &idx_cv.value_at(i)?,
        )?);
    }
    Ok(ColumnarValue::Dynamic(out))
}

pub(super) fn eval_array_slice(
    arr_cv: ColumnarValue,
    lo_cv: ColumnarValue,
    hi_cv: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(av), ColumnarValue::Scalar(lv), ColumnarValue::Scalar(hv)) =
        (&arr_cv, &lo_cv, &hi_cv)
    {
        return Ok(ColumnarValue::Scalar(eval_array_slice_scalar(av, lv, hv)?));
    }
    if matches!(arr_cv, ColumnarValue::Scalar(Value::Null)) {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if let ColumnarValue::Array(arr_ref) = &arr_cv
        && let Some(list) = arr_ref.as_any().downcast_ref::<ListArray>()
    {
        let los = columnar_to_i64_indices(&lo_cv, len, list.nulls(), "array slice")?;
        let his = columnar_to_i64_indices(&hi_cv, len, list.nulls(), "array slice")?;
        let offs = list.value_offsets();
        let mut out_offsets = Vec::with_capacity(len + 1);
        out_offsets.push(0i32);
        let mut take_idx = Vec::new();
        let mut valid = Vec::with_capacity(len);
        let mut has_nulls = false;
        let mut cur = 0i32;
        for row in 0..len {
            if list.is_null(row) || los[row].is_none() || his[row].is_none() {
                has_nulls = true;
                valid.push(false);
                out_offsets.push(cur);
                continue;
            }
            valid.push(true);
            let lo_i = los[row].unwrap();
            let hi_i = his[row].unwrap();
            let s = offs[row] as usize;
            let e = offs[row + 1] as usize;
            let row_len = e - s;
            if lo_i <= hi_i && hi_i >= 1 && row_len > 0 {
                let rel_start = (lo_i.max(1) - 1).min(row_len as i64) as usize;
                let rel_end = hi_i.min(row_len as i64) as usize;
                if rel_start < rel_end {
                    for i in (s + rel_start)..(s + rel_end) {
                        take_idx.push(i as u32);
                    }
                    cur += (rel_end - rel_start) as i32;
                }
            }
            out_offsets.push(cur);
        }
        let child = take::take(list.values().as_ref(), &UInt32Array::from(take_idx), None)?;
        let ArrowDataType::List(field) = list.data_type() else {
            unreachable!()
        };
        let nulls = has_nulls.then(|| NullBuffer::from(valid));
        let out_list = ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(ScalarBuffer::from(out_offsets)),
            child,
            nulls,
        )?;
        return Ok(ColumnarValue::Array(Arc::new(out_list)));
    }
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        out.push(eval_array_slice_scalar(
            &arr_cv.value_at(i)?,
            &lo_cv.value_at(i)?,
            &hi_cv.value_at(i)?,
        )?);
    }
    Ok(ColumnarValue::Dynamic(out))
}

fn list_row_leaf_cardinality(list: &ListArray, row: usize) -> i64 {
    if list.is_null(row) {
        return 0;
    }
    let offs = list.value_offsets();
    let start = offs[row] as usize;
    let end = offs[row + 1] as usize;
    if let Some(child) = list.values().as_any().downcast_ref::<ListArray>() {
        let mut total = 0i64;
        for i in start..end {
            total = total.saturating_add(list_row_leaf_cardinality(child, i));
        }
        total
    } else {
        (end - start) as i64
    }
}

pub(super) fn eval_cardinality(arr_cv: ColumnarValue, len: usize) -> Result<ColumnarValue> {
    if let ColumnarValue::Scalar(v) = &arr_cv {
        return Ok(ColumnarValue::Scalar(eval_cardinality_scalar(v)?));
    }
    if let ColumnarValue::Array(arr_ref) = &arr_cv {
        if matches!(arr_ref.data_type(), ArrowDataType::Null) {
            return Ok(ColumnarValue::Array(new_null_array(
                &ArrowDataType::Int64,
                len,
            )));
        }
        if let Some(list) = arr_ref.as_any().downcast_ref::<ListArray>() {
            let is_nested = matches!(list.values().data_type(), ArrowDataType::List(_));
            let offs = list.value_offsets();
            let mut vals = Vec::with_capacity(len);
            if !is_nested {
                for row in 0..len {
                    vals.push(if list.is_null(row) {
                        0i64
                    } else {
                        i64::from(offs[row + 1] - offs[row])
                    });
                }
            } else {
                for row in 0..len {
                    vals.push(if list.is_null(row) {
                        0i64
                    } else {
                        list_row_leaf_cardinality(list, row)
                    });
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(Int64Array::new(
                ScalarBuffer::from(vals),
                list.nulls().cloned(),
            ))));
        }
    }
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        match eval_cardinality_scalar(&arr_cv.value_at(i)?)? {
            Value::Null => out.push(None),
            Value::Int64(n) => out.push(Some(n)),
            _ => unreachable!(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
}

fn list_row_dim_length(list: &ListArray, row: usize, dim: i64) -> Option<i64> {
    if list.is_null(row) {
        return None;
    }
    let offs = list.value_offsets();
    let start = offs[row] as usize;
    let end = offs[row + 1] as usize;
    if start == end {
        return None;
    }
    if dim == 1 {
        return Some((end - start) as i64);
    }
    let child = list.values().as_any().downcast_ref::<ListArray>()?;
    for i in start..end {
        if !child.is_null(i) {
            return list_row_dim_length(child, i, dim - 1);
        }
    }
    None
}

pub(super) fn eval_array_length(
    arr_cv: ColumnarValue,
    dim_cv: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(av), ColumnarValue::Scalar(dv)) = (&arr_cv, &dim_cv) {
        return Ok(ColumnarValue::Scalar(eval_array_length_scalar(av, dv)?));
    }
    if let ColumnarValue::Array(arr_ref) = &arr_cv
        && let Some(list) = arr_ref.as_any().downcast_ref::<ListArray>()
    {
        let dims = columnar_to_i64_indices(&dim_cv, len, list.nulls(), "ARRAY_LENGTH")?;
        let mut out = Vec::with_capacity(len);
        for (row, opt_d) in dims.into_iter().enumerate() {
            if list.is_null(row) {
                out.push(None);
                continue;
            }
            let Some(d) = opt_d else {
                out.push(None);
                continue;
            };
            if d < 1 {
                out.push(None);
            } else {
                out.push(list_row_dim_length(list, row, d));
            }
        }
        return Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))));
    }
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        match eval_array_length_scalar(&arr_cv.value_at(i)?, &dim_cv.value_at(i)?)? {
            Value::Null => out.push(None),
            Value::Int64(n) => out.push(Some(n)),
            _ => unreachable!(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
}

pub(super) fn eval_array_position(
    arr_cv: ColumnarValue,
    elem_cv: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(av), ColumnarValue::Scalar(ev)) = (&arr_cv, &elem_cv) {
        return Ok(ColumnarValue::Scalar(eval_array_position_scalar(av, ev)?));
    }
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        match eval_array_position_scalar(&arr_cv.value_at(i)?, &elem_cv.value_at(i)?)? {
            Value::Null => out.push(None),
            Value::Int64(n) => out.push(Some(n)),
            _ => unreachable!(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
}

pub(super) fn eval_array_contains(
    arr_cv: ColumnarValue,
    elem_cv: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(av), ColumnarValue::Scalar(ev)) = (&arr_cv, &elem_cv) {
        return Ok(ColumnarValue::Scalar(eval_array_contains_scalar(av, ev)?));
    }
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        match eval_array_contains_scalar(&arr_cv.value_at(i)?, &elem_cv.value_at(i)?)? {
            Value::Null => out.push(None),
            Value::Bool(b) => out.push(Some(b)),
            _ => unreachable!(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
}

pub(super) fn eval_array_contains_all(
    a_cv: ColumnarValue,
    b_cv: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(av), ColumnarValue::Scalar(bv)) = (&a_cv, &b_cv) {
        return Ok(ColumnarValue::Scalar(eval_array_contains_all_scalar(
            av, bv,
        )?));
    }
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        match eval_array_contains_all_scalar(&a_cv.value_at(i)?, &b_cv.value_at(i)?)? {
            Value::Null => out.push(None),
            Value::Bool(b) => out.push(Some(b)),
            _ => unreachable!(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
}

pub(super) fn eval_array_overlap(
    a_cv: ColumnarValue,
    b_cv: ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(av), ColumnarValue::Scalar(bv)) = (&a_cv, &b_cv) {
        return Ok(ColumnarValue::Scalar(eval_array_overlap_scalar(av, bv)?));
    }
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        match eval_array_overlap_scalar(&a_cv.value_at(i)?, &b_cv.value_at(i)?)? {
            Value::Null => out.push(None),
            Value::Bool(b) => out.push(Some(b)),
            _ => unreachable!(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
}

/// Vectorized `e op ANY (a)` / `e op ALL (a)` directly over Arrow `ListArray` offsets!
pub(super) fn eval_array_quantified(
    lhs_cv: ColumnarValue,
    op: BinaryOp,
    arr_cv: ColumnarValue,
    is_all: bool,
    len: usize,
) -> Result<ColumnarValue> {
    if let (ColumnarValue::Scalar(lv), ColumnarValue::Scalar(av)) = (&lhs_cv, &arr_cv) {
        return Ok(ColumnarValue::Scalar(eval_array_quantified_scalar(
            lv, op, av, is_all,
        )?));
    }
    if matches!(arr_cv, ColumnarValue::Scalar(Value::Null)) {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }

    // Fast path: `arr_cv` is a 1-D `ListArray` whose leaf scalar type matches `lhs_cv`.
    if let ColumnarValue::Array(arr_ref) = &arr_cv
        && let Some(list) = arr_ref.as_any().downcast_ref::<ListArray>()
        && let Some(DataType::List { elem, depth }) = DataType::from_arrow_type(list.data_type())
        && depth.get() == 1
        && let Some(res) = eval_quantified_1d_fast(&lhs_cv, list, elem, op, is_all, len)
    {
        return Ok(ColumnarValue::Array(Arc::new(res)));
    }

    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        match eval_array_quantified_scalar(&lhs_cv.value_at(i)?, op, &arr_cv.value_at(i)?, is_all)?
        {
            Value::Null => out.push(None),
            Value::Bool(b) => out.push(Some(b)),
            _ => unreachable!(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
}

fn eval_quantified_1d_fast(
    lhs_cv: &ColumnarValue,
    list: &ListArray,
    elem: ScalarType,
    op: BinaryOp,
    is_all: bool,
    len: usize,
) -> Option<BooleanArray> {
    let offs = list.value_offsets();
    let child = list.values().as_ref();

    macro_rules! scan_prim {
        ($arr_ty:ty, $val_pat:pat => $val_bind:expr, $cmp:expr) => {{
            let child_arr = child.as_any().downcast_ref::<$arr_ty>()?;
            let cvals = child_arr.values();
            let (lhs_arr_opt, lhs_scalar_opt) = match lhs_cv {
                ColumnarValue::Array(a) => (a.as_any().downcast_ref::<$arr_ty>(), None),
                ColumnarValue::Scalar(Value::Null) => (None, Some(None)),
                ColumnarValue::Scalar($val_pat) => (None, Some(Some($val_bind))),
                _ => return None,
            };
            if lhs_arr_opt.is_none() && lhs_scalar_opt.is_none() {
                return None;
            }
            let mut out = Vec::with_capacity(len);
            for row in 0..len {
                if list.is_null(row) {
                    out.push(None);
                    continue;
                }
                let s = offs[row] as usize;
                let e = offs[row + 1] as usize;
                if s == e {
                    out.push(Some(is_all));
                    continue;
                }
                let lhs_val = if let Some(la) = lhs_arr_opt {
                    if la.is_null(row) {
                        out.push(None);
                        continue;
                    }
                    la.value(row)
                } else {
                    match lhs_scalar_opt.unwrap() {
                        Some(v) => v,
                        None => {
                            out.push(None);
                            continue;
                        }
                    }
                };
                let mut saw_null = false;
                let mut decided = None;
                if child_arr.null_count() == 0 {
                    for &cv in &cvals[s..e] {
                        let m = cmp_op_matches(($cmp)(lhs_val, cv), op);
                        if !is_all && m {
                            decided = Some(true);
                            break;
                        }
                        if is_all && !m {
                            decided = Some(false);
                            break;
                        }
                    }
                } else {
                    for i in s..e {
                        if child_arr.is_null(i) {
                            saw_null = true;
                        } else {
                            let m = cmp_op_matches(($cmp)(lhs_val, cvals[i]), op);
                            if !is_all && m {
                                decided = Some(true);
                                break;
                            }
                            if is_all && !m {
                                decided = Some(false);
                                break;
                            }
                        }
                    }
                }
                out.push(match decided {
                    Some(b) => Some(b),
                    None if saw_null => None,
                    None => Some(is_all),
                });
            }
            Some(BooleanArray::from(out))
        }};
    }

    match elem {
        ScalarType::Int32 => {
            scan_prim!(Int32Array, Value::Int32(x) => *x, |a: i32, b: i32| a.cmp(&b))
        }
        ScalarType::Int64 => {
            scan_prim!(Int64Array, Value::Int64(x) => *x, |a: i64, b: i64| a.cmp(&b))
        }
        ScalarType::UInt64 => {
            scan_prim!(UInt64Array, Value::UInt64(x) => *x, |a: u64, b: u64| a.cmp(&b))
        }
        ScalarType::Timestamp => {
            scan_prim!(TimestampMicrosecondArray, Value::Timestamp(x) => *x, |a: i64, b: i64| a.cmp(&b))
        }
        ScalarType::Float32 => {
            scan_prim!(Float32Array, Value::Float32(x) => *x, |a: f32, b: f32| a.total_cmp(&b))
        }
        ScalarType::Float64 => {
            scan_prim!(Float64Array, Value::Float64(x) => *x, |a: f64, b: f64| a.total_cmp(&b))
        }
        ScalarType::VarChar => {
            let child_arr = child.as_any().downcast_ref::<StringViewArray>()?;
            let (lhs_arr_opt, lhs_scalar_opt) = match lhs_cv {
                ColumnarValue::Array(a) => (a.as_any().downcast_ref::<StringViewArray>(), None),
                ColumnarValue::Scalar(Value::Null) => (None, Some(None)),
                ColumnarValue::Scalar(Value::VarChar(s)) => (None, Some(Some(s.as_str()))),
                _ => return None,
            };
            if lhs_arr_opt.is_none() && lhs_scalar_opt.is_none() {
                return None;
            }
            let mut out = Vec::with_capacity(len);
            for row in 0..len {
                if list.is_null(row) {
                    out.push(None);
                    continue;
                }
                let s = offs[row] as usize;
                let e = offs[row + 1] as usize;
                if s == e {
                    out.push(Some(is_all));
                    continue;
                }
                let lhs_str = if let Some(la) = lhs_arr_opt {
                    if la.is_null(row) {
                        out.push(None);
                        continue;
                    }
                    la.value(row)
                } else {
                    match lhs_scalar_opt.unwrap() {
                        Some(v) => v,
                        None => {
                            out.push(None);
                            continue;
                        }
                    }
                };
                let mut saw_null = false;
                let mut decided = None;
                for i in s..e {
                    if child_arr.is_null(i) {
                        saw_null = true;
                    } else {
                        let m = cmp_op_matches(lhs_str.cmp(child_arr.value(i)), op);
                        if !is_all && m {
                            decided = Some(true);
                            break;
                        }
                        if is_all && !m {
                            decided = Some(false);
                            break;
                        }
                    }
                }
                out.push(match decided {
                    Some(b) => Some(b),
                    None if saw_null => None,
                    None => Some(is_all),
                });
            }
            Some(BooleanArray::from(out))
        }
        _ => None,
    }
}

/// `array_distinct` / `array_sort` over the child array of a `ListArray`.
pub(super) fn eval_array_sort_distinct(
    a: ColumnarValue,
    distinct: bool,
    len: usize,
) -> Result<ColumnarValue> {
    let scalar = |v: Value| {
        if distinct {
            eval_array_distinct_scalar(v)
        } else {
            eval_array_sort_scalar(v)
        }
    };
    let arr = match &a {
        ColumnarValue::Scalar(v) => return Ok(ColumnarValue::Scalar(scalar(v.clone())?)),
        ColumnarValue::Array(arr) => arr,
        ColumnarValue::Dynamic(_) => {
            let out = (0..len).map(|i| scalar(a.value_at(i)?));
            return Ok(ColumnarValue::Dynamic(out.collect::<Result<_>>()?));
        }
    };
    let Some(list) = arr.as_any().downcast_ref::<ListArray>() else {
        // Not an array: report the same type error as the scalar path.
        for i in 0..len {
            scalar(a.value_at(i)?)?;
        }
        return Ok(ColumnarValue::Scalar(Value::Null));
    };
    let child = list.values();
    // Ascending with NULL last, floats in IEEE total order: the SQL order.
    let options = arrow_schema::SortOptions {
        descending: false,
        nulls_first: false,
    };
    let cmp = arrow_ord::ord::make_comparator(child.as_ref(), child.as_ref(), options)?;
    let offsets = list.value_offsets();
    let mut picked: Vec<u32> = Vec::with_capacity(child.len());
    let mut new_offsets = Vec::with_capacity(len + 1);
    new_offsets.push(0i32);
    let mut order: Vec<u32> = Vec::new();
    for row in 0..len {
        if !list.is_null(row) {
            order.clear();
            order.extend(offsets[row] as u32..offsets[row + 1] as u32);
            // Equal elements stay in position order, so the first of a run occurs first.
            order.sort_by(|&x, &y| cmp(x as usize, y as usize));
            if distinct {
                order.dedup_by(|next, kept| cmp(*next as usize, *kept as usize).is_eq());
                order.sort_unstable();
            }
            picked.extend_from_slice(&order);
        }
        new_offsets.push(picked.len() as i32);
    }
    let child = take::take(child.as_ref(), &UInt32Array::from(picked), None)?;
    let field = Arc::new(Field::new("item", child.data_type().clone(), true));
    Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(new_offsets)),
        child,
        list.nulls().cloned(),
    )?)))
}
