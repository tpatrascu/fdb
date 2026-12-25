//! Vectorized FN-4 integer bitwise operators (`&`, `|`, `#`, `~`, `<<`, `>>`) and
//! `bit_count`.
//!
//! `&`, `|`, `#` and `~` use the Arrow bitwise kernels. Shifts use a custom checked loop
//! (justification): Arrow's shift kernels wrap the shift amount, while SQL must reject
//! amounts outside `[0, bit width)` exactly like the scalar evaluator
//! ([`eval_bitwise_scalar`]). Differential tests cover both evaluators.

use std::ops::{Shl, Shr};

use arrow_arith::bitwise::{bitwise_and, bitwise_not, bitwise_or, bitwise_xor};
use arrow_array::types::ArrowPrimitiveType;

use super::scalar::replace_null_buffer;
use super::*;
use crate::sql::expr::{checked_shift_amount, eval_bit_count_scalar, eval_bitwise_scalar};

fn bitwise_error(op: BinaryOp, ta: DataType, tb: DataType) -> Error {
    Error::SqlExec(format!(
        "operator {} unsupported for {} and {}",
        op.symbol(),
        ta.name(),
        tb.name()
    ))
}

/// Materialize one operand as an array of `len` rows of type `dt`, with checked conversion.
fn operand_array(val: ColumnarValue, dt: DataType, len: usize) -> Result<ArrayRef> {
    match val {
        ColumnarValue::Array(arr) => cast_array(arr.as_ref(), dt),
        ColumnarValue::Scalar(v) => value_to_array(&v, dt, len),
        ColumnarValue::Dynamic(_) => unreachable!("dynamic operands use the scalar path"),
    }
}

pub(super) fn eval_binary_bitwise(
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
        return Ok(ColumnarValue::Scalar(eval_bitwise_scalar(a, op, b)?));
    }
    if matches!(lhs, ColumnarValue::Dynamic(_)) || matches!(rhs, ColumnarValue::Dynamic(_)) {
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            out.push(eval_bitwise_scalar(
                &lhs.value_at(i)?,
                op,
                &rhs.value_at(i)?,
            )?);
        }
        return Ok(ColumnarValue::Dynamic(out));
    }
    let (Some(ta), Some(tb)) = (lhs.data_type(), rhs.data_type()) else {
        return Ok(ColumnarValue::Scalar(Value::Null));
    };
    let common = bitwise_result_type(op, ta, tb);
    // Like the scalar evaluator, a lane with a NULL operand is NULL before any type check or
    // checked conversion, so conversions below only see lanes where both operands are valid.
    let pair_nulls = match (&lhs, &rhs) {
        (ColumnarValue::Array(a), ColumnarValue::Array(b)) => {
            NullBuffer::union(a.logical_nulls().as_ref(), b.logical_nulls().as_ref())
        }
        (ColumnarValue::Array(a), _) | (_, ColumnarValue::Array(a)) => a.logical_nulls(),
        _ => unreachable!("scalar pairs are evaluated above"),
    };
    if pair_nulls.as_ref().is_some_and(|n| n.null_count() == len) {
        return Ok(match common {
            Some(dt) => ColumnarValue::Array(new_null_array(&dt.to_arrow_type(), len)),
            None => ColumnarValue::Scalar(Value::Null),
        });
    }
    let common = common.ok_or_else(|| bitwise_error(op, ta, tb))?;
    let masked = |val: ColumnarValue| match val {
        ColumnarValue::Array(arr) if pair_nulls.is_some() => {
            ColumnarValue::Array(replace_null_buffer(arr.as_ref(), pair_nulls.clone()))
        }
        other => other,
    };
    let (lhs, rhs) = (masked(lhs), masked(rhs));
    if matches!(op, BinaryOp::ShiftLeft | BinaryOp::ShiftRight) {
        let left = operand_array(lhs, common, len)?;
        let right = operand_array(rhs, tb, len)?;
        let out = match common {
            DataType::Int32 => shift_by::<Int32Type>(left.as_primitive(), &right, op)?,
            DataType::Int64 => shift_by::<Int64Type>(left.as_primitive(), &right, op)?,
            DataType::UInt64 => shift_by::<UInt64Type>(left.as_primitive(), &right, op)?,
            _ => unreachable!(),
        };
        return Ok(ColumnarValue::Array(out));
    }
    let left = operand_array(lhs, common, len)?;
    let right = operand_array(rhs, common, len)?;
    let out = match common {
        DataType::Int32 => and_or_xor::<Int32Type>(&left, op, &right),
        DataType::Int64 => and_or_xor::<Int64Type>(&left, op, &right),
        DataType::UInt64 => and_or_xor::<UInt64Type>(&left, op, &right),
        _ => unreachable!(),
    }
    .map_err(Error::Arrow)?;
    Ok(ColumnarValue::Array(out))
}

fn and_or_xor<T>(
    left: &ArrayRef,
    op: BinaryOp,
    right: &ArrayRef,
) -> std::result::Result<ArrayRef, ArrowError>
where
    T: arrow_array::ArrowNumericType,
    T::Native: std::ops::BitAnd<Output = T::Native>
        + std::ops::BitOr<Output = T::Native>
        + std::ops::BitXor<Output = T::Native>,
{
    let (a, b) = (left.as_primitive::<T>(), right.as_primitive::<T>());
    Ok(Arc::new(match op {
        BinaryOp::BitwiseAnd => bitwise_and(a, b)?,
        BinaryOp::BitwiseOr => bitwise_or(a, b)?,
        BinaryOp::BitwiseXor => bitwise_xor(a, b)?,
        _ => unreachable!(),
    }))
}

/// Shift each value of `left` by the matching amount of `right` (any integer type).
fn shift_by<L>(left: &PrimitiveArray<L>, right: &ArrayRef, op: BinaryOp) -> Result<ArrayRef>
where
    L: ArrowPrimitiveType,
    L::Native: Shl<u32, Output = L::Native> + Shr<u32, Output = L::Native>,
{
    match right.data_type() {
        ArrowDataType::Int32 => shift_typed(left, right.as_primitive::<Int32Type>(), op),
        ArrowDataType::Int64 => shift_typed(left, right.as_primitive::<Int64Type>(), op),
        ArrowDataType::UInt64 => shift_typed(left, right.as_primitive::<UInt64Type>(), op),
        other => Err(Error::SqlExec(format!(
            "shift amount must be an integer, found {}",
            arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name)
        ))),
    }
}

fn shift_typed<L, R>(
    left: &PrimitiveArray<L>,
    right: &PrimitiveArray<R>,
    op: BinaryOp,
) -> Result<ArrayRef>
where
    L: ArrowPrimitiveType,
    R: ArrowPrimitiveType,
    L::Native: Shl<u32, Output = L::Native> + Shr<u32, Output = L::Native>,
    R::Native: Into<i128>,
{
    let bits = (std::mem::size_of::<L::Native>() * 8) as u32;
    let left_shift = op == BinaryOp::ShiftLeft;
    let nulls = NullBuffer::union(left.nulls(), right.nulls());
    let mut out = Vec::with_capacity(left.len());
    for i in 0..left.len() {
        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            out.push(L::Native::default());
            continue;
        }
        let x = left.value(i);
        let n = checked_shift_amount(right.value(i).into(), bits)?;
        out.push(if left_shift { x << n } else { x >> n });
    }
    Ok(Arc::new(PrimitiveArray::<L>::new(
        ScalarBuffer::from(out),
        nulls,
    )))
}

pub(super) fn eval_bitwise_not_array(arr: ArrayRef) -> Result<ColumnarValue> {
    let out: ArrayRef = match arr.data_type() {
        ArrowDataType::Int32 => Arc::new(bitwise_not(arr.as_primitive::<Int32Type>())?),
        ArrowDataType::Int64 => Arc::new(bitwise_not(arr.as_primitive::<Int64Type>())?),
        ArrowDataType::UInt64 => Arc::new(bitwise_not(arr.as_primitive::<UInt64Type>())?),
        _ if arr.null_count() == arr.len() => return Ok(ColumnarValue::Scalar(Value::Null)),
        other => {
            let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
            return Err(Error::SqlExec(format!(
                "unary operator BitwiseNot unsupported for {name}"
            )));
        }
    };
    Ok(ColumnarValue::Array(out))
}

pub(super) fn eval_bit_count(val: ColumnarValue) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(eval_bit_count_scalar(&v)?)),
        ColumnarValue::Dynamic(vals) => Ok(ColumnarValue::Dynamic(
            vals.iter()
                .map(eval_bit_count_scalar)
                .collect::<Result<_>>()?,
        )),
        ColumnarValue::Array(arr) => {
            let out: Int64Array = match arr.data_type() {
                ArrowDataType::Int32 => arr
                    .as_primitive::<Int32Type>()
                    .unary(|x| i64::from(x.count_ones())),
                ArrowDataType::Int64 => arr
                    .as_primitive::<Int64Type>()
                    .unary(|x| i64::from(x.count_ones())),
                ArrowDataType::UInt64 => arr
                    .as_primitive::<UInt64Type>()
                    .unary(|x| i64::from(x.count_ones())),
                _ if arr.null_count() == arr.len() => {
                    return Ok(ColumnarValue::Array(new_null_array(
                        &ArrowDataType::Int64,
                        arr.len(),
                    )));
                }
                other => {
                    let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                    return Err(Error::SqlExec(format!("BIT_COUNT unsupported for {name}")));
                }
            };
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }
}
