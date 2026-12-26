//! Conditions `column = constant` that every row of a table passes before a circuit reads it. A
//! commit whose rows all have other values there cannot change the circuit, so it need not run.
//!
//! A condition is only used if it is certain that the filter would discard the row, without an
//! error. Everything else has no key, and the circuit runs.

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType, UInt64Type};
use arrow_array::{Array, ArrayRef, ArrowPrimitiveType};

use super::*;
use crate::sql::expr::{BinaryOp, UnaryOp};
use crate::sql::ir::ColInfo;
use crate::sql::opt::rewrite::is_infallible_pred;

/// `column = value`, where `column` is the position in the table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanKey {
    pub column: usize,
    pub data_type: DataType,
    pub value: KeyValue,
}

/// A value that is equal to another one exactly if SQL says so for two values of the types that
/// [`KeyValue::of`] accepts.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum KeyValue {
    /// Integers of any type, timestamps and Booleans.
    Fixed(i128),
    /// Strings and `BYTEA`.
    Bytes(Box<[u8]>),
}

impl KeyValue {
    /// `value`, compared with a column of `data_type`. `None` where equality is not that of the
    /// value alone, as for floats, and for `NULL`.
    fn of(data_type: DataType, value: &Value) -> Option<Self> {
        Some(match (data_type, value) {
            // All are compared by their exact value.
            (DataType::Int32 | DataType::Int64 | DataType::UInt64, value) => match value {
                Value::Int32(v) => Self::Fixed(i128::from(*v)),
                Value::Int64(v) => Self::Fixed(i128::from(*v)),
                Value::UInt64(v) => Self::Fixed(i128::from(*v)),
                _ => return None,
            },
            (DataType::Timestamp, Value::Timestamp(v)) => Self::Fixed(i128::from(*v)),
            (DataType::Bool, Value::Bool(v)) => Self::Fixed(i128::from(*v)),
            (DataType::VarChar, Value::VarChar(v)) => Self::Bytes(v.as_bytes().into()),
            (DataType::VarBytes, Value::VarBytes(v)) => Self::Bytes(v.as_slice().into()),
            _ => return None,
        })
    }
}

/// The value of one row, like [`KeyValue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyRef<'a> {
    Fixed(i128),
    Bytes(&'a [u8]),
}

/// Call `f` with each value of a column that differs from the one before, until it returns
/// `false`. `NULL` equals nothing and is left out. Returns `Ok(false)` if `array` is not what a
/// column of `data_type` looks like, and then nothing is known about its values.
pub fn for_each_key(
    array: &ArrayRef,
    data_type: DataType,
    mut f: impl FnMut(KeyRef<'_>) -> bool,
) -> Result<bool> {
    fn fixed<T: ArrowPrimitiveType>(
        array: &ArrayRef,
        f: &mut impl FnMut(KeyRef<'_>) -> bool,
    ) -> Result<()>
    where
        i128: From<T::Native>,
    {
        each(array.as_primitive::<T>().iter(), |v| {
            f(KeyRef::Fixed(v.into()))
        })
    }
    /// Bulk changes are often sorted, or have the same value in all rows.
    fn each<T: PartialEq + Copy>(
        values: impl Iterator<Item = Option<T>>,
        mut f: impl FnMut(T) -> bool,
    ) -> Result<()> {
        let mut last = None;
        for (i, value) in values.enumerate() {
            if i % 4096 == 0 {
                crate::exec::stop::check()?;
            }
            if value.is_some() && value != last {
                last = value;
                if !value.is_none_or(&mut f) {
                    break;
                }
            }
        }
        Ok(())
    }

    if *array.data_type() != data_type.to_arrow_type() {
        return Ok(false);
    }
    match data_type {
        DataType::Int32 => fixed::<Int32Type>(array, &mut f)?,
        DataType::Int64 => fixed::<Int64Type>(array, &mut f)?,
        DataType::UInt64 => fixed::<UInt64Type>(array, &mut f)?,
        DataType::Timestamp => fixed::<TimestampMicrosecondType>(array, &mut f)?,
        DataType::Bool => each(array.as_boolean().iter(), |v| f(KeyRef::Fixed(v.into())))?,
        DataType::VarChar => each(array.as_string_view().iter(), |v| {
            f(KeyRef::Bytes(v.as_bytes()))
        })?,
        DataType::VarBytes => each(array.as_binary_view().iter(), |v| f(KeyRef::Bytes(v)))?,
        DataType::Float32 | DataType::Float64 | DataType::List { .. } => return Ok(false),
    }
    Ok(true)
}

/// The keys of a scan with these filters. Each of them alone is enough to know that the scan
/// discards a row.
///
/// `filters` are evaluated in order, and a row that one of them discards does not reach the next.
/// Behind one that can fail there are no keys: it has to see the rows, so that it fails for them.
pub(super) fn keys_of_scan(
    filters: &[MirExpr],
    scan_cols: &[(TableColRef, ColId)],
    schema: &TableSchema,
    cols: &[ColInfo],
) -> Vec<ScanKey> {
    let mut keys = Vec::new();
    for filter in filters {
        if !is_infallible_pred(filter, cols) {
            break;
        }
        collect_keys(filter, scan_cols, schema, &mut keys);
    }
    keys
}

fn collect_keys(
    filter: &MirExpr,
    scan_cols: &[(TableColRef, ColId)],
    schema: &TableSchema,
    keys: &mut Vec<ScanKey>,
) {
    let MirExpr::Binary { left, op, right } = filter else {
        return;
    };
    if *op == BinaryOp::And {
        crate::stack::guarded(|| {
            collect_keys(left, scan_cols, schema, keys);
            collect_keys(right, scan_cols, schema, keys);
        });
        return;
    }
    if *op != BinaryOp::Eq {
        return;
    }
    let (col, value) = match (&**left, &**right) {
        (MirExpr::Col(col), other) | (other, MirExpr::Col(col)) => (col, constant(other)),
        _ => return,
    };
    let column = scan_cols.iter().find_map(|(source, id)| match source {
        TableColRef::User(column) if id == col => Some(*column),
        _ => None,
    });
    let Some((value, column)) = value.zip(column) else {
        return;
    };
    let Some(data_type) = schema.columns.get(column).map(|c| c.data_type) else {
        return;
    };
    if let Some(value) = KeyValue::of(data_type, &value) {
        keys.push(ScanKey {
            column,
            data_type,
            value,
        });
    }
}

fn constant(expr: &MirExpr) -> Option<Value> {
    match expr {
        MirExpr::Literal(value) => Some(value.clone()),
        // The parser has no negative literals.
        MirExpr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match &**expr {
            MirExpr::Literal(Value::Int32(v)) => v.checked_neg().map(Value::Int32),
            MirExpr::Literal(Value::Int64(v)) => v.checked_neg().map(Value::Int64),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::*;
    use crate::sql::expr::sql_compare;

    fn text(s: &str) -> Value {
        Value::VarChar(s.into())
    }

    /// Two values have the same key exactly if a filter says that they are equal.
    #[test]
    fn keys_are_equal_where_the_filter_says_so() {
        use DataType as T;
        let long = "a string that a view array does not store inline";
        let ints = [0, 1, -1, 5, i64::from(i32::MIN), i64::from(i32::MAX)];
        let mut int32: Vec<Value> = ints.iter().map(|v| Value::Int32(*v as i32)).collect();
        let mut int64: Vec<Value> = ints.iter().map(|v| Value::Int64(*v)).collect();
        int64.extend([i64::MIN, i64::MAX].map(Value::Int64));
        let mut uint64: Vec<Value> = [0, 1, 5, i64::MAX as u64, 1 << 63, u64::MAX]
            .map(Value::UInt64)
            .into();
        let mut columns = vec![
            (
                T::Timestamp,
                vec![Value::Timestamp(0), Value::Timestamp(-1), Value::Null],
            ),
            (
                T::Bool,
                vec![Value::Bool(true), Value::Bool(false), Value::Null],
            ),
            (
                T::VarChar,
                vec![
                    text(""),
                    text("a"),
                    text("A"),
                    text("a "),
                    text(long),
                    Value::Null,
                ],
            ),
            (
                T::VarBytes,
                [&b""[..], b"a", b"\0", b"\0\0", long.as_bytes()]
                    .map(|v| Value::VarBytes(v.into()))
                    .into(),
            ),
            (
                T::Float64,
                [0.0, -0.0, 1.0, f64::NAN].map(Value::Float64).into(),
            ),
            (T::Float32, vec![Value::Float32(1.0), Value::Null]),
        ];
        for values in [&mut int32, &mut int64, &mut uint64] {
            values.push(Value::Null);
        }
        columns.extend([(T::Int32, int32), (T::Int64, int64), (T::UInt64, uint64)]);

        let constants: Vec<Value> = columns.iter().flat_map(|(_, v)| v.clone()).collect();
        let mut used = 0;
        for (data_type, values) in &columns {
            for constant in &constants {
                let Some(key) = KeyValue::of(*data_type, constant) else {
                    continue;
                };
                used += 1;
                for value in values {
                    let array = value_to_array(value, *data_type, 3).unwrap();
                    let mut found = Vec::new();
                    let known = for_each_key(&array, *data_type, |seen| {
                        found.push(match (&key, seen) {
                            (KeyValue::Fixed(a), KeyRef::Fixed(b)) => *a == b,
                            (KeyValue::Bytes(a), KeyRef::Bytes(b)) => **a == *b,
                            _ => panic!("{key:?} for {seen:?}"),
                        });
                        true
                    });
                    assert!(known.unwrap());
                    let equal = sql_compare(value, constant).unwrap() == Some(Ordering::Equal);
                    assert_eq!(found.contains(&true), equal, "{value:?} = {constant:?}");
                    // Repeated values are only looked at once, and `NULL` never.
                    assert_eq!(found.len(), usize::from(*value != Value::Null));
                }
            }
        }
        // All integers with all integers, and each of the other four types with itself.
        assert_eq!(used, 3 * (6 + 8 + 6) + 2 + 2 + 5 + 5);
        for data_type in [T::Float32, T::Float64] {
            assert_eq!(KeyValue::of(data_type, &Value::Float64(1.0)), None);
            assert_eq!(KeyValue::of(data_type, &Value::Int64(1)), None);
        }
    }

    #[test]
    fn a_column_of_another_type_is_unknown() {
        let array = value_to_array(&Value::Int64(1), DataType::Int64, 2).unwrap();
        let known = for_each_key(&array, DataType::Int32, |_| panic!("looked at a value"));
        assert!(!known.unwrap());
    }

    #[test]
    fn every_value_between_others_is_found() {
        let values = [
            Some(1),
            None,
            Some(1),
            Some(2),
            Some(2),
            Some(1),
            None,
            Some(3),
        ];
        let array: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        let mut found = Vec::new();
        for_each_key(&array, DataType::Int64, |v| {
            let KeyRef::Fixed(v) = v else { panic!("{v:?}") };
            found.push(v);
            found.len() < 3
        })
        .unwrap();
        assert_eq!(found, [1, 2, 1]);
    }
}
