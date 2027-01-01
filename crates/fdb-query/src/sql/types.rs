//! SQL type mapping, literal/runtime coercions, ISO-8601 timestamp helpers,
//! and batch-level Arrow `RecordBatch` extraction.

use std::cmp::Ordering;

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    ListArray, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use sqlparser::ast;

use crate::error::{Error, Result};
use crate::types::{DataType, MAX_ARRAY_ELEMENTS, ScalarType, Value, validate_list_element_count};

use super::expr::{BinaryOp, UnaryOp};

pub(crate) fn infer_unary_type(
    op: UnaryOp,
    operand: impl FnOnce() -> Option<DataType>,
) -> Option<DataType> {
    match op {
        UnaryOp::Not => Some(DataType::Bool),
        UnaryOp::Pos | UnaryOp::BitwiseNot => operand(),
        UnaryOp::Neg => operand().map(|dt| {
            if dt == DataType::UInt64 {
                DataType::Int64
            } else {
                dt
            }
        }),
    }
}

pub(crate) fn infer_binary_type(
    op: BinaryOp,
    operands: impl FnOnce() -> (Option<DataType>, Option<DataType>),
) -> Option<DataType> {
    match op {
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
            match operands() {
                (Some(a), Some(b)) => promote_numeric_type(a, b),
                (a, b) => a.or(b),
            }
        }
        BinaryOp::TsAdd | BinaryOp::TsSub => Some(DataType::Timestamp),
        BinaryOp::TsDiff => Some(DataType::Int64),
        BinaryOp::Concat => Some(DataType::VarChar),
        BinaryOp::BitwiseAnd | BinaryOp::BitwiseOr | BinaryOp::BitwiseXor => match operands() {
            (Some(a), Some(b)) => bitwise_result_type(op, a, b),
            (a, b) => a.or(b),
        },
        BinaryOp::ShiftLeft | BinaryOp::ShiftRight => match operands() {
            (Some(a), Some(b)) => bitwise_result_type(op, a, b),
            (a, _) => a,
        },
        BinaryOp::Eq
        | BinaryOp::Ne
        | BinaryOp::Lt
        | BinaryOp::Le
        | BinaryOp::Gt
        | BinaryOp::Ge
        | BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom
        | BinaryOp::And
        | BinaryOp::Or => Some(DataType::Bool),
    }
}

/// Binder-level expression type that keeps fixed-duration identity distinct from plain `BIGINT`
/// until lowering to execution (`DataType::Int64` microseconds).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExprType {
    Value(DataType),
    Duration,
}

impl ExprType {
    #[inline]
    pub(crate) fn data_type(self) -> DataType {
        match self {
            Self::Value(dt) => dt,
            Self::Duration => DataType::Int64,
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Value(dt) => dt.name(),
            Self::Duration => "INTERVAL",
        }
    }
}

pub(crate) fn unify_expr_types(
    types: impl IntoIterator<Item = Option<ExprType>>,
) -> Option<ExprType> {
    let mut arms = types.into_iter().flatten();
    let first = arms.next()?;
    arms.try_fold(first, |a, b| match (a, b) {
        (ExprType::Duration, ExprType::Duration) => Some(ExprType::Duration),
        (ExprType::Duration, ExprType::Value(dt)) | (ExprType::Value(dt), ExprType::Duration) => {
            lossless_common_type(DataType::Int64, dt).map(ExprType::Value)
        }
        (ExprType::Value(a), ExprType::Value(b)) => lossless_common_type(a, b).map(ExprType::Value),
    })
}

/// Determine if two concrete `DataType`s can be losslessly unified into a single Arrow type
/// without losing precision on `Int64`/`UInt64` or breaking `SqlNumber` equality.
#[inline]
pub(crate) fn lossless_common_type(a: DataType, b: DataType) -> Option<DataType> {
    if a == b {
        return Some(a);
    }
    match (a, b) {
        (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32) => {
            Some(DataType::Int64)
        }
        (DataType::Float32, DataType::Float64) | (DataType::Float64, DataType::Float32) => {
            Some(DataType::Float64)
        }
        (DataType::Int32, DataType::Float64) | (DataType::Float64, DataType::Int32) => {
            Some(DataType::Float64)
        }
        (DataType::Int32, DataType::Float32) | (DataType::Float32, DataType::Int32) => {
            Some(DataType::Float64)
        }
        (
            DataType::List {
                elem: e1,
                depth: d1,
            },
            DataType::List {
                elem: e2,
                depth: d2,
            },
        ) if d1 == d2 => {
            let common = lossless_common_type(e1.to_data_type(), e2.to_data_type())?;
            let elem = ScalarType::from_data_type(common)?;
            Some(DataType::List { elem, depth: d1 })
        }
        _ => None,
    }
}

/// Ignore untyped NULLs. A conflict is terminal even if a later arm has a known type.
pub(crate) fn unify_branch_types(
    types: impl IntoIterator<Item = Option<DataType>>,
) -> Option<DataType> {
    let mut arms = types.into_iter().flatten();
    let first = arms.next()?;
    arms.try_fold(first, lossless_common_type)
}

/// Metadata describing one output column of a SQL query result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnMeta {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

impl ColumnMeta {
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
        }
    }
}

/// Normalize an identifier according to PostgreSQL rules:
/// unquoted identifiers fold to ASCII lowercase; quoted identifiers keep exact case.
pub fn normalize_ident(ident: &ast::Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

/// Normalize the name of a table, view, function or column, see [`name_without_schema`].
pub fn normalize_object_name(name: &ast::ObjectName) -> Result<String> {
    let parts = name.0.iter().map(|part| match part.as_ident() {
        Some(ident) => normalize_ident(ident),
        None => part.to_string().to_ascii_lowercase(),
    });
    name_without_schema(parts.collect())
}

/// There are no schemas, so a name has one part. `public` is allowed in front of it, because
/// PostgreSQL has everything there without a schema. Ignoring any other would use, change or drop
/// something else than the statement says.
#[doc(hidden)]
pub fn name_without_schema(mut parts: Vec<String>) -> Result<String> {
    match (parts.pop(), parts.as_slice()) {
        (None, _) => Err(Error::SqlPlan("empty object name".into())),
        (Some(name), []) => Ok(name),
        (Some(name), [schema]) if schema == "public" => Ok(name),
        (Some(name), schemas) => Err(Error::SqlPlan(format!(
            "schemas are not supported: '{}.{name}'",
            schemas.join(".")
        ))),
    }
}

/// Map a `sqlparser` SQL data type to an `fdb::DataType`.
pub fn sql_data_type_to_fdb(dt: &ast::DataType) -> Result<DataType> {
    match dt {
        ast::DataType::Bool | ast::DataType::Boolean => Ok(DataType::Bool),
        ast::DataType::Int(_)
        | ast::DataType::Integer(_)
        | ast::DataType::Int4(_)
        | ast::DataType::SmallInt(_)
        | ast::DataType::Int2(_)
        | ast::DataType::TinyInt(_)
        | ast::DataType::Int16
        | ast::DataType::Int32 => Ok(DataType::Int32),
        ast::DataType::BigInt(_) | ast::DataType::Int8(_) | ast::DataType::Int64 => {
            Ok(DataType::Int64)
        }
        ast::DataType::BigIntUnsigned(_)
        | ast::DataType::Int8Unsigned(_)
        | ast::DataType::UBigInt
        | ast::DataType::UInt64 => Ok(DataType::UInt64),
        // As in PostgreSQL: the precision is in bits.
        ast::DataType::Float(ast::ExactNumberInfo::None) => Ok(DataType::Float64),
        ast::DataType::Float(ast::ExactNumberInfo::Precision(bits @ 1..=53)) => Ok(match bits {
            ..=24 => DataType::Float32,
            _ => DataType::Float64,
        }),
        ast::DataType::Real | ast::DataType::Float4 | ast::DataType::Float32 => {
            Ok(DataType::Float32)
        }
        ast::DataType::Double(_)
        | ast::DataType::DoublePrecision
        | ast::DataType::Float8
        | ast::DataType::Float64 => Ok(DataType::Float64),
        ast::DataType::Timestamp(_, _) | ast::DataType::Datetime(_) => Ok(DataType::Timestamp),
        ast::DataType::Varchar(_)
        | ast::DataType::Char(_)
        | ast::DataType::Character(_)
        | ast::DataType::CharacterVarying(_)
        | ast::DataType::CharVarying(_)
        | ast::DataType::Nvarchar(_)
        | ast::DataType::Text
        | ast::DataType::String(_) => Ok(DataType::VarChar),
        ast::DataType::Varbinary(_)
        | ast::DataType::Binary(_)
        | ast::DataType::Blob(_)
        | ast::DataType::Bytea
        | ast::DataType::Bytes(_) => Ok(DataType::VarBytes),
        ast::DataType::Array(elem_def) => {
            let inner_ast = match elem_def {
                ast::ArrayElemTypeDef::SquareBracket(inner, _)
                | ast::ArrayElemTypeDef::Qualified(inner, _)
                | ast::ArrayElemTypeDef::AngleBracket(inner)
                | ast::ArrayElemTypeDef::Parenthesis(inner) => inner,
                ast::ArrayElemTypeDef::None => {
                    return Err(Error::SqlPlan(
                        "ARRAY type requires an explicit element type (e.g., BIGINT[])".into(),
                    ));
                }
                ast::ArrayElemTypeDef::ParenthesisNotNull(_) => {
                    return Err(Error::SqlPlan(
                        "NOT NULL array element constraints are not supported".into(),
                    ));
                }
            };
            let inner = sql_data_type_to_fdb(inner_ast)?;
            DataType::list_of(inner)
        }
        ast::DataType::Custom(obj, _) => {
            let name = normalize_object_name(obj)?;
            match name.as_str() {
                "bool" | "boolean" => Ok(DataType::Bool),
                "int" | "int4" | "int32" | "integer" | "smallint" => Ok(DataType::Int32),
                "bigint" | "int8" | "int64" => Ok(DataType::Int64),
                "uint64" | "ubigint" | "u64" => Ok(DataType::UInt64),
                "float4" | "float32" | "real" => Ok(DataType::Float32),
                "float" | "double" | "float8" | "float64" => Ok(DataType::Float64),
                "timestamp" => Ok(DataType::Timestamp),
                "varchar" | "text" | "string" => Ok(DataType::VarChar),
                "varbytes" | "bytea" | "blob" | "bytes" => Ok(DataType::VarBytes),
                _ => Err(Error::SqlPlan(format!("unsupported SQL data type '{dt}'"))),
            }
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported SQL data type '{other}'"
        ))),
    }
}

/// Return the `DataType` of a non-null `Value`.
pub fn value_data_type(v: &Value) -> Option<DataType> {
    match v {
        Value::Null => None,
        Value::Bool(_) => Some(DataType::Bool),
        Value::Int32(_) => Some(DataType::Int32),
        Value::Int64(_) => Some(DataType::Int64),
        Value::UInt64(_) => Some(DataType::UInt64),
        Value::Float32(_) => Some(DataType::Float32),
        Value::Float64(_) => Some(DataType::Float64),
        Value::Timestamp(_) => Some(DataType::Timestamp),
        Value::VarChar(_) => Some(DataType::VarChar),
        Value::VarBytes(_) => Some(DataType::VarBytes),
        Value::List { elem, depth, .. } => Some(DataType::List {
            elem: *elem,
            depth: *depth,
        }),
    }
}

/// Promote two numeric `DataType`s to a common type for arithmetic.
/// Whether `dt` is one of the integer types accepted by the bitwise operators (FN-4).
#[inline]
pub(crate) fn is_bitwise_integer(dt: DataType) -> bool {
    matches!(dt, DataType::Int32 | DataType::Int64 | DataType::UInt64)
}

/// Result type of an integer bitwise operator, or `None` when an operand is not an integer.
///
/// `&`, `|` and `#` widen `INT32` to `INT64`, and any `UINT64` operand makes the result
/// `UINT64` (a signed operand must then be non-negative). Shifts keep the left type; the
/// shift amount may be any integer type.
pub(crate) fn bitwise_result_type(op: BinaryOp, a: DataType, b: DataType) -> Option<DataType> {
    use DataType::*;
    if !is_bitwise_integer(a) || !is_bitwise_integer(b) {
        return None;
    }
    match op {
        BinaryOp::ShiftLeft | BinaryOp::ShiftRight => Some(a),
        _ => Some(match (a, b) {
            (UInt64, _) | (_, UInt64) => UInt64,
            (Int32, Int32) => Int32,
            _ => Int64,
        }),
    }
}

pub fn promote_numeric_type(a: DataType, b: DataType) -> Option<DataType> {
    use DataType::*;
    match (a, b) {
        (Int32, Int32) => Some(Int32),
        (Int64, Int64) | (Int32, Int64) | (Int64, Int32) => Some(Int64),
        (UInt64, UInt64) => Some(UInt64),
        (UInt64, Int32) | (Int32, UInt64) | (UInt64, Int64) | (Int64, UInt64) => Some(Int64),
        (Float32, Float32) => Some(Float32),
        (Float64, Float64)
        | (Float32, Float64)
        | (Float64, Float32)
        | (Int32 | Int64 | UInt64, Float32 | Float64)
        | (Float32 | Float64, Int32 | Int64 | UInt64) => Some(Float64),
        _ => None,
    }
}

/// A numeric comparison key shared by scalar comparisons and hash joins. An
/// integral float uses the same key as the corresponding integer. Other floats
/// retain their IEEE total-order identity, including negative zero and NaNs.
#[derive(Clone, Copy)]
pub(crate) enum SqlNumber {
    Integer(i128),
    Float(u64),
}

impl SqlNumber {
    #[inline]
    pub(crate) fn from_i32(n: i32) -> Self {
        Self::Integer(i128::from(n))
    }

    #[inline]
    pub(crate) fn from_i64(n: i64) -> Self {
        Self::Integer(i128::from(n))
    }

    #[inline]
    pub(crate) fn from_u64(n: u64) -> Self {
        Self::Integer(i128::from(n))
    }

    #[inline]
    pub(crate) fn from_f32(n: f32) -> Self {
        Self::from_float(widen_float(n))
    }

    #[inline]
    pub(crate) fn from_f64(n: f64) -> Self {
        Self::from_float(n)
    }

    pub(crate) fn from_value(value: &Value) -> Option<Self> {
        Some(match value {
            Value::Int32(n) => Self::from_i32(*n),
            Value::Int64(n) => Self::from_i64(*n),
            Value::UInt64(n) => Self::from_u64(*n),
            Value::Float32(n) => Self::from_f32(*n),
            Value::Float64(n) => Self::from_f64(*n),
            _ => return None,
        })
    }

    fn from_float(n: f64) -> Self {
        if (i64::MIN as f64..U64_FLOAT_END).contains(&n)
            && n == n.trunc()
            && n.to_bits() != (-0.0f64).to_bits()
        {
            Self::Integer(n as i128)
        } else {
            Self::Float(n.to_bits())
        }
    }

    pub(crate) fn cmp(self, other: Self) -> Ordering {
        match (self, other) {
            (Self::Integer(a), Self::Integer(b)) => a.cmp(&b),
            (Self::Float(a), Self::Float(b)) => f64::from_bits(a).total_cmp(&f64::from_bits(b)),
            (Self::Integer(a), Self::Float(b)) => compare_integer_float(a, f64::from_bits(b)),
            (Self::Float(a), Self::Integer(b)) => {
                compare_integer_float(b, f64::from_bits(a)).reverse()
            }
        }
    }

    pub(crate) fn canonical_value(self) -> Value {
        match self {
            Self::Integer(n) => match i64::try_from(n) {
                Ok(n) => Value::Int64(n),
                Err(_) => Value::UInt64(n as u64),
            },
            Self::Float(bits) => Value::Float64(f64::from_bits(bits)),
        }
    }
}

const U64_FLOAT_END: f64 = 18_446_744_073_709_551_616.0;

fn widen_float(n: f32) -> f64 {
    if n.is_nan() {
        // A hardware cast can quiet signaling NaNs. Preserve the sign and payload
        // so comparison and hashing keep the same total ordering for Float32 keys.
        let bits = u64::from(n.to_bits());
        let sign = (bits & 0x8000_0000) << 32;
        let payload = (bits & 0x007f_ffff) << 29;
        f64::from_bits(sign | f64::INFINITY.to_bits() | payload)
    } else {
        f64::from(n)
    }
}

fn float32_comparison_pivot(n: f64) -> f32 {
    if n.is_nan() {
        let bits = n.to_bits();
        let sign = (bits >> 32) as u32 & 0x8000_0000;
        // Reverse the widening transform, rounding the payload down so the
        // result is at most one Float32 comparison boundary away.
        let payload = (bits >> 29) as u32 & 0x007f_ffff;
        f32::from_bits(sign | f32::INFINITY.to_bits() | payload)
    } else {
        n as f32
    }
}

fn compare_integer_float(integer: i128, float: f64) -> Ordering {
    if float < i64::MIN as f64 || (float.is_nan() && float.is_sign_negative()) {
        return Ordering::Greater;
    }
    if float >= U64_FLOAT_END || float.is_nan() {
        return Ordering::Less;
    }
    // At this point the float is finite and in range. Compare the integral
    // part first to avoid rounding large integers to floating point.
    let truncated = float as i128;
    integer
        .cmp(&truncated)
        .then_with(|| (truncated as f64).total_cmp(&float))
}

/// Choose an exact or adjacent representable boundary for a typed numeric
/// column. The ordering tells callers how to adjust a comparison at that pivot.
#[doc(hidden)]
pub fn numeric_comparison_pivot(value: &Value, target: DataType) -> Option<(Value, Ordering)> {
    use DataType::*;

    let number = SqlNumber::from_value(value)?;
    let pivot = match (number, target) {
        (SqlNumber::Integer(n), Int32) => {
            Value::Int32(n.clamp(i128::from(i32::MIN), i128::from(i32::MAX)) as i32)
        }
        (SqlNumber::Integer(n), Int64) => {
            Value::Int64(n.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64)
        }
        (SqlNumber::Integer(n), UInt64) => Value::UInt64(n.clamp(0, i128::from(u64::MAX)) as u64),
        (SqlNumber::Integer(n), Float32) => Value::Float32(n as f32),
        (SqlNumber::Integer(n), Float64) => Value::Float64(n as f64),
        (SqlNumber::Float(bits), ty) => {
            let n = f64::from_bits(bits);
            // Saturation is intentional for comparison boundaries outside a
            // column's range. NaNs sort outside the integer range too.
            let integer_pivot = if n.is_nan() {
                f64::INFINITY.copysign(n)
            } else {
                n
            };
            match ty {
                Int32 => Value::Int32(integer_pivot as i32),
                Int64 => Value::Int64(integer_pivot as i64),
                UInt64 => Value::UInt64(integer_pivot as u64),
                Float32 => Value::Float32(float32_comparison_pivot(n)),
                Float64 => Value::Float64(n),
                _ => return None,
            }
        }
        _ => return None,
    };
    let order = SqlNumber::from_value(&pivot)?.cmp(number);
    Some((pivot, order))
}

/// Pivot a `Value` onto the `UINT64` domain of `_row_id`, returning the pivot and how it
/// orders against the original value (`Ordering::Equal` only when the value is exactly
/// representable as a `RowId`).
///
/// Shared by the OLTP point paths in `sql::executor` and the scan bound/limit coercion in
/// `exec::pipeline::scan`, which must agree on which values name a row.
#[doc(hidden)]
pub fn row_id_comparison_pivot(value: &Value) -> Option<(u64, Ordering)> {
    let signed = match value {
        Value::UInt64(id) => return Some((*id, Ordering::Equal)),
        Value::Int32(id) => i64::from(*id),
        Value::Int64(id) => *id,
        other => {
            // `numeric_comparison_pivot` with a `UInt64` target yields a `UInt64` pivot or
            // `None`, so any other variant would be a bug in that function rather than here.
            let (Value::UInt64(id), order) = numeric_comparison_pivot(other, DataType::UInt64)?
            else {
                return None;
            };
            return Some((id, order));
        }
    };
    Some(match u64::try_from(signed) {
        Ok(id) => (id, Ordering::Equal),
        Err(_) => (0, Ordering::Greater),
    })
}

/// Implicitly coerce a `Value` to `target` (e.g., for `INSERT`, `UPDATE`, `CAST`, or literals).
pub fn coerce_value(val: Value, target: DataType) -> Result<Value> {
    if matches!(val, Value::Null) {
        return Ok(Value::Null);
    }
    match (val, target) {
        (v @ Value::Bool(_), DataType::Bool) => Ok(v),
        (v @ Value::Int32(_), DataType::Int32) => Ok(v),
        (v @ Value::Int64(_), DataType::Int64) => Ok(v),
        (v @ Value::UInt64(_), DataType::UInt64) => Ok(v),
        (v @ Value::Float32(_), DataType::Float32) => Ok(v),
        (v @ Value::Float64(_), DataType::Float64) => Ok(v),
        (v @ Value::Timestamp(_), DataType::Timestamp) => Ok(v),
        (v @ Value::VarChar(_), DataType::VarChar) => Ok(v),
        (v @ Value::VarBytes(_), DataType::VarBytes) => Ok(v),

        // Integer conversions
        (Value::Int32(x), DataType::Int64) => Ok(Value::Int64(i64::from(x))),
        (Value::Int32(x), DataType::UInt64) => u64::try_from(x)
            .map(Value::UInt64)
            .map_err(|_| Error::SqlExec(format!("integer {x} out of range for UINT64"))),
        (Value::Int32(x), DataType::Float32) => Ok(Value::Float32(x as f32)),
        (Value::Int32(x), DataType::Float64) => Ok(Value::Float64(f64::from(x))),
        (Value::Int32(x), DataType::Timestamp) => Ok(Value::Timestamp(i64::from(x))),

        (Value::Int64(x), DataType::Int32) => i32::try_from(x)
            .map(Value::Int32)
            .map_err(|_| Error::SqlExec(format!("integer {x} out of range for INT32"))),
        (Value::Int64(x), DataType::UInt64) => u64::try_from(x)
            .map(Value::UInt64)
            .map_err(|_| Error::SqlExec(format!("integer {x} out of range for UINT64"))),
        (Value::Int64(x), DataType::Float32) => Ok(Value::Float32(x as f32)),
        (Value::Int64(x), DataType::Float64) => Ok(Value::Float64(x as f64)),
        (Value::Int64(x), DataType::Timestamp) => Ok(Value::Timestamp(x)),

        (Value::UInt64(x), DataType::Int32) => i32::try_from(x)
            .map(Value::Int32)
            .map_err(|_| Error::SqlExec(format!("integer {x} out of range for INT32"))),
        (Value::UInt64(x), DataType::Int64) => i64::try_from(x)
            .map(Value::Int64)
            .map_err(|_| Error::SqlExec(format!("integer {x} out of range for INT64"))),
        (Value::UInt64(x), DataType::Float32) => Ok(Value::Float32(x as f32)),
        (Value::UInt64(x), DataType::Float64) => Ok(Value::Float64(x as f64)),
        (Value::UInt64(x), DataType::Timestamp) => i64::try_from(x)
            .map(Value::Timestamp)
            .map_err(|_| Error::SqlExec(format!("integer {x} out of range for TIMESTAMP"))),

        // Float conversions
        (Value::Float32(x), DataType::Float64) => Ok(Value::Float64(f64::from(x))),
        (Value::Float32(x), ty @ (DataType::Int32 | DataType::Int64 | DataType::UInt64)) => {
            float_to_integer(f64::from(x), ty)
        }
        (Value::Float64(x), DataType::Float32) => float_to_f32(x).map(Value::Float32),
        (Value::Float64(x), ty @ (DataType::Int32 | DataType::Int64 | DataType::UInt64)) => {
            float_to_integer(x, ty)
        }

        // Timestamp <-> Int64
        (Value::Timestamp(x), DataType::Int64) => Ok(Value::Int64(x)),

        // String parsing & formatting
        (Value::VarChar(s), DataType::Bool) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" => Ok(Value::Bool(true)),
            "false" | "f" | "0" | "no" => Ok(Value::Bool(false)),
            _ => Err(Error::SqlExec(format!("cannot cast '{s}' to BOOL"))),
        },
        (Value::VarChar(s), DataType::Int32) => s
            .trim()
            .parse::<i32>()
            .map(Value::Int32)
            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to INT32"))),
        (Value::VarChar(s), DataType::Int64) => s
            .trim()
            .parse::<i64>()
            .map(Value::Int64)
            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to INT64"))),
        (Value::VarChar(s), DataType::UInt64) => s
            .trim()
            .parse::<u64>()
            .map(Value::UInt64)
            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to UINT64"))),
        (Value::VarChar(s), DataType::Float32) => parse_float(&s)
            .map(Value::Float32)
            .ok_or_else(|| Error::SqlExec(format!("cannot cast '{s}' to FLOAT32"))),
        (Value::VarChar(s), DataType::Float64) => parse_float(&s)
            .map(Value::Float64)
            .ok_or_else(|| Error::SqlExec(format!("cannot cast '{s}' to FLOAT64"))),
        (Value::VarChar(s), DataType::Timestamp) => {
            parse_timestamp_micros(&s).map(Value::Timestamp)
        }
        (Value::VarChar(s), DataType::VarBytes) => Ok(Value::VarBytes(s.into_bytes())),
        (Value::VarBytes(b), DataType::VarChar) => String::from_utf8(b)
            .map(Value::VarChar)
            .map_err(|e| Error::SqlExec(format!("invalid UTF-8 casting VARBYTES to VARCHAR: {e}"))),
        (Value::VarChar(s), target @ DataType::List { .. }) => parse_pg_array_literal(&s, target),
        (
            Value::List {
                elem,
                depth,
                values,
            },
            target @ DataType::List {
                elem: target_elem,
                depth: target_depth,
            },
        ) => {
            if depth != target_depth {
                return Err(Error::SqlExec(format!(
                    "cannot convert {} to {}",
                    DataType::List { elem, depth }.name(),
                    target.name()
                )));
            }
            if elem == target_elem {
                validate_list_element_count(&values)?;
                return Ok(Value::List {
                    elem,
                    depth,
                    values,
                });
            }
            let child_target = target.element_type().unwrap();
            let mut out = Vec::with_capacity(values.len());
            for item in values {
                out.push(coerce_value(item, child_target)?);
            }
            validate_list_element_count(&out)?;
            Ok(Value::List {
                elem: target_elem,
                depth: target_depth,
                values: out,
            })
        }
        (v, DataType::VarChar) => Ok(Value::VarChar(format_value(&v))),

        (v, target) => Err(Error::SqlExec(format!(
            "cannot convert {} to {}",
            v.type_name(),
            target.name()
        ))),
    }
}

/// [`coerce_value`] where the statement does not ask for a conversion, as when a parameter without a
/// type turns out to be a float in an expression of integers. Decimals would vanish silently there.
pub(crate) fn coerce_implicitly(val: Value, target: DataType) -> Result<Value> {
    if matches!(target, DataType::Int32 | DataType::Int64 | DataType::UInt64) {
        match val {
            Value::Float32(x) => check_integral(f64::from(x), target)?,
            Value::Float64(x) => check_integral(x, target)?,
            _ => {}
        }
    }
    coerce_value(val, target)
}

/// Fails if `value` has decimals.
pub(crate) fn check_integral(value: f64, target: DataType) -> Result<()> {
    if value.fract() == 0.0 || !value.is_finite() {
        // What is out of range fails in the conversion itself.
        return Ok(());
    }
    Err(Error::SqlExec(format!(
        "got {value} in an expression of type {}; add an explicit CAST",
        target.name()
    )))
}

/// The value with the precision of `FLOAT32`. A number must not become infinite.
pub(crate) fn float_to_f32(value: f64) -> Result<f32> {
    let narrow = value as f32;
    if narrow.is_infinite() && value.is_finite() {
        return Err(Error::SqlExec(format!(
            "float {value} out of range for {}",
            DataType::Float32.name()
        )));
    }
    Ok(narrow)
}

/// Parse a number, `NaN` or `Infinity`. `None` also for a number that is too large for `T`: Rust
/// reads it as infinite.
pub(crate) fn parse_float<T: std::str::FromStr + Into<f64> + Copy>(text: &str) -> Option<T> {
    let text = text.trim();
    let value = text.parse::<T>().ok()?;
    let says_infinite = || text.contains(['i', 'I']);
    (!value.into().is_infinite() || says_infinite()).then_some(value)
}

/// Convert to the nearest integer, and to the even one if two are as near, like PostgreSQL.
pub(crate) fn float_to_integer(value: f64, target: DataType) -> Result<Value> {
    let rounded = value.round_ties_even();
    match target {
        DataType::Int32 if (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&rounded) => {
            Ok(Value::Int32(rounded as i32))
        }
        DataType::Int64 if (i64::MIN as f64..-(i64::MIN as f64)).contains(&rounded) => {
            Ok(Value::Int64(rounded as i64))
        }
        DataType::UInt64 if value >= 0.0 && rounded < U64_FLOAT_END => {
            Ok(Value::UInt64(rounded as u64))
        }
        _ => Err(Error::SqlExec(format!(
            "float {value} out of range for {}",
            target.name()
        ))),
    }
}

/// Parse an ISO-8601 timestamp (`YYYY-MM-DD[T| ]HH:MM:SS[.ffffff][Z]`) or raw microsecond integer
/// into microseconds since Unix epoch.
pub fn parse_timestamp_micros(input: &str) -> Result<i64> {
    let s = input.trim();
    if let Ok(raw) = s.parse::<i64>() {
        return Ok(raw);
    }
    let s = s
        .strip_suffix('Z')
        .or_else(|| s.strip_suffix('z'))
        .unwrap_or(s);
    let (date_part, time_part) = match s.find(['T', 't', ' ']) {
        Some(idx) => (&s[..idx], Some(s[idx + 1..].trim())),
        None => (s, None),
    };

    let date_fields: Vec<&str> = date_part.split('-').collect();
    if date_fields.len() != 3 {
        return Err(Error::SqlExec(format!(
            "invalid TIMESTAMP literal '{input}'"
        )));
    }
    let year: i64 = date_fields[0]
        .parse()
        .map_err(|_| Error::SqlExec(format!("invalid year in TIMESTAMP '{input}'")))?;
    let month: u32 = date_fields[1]
        .parse()
        .map_err(|_| Error::SqlExec(format!("invalid month in TIMESTAMP '{input}'")))?;
    let day: u32 = date_fields[2]
        .parse()
        .map_err(|_| Error::SqlExec(format!("invalid day in TIMESTAMP '{input}'")))?;
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => 28 + u32::from(leap),
        _ => 0,
    };
    if !(1..=days_in_month).contains(&day) {
        return Err(Error::SqlExec(format!(
            "invalid date in TIMESTAMP '{input}'"
        )));
    }

    let (hour, minute, second, micros) = if let Some(tp) = time_part {
        let (hms, frac) = match tp.split_once('.') {
            Some((a, b)) => (a, Some(b)),
            None => (tp, None),
        };
        let parts: Vec<&str> = hms.split(':').collect();
        if parts.len() < 2 || parts.len() > 3 {
            return Err(Error::SqlExec(format!(
                "invalid time in TIMESTAMP '{input}'"
            )));
        }
        let h: u32 = parts[0]
            .parse()
            .map_err(|_| Error::SqlExec(format!("invalid hour in TIMESTAMP '{input}'")))?;
        let m: u32 = parts[1]
            .parse()
            .map_err(|_| Error::SqlExec(format!("invalid minute in TIMESTAMP '{input}'")))?;
        let sec: u32 = if parts.len() == 3 {
            parts[2]
                .parse()
                .map_err(|_| Error::SqlExec(format!("invalid second in TIMESTAMP '{input}'")))?
        } else {
            0
        };
        if h >= 24 || m >= 60 || sec >= 60 {
            return Err(Error::SqlExec(format!(
                "out-of-range time in TIMESTAMP '{input}'"
            )));
        }
        let us: u32 = if let Some(f) = frac {
            if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Error::SqlExec(format!(
                    "invalid fractional seconds in TIMESTAMP '{input}'"
                )));
            }
            let padded = if f.len() >= 6 {
                f[..6].to_string()
            } else {
                format!("{f:0<6}")
            };
            padded.parse().unwrap_or(0)
        } else {
            0
        };
        (h, m, sec, us)
    } else {
        (0, 0, 0, 0)
    };

    let days = days_from_civil(i128::from(year), month, day);
    let secs =
        days * 86_400 + i128::from(hour) * 3_600 + i128::from(minute) * 60 + i128::from(second);
    i64::try_from(secs * 1_000_000 + i128::from(micros))
        .map_err(|_| Error::SqlExec(format!("TIMESTAMP '{input}' out of range")))
}

/// Howard Hinnant's proleptic Gregorian `days_from_civil` (days since 1970-01-01).
fn days_from_civil(y: i128, m: u32, d: u32) -> i128 {
    let y = y - i128::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i128::from(m);
    let d = i128::from(d);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Inverse of `days_from_civil`: `(year, month, day)` from days since 1970-01-01.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (y + i64::from(m <= 2), m as u32, d as u32)
}

/// Format microseconds since Unix epoch as an ISO-8601 UTC timestamp string.
pub fn format_timestamp_micros(us: i64) -> String {
    let secs = us.div_euclid(1_000_000);
    let rem_us = us.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = sod / 3_600;
    let minute = (sod % 3_600) / 60;
    let second = sod % 60;
    if rem_us == 0 {
        format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
    } else {
        format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{rem_us:06}")
    }
}

fn format_float(x: impl std::fmt::Display, negative_nan: bool) -> String {
    if negative_nan {
        "-NaN".to_string()
    } else {
        x.to_string()
    }
}

/// Format a `Value` for display in CLI tables or `CAST(... AS VARCHAR)`.
pub fn format_value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Int32(x) => x.to_string(),
        Value::Int64(x) => x.to_string(),
        Value::UInt64(x) => x.to_string(),
        // `f32`/`f64` `Display` drops the sign of NaN, but the engine orders `-NaN` strictly
        // before `-inf` and treats it as a distinct value, so the sign has to be visible.
        Value::Float32(x) => format_float(*x, x.is_nan() && x.is_sign_negative()),
        Value::Float64(x) => format_float(*x, x.is_nan() && x.is_sign_negative()),
        Value::Timestamp(us) => format_timestamp_micros(*us),
        Value::VarChar(s) => s.clone(),
        Value::VarBytes(b) => {
            let mut out = String::with_capacity(2 + b.len() * 2);
            out.push_str("\\x");
            for byte in b {
                use std::fmt::Write;
                let _ = write!(&mut out, "{byte:02x}");
            }
            out
        }
        Value::List { elem, values, .. } => format_pg_array(*elem, values),
    }
}

fn format_pg_array(elem: ScalarType, values: &[Value]) -> String {
    let mut out = String::new();
    format_pg_array_into(elem, values, &mut out);
    out
}

fn format_pg_array_into(elem: ScalarType, values: &[Value], out: &mut String) {
    out.push('{');
    for (idx, item) in values.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        match item {
            Value::Null => out.push_str("NULL"),
            Value::List { values: inner, .. } => format_pg_array_into(elem, inner, out),
            scalar => {
                let s = format_value(scalar);
                let needs_quote = matches!(
                    elem,
                    ScalarType::VarChar | ScalarType::VarBytes | ScalarType::Timestamp
                ) && (s.is_empty()
                    || s.eq_ignore_ascii_case("null")
                    || s.chars()
                        .any(|c| c.is_whitespace() || matches!(c, ',' | '{' | '}' | '"' | '\\')));
                if needs_quote {
                    out.push('"');
                    for c in s.chars() {
                        if c == '"' || c == '\\' {
                            out.push('\\');
                        }
                        out.push(c);
                    }
                    out.push('"');
                } else {
                    out.push_str(&s);
                }
            }
        }
    }
    out.push('}');
}

/// Parse a PostgreSQL array string literal (e.g., `'{1,2,NULL}'` or `'{{1,2},{3}}'`) into
/// `Value::List` matching `target` (depth `1..=MAX_LIST_DEPTH`).
pub(crate) fn parse_pg_array_literal(input: &str, target: DataType) -> Result<Value> {
    let (elem, depth) = target.list_parts().ok_or_else(|| {
        Error::SqlExec(format!(
            "cannot parse array literal into non-array type {}",
            target.name()
        ))
    })?;
    let trimmed = input.trim();
    let bytes = trimmed.as_bytes();
    if bytes.first() != Some(&b'{') {
        return Err(Error::SqlExec(format!(
            "malformed array literal '{input}': must start with '{{'"
        )));
    }
    let mut pos = 0usize;
    let mut total_elements = 0usize;
    let val = parse_pg_array_level(trimmed, &mut pos, elem, depth, &mut total_elements)?;
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if pos != bytes.len() {
        return Err(Error::SqlExec(format!(
            "malformed array literal '{input}': trailing characters"
        )));
    }
    Ok(val)
}

fn parse_pg_array_level(
    input: &str,
    pos: &mut usize,
    elem: ScalarType,
    depth: std::num::NonZeroU8,
    total_elements: &mut usize,
) -> Result<Value> {
    let bytes = input.as_bytes();
    while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
        *pos += 1;
    }
    if bytes.get(*pos) != Some(&b'{') {
        return Err(Error::SqlExec(format!(
            "malformed array literal '{input}': expected '{{'"
        )));
    }
    *pos += 1;
    while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
        *pos += 1;
    }
    if bytes.get(*pos) == Some(&b'}') {
        *pos += 1;
        return Ok(Value::List {
            elem,
            depth,
            values: Vec::new(),
        });
    }

    let mut values = Vec::new();
    let d = depth.get();
    loop {
        while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
            *pos += 1;
        }
        if *pos >= bytes.len() {
            return Err(Error::SqlExec(format!(
                "malformed array literal '{input}': unexpected end of input"
            )));
        }
        *total_elements = total_elements.saturating_add(1);
        if *total_elements > MAX_ARRAY_ELEMENTS {
            return Err(Error::SqlExec(format!(
                "array element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
            )));
        }
        if d > 1 {
            if bytes[*pos] == b'{' {
                let child_depth = std::num::NonZeroU8::new(d - 1).unwrap();
                let child = parse_pg_array_level(input, pos, elem, child_depth, total_elements)?;
                values.push(child);
            } else {
                // Only unquoted NULL is allowed as a non-brace element when depth > 1.
                let start = *pos;
                while *pos < bytes.len() && !matches!(bytes[*pos], b',' | b'}' | b'{') {
                    *pos += 1;
                }
                let tok = input[start..*pos].trim();
                if tok.eq_ignore_ascii_case("null") {
                    values.push(Value::Null);
                } else {
                    return Err(Error::SqlExec(format!(
                        "malformed nested array literal '{input}': expected '{{' or NULL, got '{tok}'"
                    )));
                }
            }
        } else if bytes[*pos] == b'"' {
            *pos += 1;
            let mut s = String::new();
            let mut closed = false;
            while *pos < bytes.len() {
                let ch = input[*pos..].chars().next().unwrap();
                *pos += ch.len_utf8();
                match ch {
                    '"' => {
                        closed = true;
                        break;
                    }
                    '\\' => {
                        if *pos >= bytes.len() {
                            return Err(Error::SqlExec(format!(
                                "malformed array literal '{input}': trailing backslash"
                            )));
                        }
                        let esc = input[*pos..].chars().next().unwrap();
                        *pos += esc.len_utf8();
                        s.push(esc);
                    }
                    other => s.push(other),
                }
            }
            if !closed {
                return Err(Error::SqlExec(format!(
                    "malformed array literal '{input}': unterminated quoted element"
                )));
            }
            values.push(parse_pg_scalar_element(s, elem)?);
        } else if bytes[*pos] == b'{' {
            return Err(Error::SqlExec(format!(
                "malformed array literal '{input}': unexpected nested '{{'"
            )));
        } else {
            let start = *pos;
            while *pos < bytes.len() && !matches!(bytes[*pos], b',' | b'}' | b'{' | b'"') {
                *pos += 1;
            }
            let tok = input[start..*pos].trim();
            if tok.is_empty() {
                return Err(Error::SqlExec(format!(
                    "malformed array literal '{input}': empty array element"
                )));
            }
            if tok.eq_ignore_ascii_case("null") {
                values.push(Value::Null);
            } else {
                values.push(parse_pg_scalar_element(tok.to_string(), elem)?);
            }
        }

        while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
            *pos += 1;
        }
        match bytes.get(*pos) {
            Some(&b',') => {
                *pos += 1;
            }
            Some(&b'}') => {
                *pos += 1;
                break;
            }
            _ => {
                return Err(Error::SqlExec(format!(
                    "malformed array literal '{input}': expected ',' or '}}'"
                )));
            }
        }
    }

    Ok(Value::List {
        elem,
        depth,
        values,
    })
}

fn parse_pg_scalar_element(s: String, elem: ScalarType) -> Result<Value> {
    if elem == ScalarType::VarBytes
        && let Some(hex) = s.strip_prefix("\\x").or_else(|| s.strip_prefix("\\X"))
    {
        if !hex.len().is_multiple_of(2) {
            return Err(Error::SqlExec(format!(
                "invalid hex bytea literal '{s}' in array"
            )));
        }
        let mut out = Vec::with_capacity(hex.len() / 2);
        let bytes = hex.as_bytes();
        for &[b0, b1] in bytes.as_chunks::<2>().0 {
            let hi = (b0 as char)
                .to_digit(16)
                .ok_or_else(|| Error::SqlExec(format!("invalid hex bytea literal '{s}'")))?;
            let lo = (b1 as char)
                .to_digit(16)
                .ok_or_else(|| Error::SqlExec(format!("invalid hex bytea literal '{s}'")))?;
            out.push(((hi << 4) | lo) as u8);
        }
        return Ok(Value::VarBytes(out));
    }
    coerce_value(Value::VarChar(s), elem.to_data_type())
}

/// Downcasted Arrow column accessor to extract rows from a `RecordBatch` without per-cell downcasting.
pub(crate) enum ColumnReader<'a> {
    Bool(&'a BooleanArray),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt64(&'a UInt64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Timestamp(&'a TimestampMicrosecondArray),
    VarChar(&'a StringViewArray),
    VarBytes(&'a BinaryViewArray),
    List {
        elem: ScalarType,
        depth: std::num::NonZeroU8,
        array: &'a ListArray,
        child: Box<ColumnReader<'a>>,
    },
}

impl<'a> ColumnReader<'a> {
    pub(crate) fn from_array(arr: &'a dyn Array) -> Result<Self> {
        match DataType::from_arrow_type(arr.data_type()) {
            Some(DataType::Bool) => Ok(Self::Bool(arr.as_any().downcast_ref().unwrap())),
            Some(DataType::Int32) => Ok(Self::Int32(arr.as_any().downcast_ref().unwrap())),
            Some(DataType::Int64) => Ok(Self::Int64(arr.as_any().downcast_ref().unwrap())),
            Some(DataType::UInt64) => Ok(Self::UInt64(arr.as_any().downcast_ref().unwrap())),
            Some(DataType::Float32) => Ok(Self::Float32(arr.as_any().downcast_ref().unwrap())),
            Some(DataType::Float64) => Ok(Self::Float64(arr.as_any().downcast_ref().unwrap())),
            Some(DataType::Timestamp) => Ok(Self::Timestamp(arr.as_any().downcast_ref().unwrap())),
            Some(DataType::VarChar) => Ok(Self::VarChar(arr.as_any().downcast_ref().unwrap())),
            Some(DataType::VarBytes) => Ok(Self::VarBytes(arr.as_any().downcast_ref().unwrap())),
            Some(DataType::List { elem, depth }) => {
                let list = arr.as_any().downcast_ref::<ListArray>().unwrap();
                let child = Box::new(Self::from_array(list.values().as_ref())?);
                Ok(Self::List {
                    elem,
                    depth,
                    array: list,
                    child,
                })
            }
            None => Err(Error::Unsupported(format!(
                "unsupported Arrow column type in SQL scan: {}",
                arr.data_type()
            ))),
        }
    }

    #[inline]
    pub(crate) fn get(&self, row: usize) -> Value {
        match self {
            Self::Bool(a) => {
                if a.is_null(row) {
                    Value::Null
                } else {
                    Value::Bool(a.value(row))
                }
            }
            Self::Int32(a) => {
                if a.is_null(row) {
                    Value::Null
                } else {
                    Value::Int32(a.value(row))
                }
            }
            Self::Int64(a) => {
                if a.is_null(row) {
                    Value::Null
                } else {
                    Value::Int64(a.value(row))
                }
            }
            Self::UInt64(a) => {
                if a.is_null(row) {
                    Value::Null
                } else {
                    Value::UInt64(a.value(row))
                }
            }
            Self::Float32(a) => {
                if a.is_null(row) {
                    Value::Null
                } else {
                    Value::Float32(a.value(row))
                }
            }
            Self::Float64(a) => {
                if a.is_null(row) {
                    Value::Null
                } else {
                    Value::Float64(a.value(row))
                }
            }
            Self::Timestamp(a) => {
                if a.is_null(row) {
                    Value::Null
                } else {
                    Value::Timestamp(a.value(row))
                }
            }
            Self::VarChar(a) => {
                if a.is_null(row) {
                    Value::Null
                } else {
                    Value::VarChar(a.value(row).to_string())
                }
            }
            Self::VarBytes(a) => {
                if a.is_null(row) {
                    Value::Null
                } else {
                    Value::VarBytes(a.value(row).to_vec())
                }
            }
            Self::List {
                elem,
                depth,
                array,
                child,
            } => {
                if array.is_null(row) {
                    Value::Null
                } else {
                    let offsets = array.value_offsets();
                    let start = offsets[row] as usize;
                    let end = offsets[row + 1] as usize;
                    let mut values = Vec::with_capacity(end - start);
                    for i in start..end {
                        values.push(child.get(i));
                    }
                    Value::List {
                        elem: *elem,
                        depth: *depth,
                        values,
                    }
                }
            }
        }
    }
}

/// Extract all rows from an Arrow `RecordBatch` into `out` (appending).
pub fn append_record_batch_rows(batch: &RecordBatch, out: &mut Vec<Vec<Value>>) -> Result<()> {
    #[cfg(any(test, feature = "test-hooks"))]
    crate::exec::profile::observe(|p| {
        *p.bytes.entry("row_conversion").or_default() +=
            crate::exec::spill::logical_record_batch_bytes(batch)
    });
    let n_rows = batch.num_rows();
    if n_rows == 0 {
        return Ok(());
    }
    let n_cols = batch.num_columns();
    let mut readers = Vec::with_capacity(n_cols);
    for col in batch.columns() {
        readers.push(ColumnReader::from_array(col.as_ref())?);
    }
    out.reserve(n_rows);
    for r in 0..n_rows {
        let mut row = Vec::with_capacity(n_cols);
        for reader in &readers {
            row.push(reader.get(r));
        }
        out.push(row);
    }
    Ok(())
}

#[test]
fn branch_lattice_preserves_conflicts_and_lossless_promotions() {
    use DataType::*;
    for (l, r, expected) in [
        (Int32, Float32, Some(Float64)),
        (Int32, Int64, Some(Int64)),
        (Int64, Float64, None),
        (UInt64, Int64, None),
        (VarChar, Int64, None),
    ] {
        assert_eq!(
            unify_branch_types([None, Some(l), Some(r), Some(l)]),
            expected
        );
        assert_eq!(
            unify_branch_types([Some(r), None, Some(l), Some(r)]),
            expected
        );
    }
    assert_eq!(unify_branch_types([None, None]), None);
}
