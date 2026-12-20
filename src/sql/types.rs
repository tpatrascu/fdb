//! SQL type mapping, literal/runtime coercions, ISO-8601 timestamp helpers,
//! and batch-level Arrow `RecordBatch` extraction.

use std::cmp::Ordering;

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use sqlparser::ast;

use crate::error::{Error, Result};
use crate::types::{DataType, Value};

use super::expr::{BinaryOp, UnaryOp};

pub(crate) fn infer_unary_type(
    op: UnaryOp,
    operand: impl FnOnce() -> Option<DataType>,
) -> Option<DataType> {
    match op {
        UnaryOp::Not => Some(DataType::Bool),
        UnaryOp::Pos => operand(),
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

/// Normalize a single-part `ObjectName` (e.g., table or view name).
pub fn normalize_object_name(name: &ast::ObjectName) -> Result<String> {
    if name.0.is_empty() {
        return Err(Error::SqlPlan("empty object name".into()));
    }
    let last = name.0.last().unwrap();
    match last.as_ident() {
        Some(ident) => Ok(normalize_ident(ident)),
        None => Ok(last.to_string().to_ascii_lowercase()),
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
        ast::DataType::Float(_)
        | ast::DataType::Real
        | ast::DataType::Float4
        | ast::DataType::Float32 => Ok(DataType::Float32),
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
        ast::DataType::Custom(obj, _) => {
            let name = normalize_object_name(obj)?;
            match name.as_str() {
                "bool" | "boolean" => Ok(DataType::Bool),
                "int" | "int4" | "int32" | "integer" | "smallint" => Ok(DataType::Int32),
                "bigint" | "int8" | "int64" => Ok(DataType::Int64),
                "uint64" | "ubigint" | "u64" => Ok(DataType::UInt64),
                "float" | "float4" | "float32" | "real" => Ok(DataType::Float32),
                "double" | "float8" | "float64" => Ok(DataType::Float64),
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
    }
}

/// Promote two numeric `DataType`s to a common type for arithmetic.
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
pub(crate) fn numeric_comparison_pivot(
    value: &Value,
    target: DataType,
) -> Option<(Value, Ordering)> {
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
pub(crate) fn row_id_comparison_pivot(value: &Value) -> Option<(u64, Ordering)> {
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
        (Value::Float64(x), DataType::Float32) => Ok(Value::Float32(x as f32)),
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
        (Value::VarChar(s), DataType::Float32) => s
            .trim()
            .parse::<f32>()
            .map(Value::Float32)
            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to FLOAT32"))),
        (Value::VarChar(s), DataType::Float64) => s
            .trim()
            .parse::<f64>()
            .map(Value::Float64)
            .map_err(|_| Error::SqlExec(format!("cannot cast '{s}' to FLOAT64"))),
        (Value::VarChar(s), DataType::Timestamp) => {
            parse_timestamp_micros(&s).map(Value::Timestamp)
        }
        (Value::VarChar(s), DataType::VarBytes) => Ok(Value::VarBytes(s.into_bytes())),
        (Value::VarBytes(b), DataType::VarChar) => String::from_utf8(b)
            .map(Value::VarChar)
            .map_err(|e| Error::SqlExec(format!("invalid UTF-8 casting VARBYTES to VARCHAR: {e}"))),
        (v, DataType::VarChar) => Ok(Value::VarChar(format_value(&v))),

        (v, target) => Err(Error::SqlExec(format!(
            "cannot convert {} to {}",
            v.type_name(),
            target.name()
        ))),
    }
}

pub(crate) fn float_to_integer(value: f64, target: DataType) -> Result<Value> {
    let truncated = value.trunc();
    match target {
        DataType::Int32 if (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&truncated) => {
            Ok(Value::Int32(truncated as i32))
        }
        DataType::Int64 if (i64::MIN as f64..-(i64::MIN as f64)).contains(&truncated) => {
            Ok(Value::Int64(truncated as i64))
        }
        DataType::UInt64 if (0.0..U64_FLOAT_END).contains(&value) => {
            Ok(Value::UInt64(truncated as u64))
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
    }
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
        }
    }
}

/// Extract all rows from an Arrow `RecordBatch` into `out` (appending).
pub fn append_record_batch_rows(batch: &RecordBatch, out: &mut Vec<Vec<Value>>) -> Result<()> {
    #[cfg(test)]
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
