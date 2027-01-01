//! Column-at-a-time vectorized Arrow 60 expression evaluator (`VecExpr`).
//!
//! Preserves `fdb`'s exact SQL semantics:
//! - IEEE-754 `total_cmp` ordering for `Float32` / `Float64` (`-0.0 < +0.0`, NaN ordered by bits)
//! - Exact cross-numeric `SqlNumber` comparisons without precision loss on `i64`/`u64`
//! - Checked integer arithmetic overflow and integer/float division-by-zero errors
//! - Strict SQL 3-valued Kleene NULL logic with active-row short-circuiting for fallible branches
//! - `LIKE` / `ILIKE` on borrowed `StringViewArray` slices, with full Unicode lowercase for `ILIKE`

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::fmt;
use std::sync::Arc;

use arrow_arith::arity::try_binary;
use arrow_arith::boolean::{and_kleene, not, or_kleene};
use arrow_arith::numeric::{add, mul, sub};
use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int32Type, Int64Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, BinaryViewArray, BooleanArray, Datum,
    Float32Array, Float64Array, Int32Array, Int64Array, NullArray, PrimitiveArray, RecordBatch,
    Scalar, StringViewArray, TimestampMicrosecondArray, UInt32Array, UInt64Array, new_empty_array,
    new_null_array,
};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, NullBuffer, ScalarBuffer};
use arrow_ord::cmp;
use arrow_schema::{ArrowError, DataType as ArrowDataType, TimeUnit};
use arrow_select::take;

use crate::error::{Error, Result};
use crate::exec::batch::{
    arrow_type_to_fdb, extract_value_at, has_long_columns, row_long_bytes, value_to_array,
    zero_col_record_batch,
};
use crate::exec::stop;
/// Optional precompiled pattern payload for direct construction of [`VecExpr::Like`].
pub use crate::sql::expr::like::CompiledLike;
use crate::sql::expr::like::LikeMatcher;
use crate::sql::expr::{
    BinaryOp, BoundExpr, ScalarFunc, UnaryOp, collect_bound_chain, eval_abs_scalar,
    eval_arith_scalar, eval_binary_float_math_scalar, eval_floor_ceil_scalar, eval_ln_f64,
    eval_log_base_f64, eval_log2_f64, eval_log10_f64, eval_mod_scalar, eval_power_f64,
    eval_round_trunc_f64, eval_round_trunc_int128, eval_round_trunc_scalar, eval_sign_scalar,
    eval_sqrt_f64, eval_ts_arith_scalar, eval_unary_float_math_scalar, eval_unary_scalar,
    format_expr_literal, like_operator, sql_compare, value_to_f64,
};
use crate::sql::ir::{ColId, ColInfo, MirExpr, collect_mir_chain};
use crate::sql::types::{
    ColumnReader, SqlNumber, bitwise_result_type, check_integral, coerce_value, float_to_f32,
    float_to_integer, format_value, infer_binary_type, infer_unary_type, is_bitwise_integer,
    lossless_common_type, parse_float, parse_timestamp_micros, promote_numeric_type,
    unify_branch_types, value_data_type,
};
use crate::types::{DataType, Value};

/// Intermediate result of vectorized expression evaluation.
#[derive(Debug, Clone)]
pub enum ColumnarValue {
    /// Columnar Arrow array of length `batch.num_rows()`.
    Array(ArrayRef),
    /// Broadcast scalar value (constant literal, parameter, or folded result).
    Scalar(Value),
    /// Exact per-row fallback for heterogeneous runtime expressions, including mixed
    /// branch types consumed by another expression and numeric types that lack a
    /// lossless common Arrow type.
    Dynamic(Vec<Value>),
}

impl ColumnarValue {
    /// Static `fdb::DataType` if uniform and non-null.
    pub fn data_type(&self) -> Option<DataType> {
        match self {
            ColumnarValue::Array(arr) => match arr.data_type() {
                ArrowDataType::Null => None,
                dt => arrow_type_to_fdb(dt).ok(),
            },
            ColumnarValue::Scalar(v) => value_data_type(v),
            ColumnarValue::Dynamic(_) => None,
        }
    }

    /// Extract a single row's `Value` (used for `Dynamic` fallback & diagnostics).
    pub fn value_at(&self, row: usize) -> Result<Value> {
        match self {
            ColumnarValue::Array(arr) => extract_value_at(arr.as_ref(), row),
            ColumnarValue::Scalar(v) => Ok(v.clone()),
            ColumnarValue::Dynamic(vals) => vals
                .get(row)
                .cloned()
                .ok_or_else(|| Error::SqlExec(format!("dynamic row index {row} out of bounds"))),
        }
    }

    /// Materialize into an Arrow `ArrayRef` of `len` rows of `target_type`, which is what the
    /// expression should give. Fails for a float with decimals if that is an integer, see
    /// [`coerce_implicitly`].
    pub fn into_array(self, len: usize, target_type: DataType) -> Result<ArrayRef> {
        if matches!(
            target_type,
            DataType::Int32 | DataType::Int64 | DataType::UInt64
        ) {
            self.check_integral(target_type)?;
        }
        self.cast_into_array(len, target_type)
    }

    fn check_integral(&self, target: DataType) -> Result<()> {
        let check = |value: &Value| match value {
            Value::Float32(x) => check_integral(f64::from(*x), target),
            Value::Float64(x) => check_integral(*x, target),
            _ => Ok(()),
        };
        match self {
            ColumnarValue::Array(arr) => {
                let any = arr.as_any();
                if let Some(a) = any.downcast_ref::<Float64Array>() {
                    (a.iter().flatten()).try_for_each(|x| check_integral(x, target))
                } else if let Some(a) = any.downcast_ref::<Float32Array>() {
                    (a.iter().flatten()).try_for_each(|x| check_integral(f64::from(x), target))
                } else {
                    Ok(())
                }
            }
            ColumnarValue::Scalar(value) => check(value),
            ColumnarValue::Dynamic(values) => values.iter().try_for_each(check),
        }
    }

    /// Like [`Self::into_array`], but convert as an explicit `CAST` does.
    fn cast_into_array(self, len: usize, target_type: DataType) -> Result<ArrayRef> {
        match self {
            ColumnarValue::Array(arr) => {
                if matches!(arr.data_type(), ArrowDataType::Null) {
                    return Ok(new_null_array(&target_type.to_arrow_type(), len));
                }
                if arrow_type_to_fdb(arr.data_type())? == target_type {
                    Ok(arr)
                } else {
                    cast_array(arr.as_ref(), target_type)
                }
            }
            ColumnarValue::Scalar(v) => value_to_array(&v, target_type, len),
            ColumnarValue::Dynamic(vals) => dynamic_values_to_array(&vals, target_type),
        }
    }

    /// Materialize into an Arrow `ArrayRef` using the input's concrete type.
    ///
    /// Dynamic values may widen to a common numeric type when every value can be preserved.
    /// Incompatible types and lossy promotions return `Error::SqlExec`. Untyped NULLs
    /// produce a `NullArray` of `len` rows. To convert to a type, use [`Self::into_array`].
    pub fn into_array_inferred(self, len: usize) -> Result<ArrayRef> {
        match self {
            ColumnarValue::Array(arr) => Ok(arr),
            ColumnarValue::Scalar(Value::Null) => Ok(Arc::new(NullArray::new(len))),
            ColumnarValue::Scalar(v) => {
                let dt = value_data_type(&v).unwrap();
                value_to_array(&v, dt, len)
            }
            ColumnarValue::Dynamic(vals) => dynamic_values_to_inferred_array(&vals, len),
        }
    }

    /// Convert to a nullable 3-valued `BooleanArray` (`Some(true)`, `Some(false)`, `None`),
    /// rejecting non-boolean values with `Error::SqlExec`.
    pub fn into_bool_3vl(self, len: usize) -> Result<BooleanArray> {
        match self {
            ColumnarValue::Array(arr) => match arr.data_type() {
                ArrowDataType::Boolean => {
                    Ok(arr.as_any().downcast_ref::<BooleanArray>().unwrap().clone())
                }
                _ if arr.null_count() == arr.len() || arr.data_type() == &ArrowDataType::Null => {
                    Ok(BooleanArray::new_null(len))
                }
                dt => {
                    let name = arrow_type_to_fdb(dt).map_or("UNKNOWN", DataType::name);
                    Err(Error::SqlExec(format!(
                        "expected boolean expression, got {name}"
                    )))
                }
            },
            ColumnarValue::Scalar(Value::Null) => Ok(BooleanArray::new_null(len)),
            ColumnarValue::Scalar(Value::Bool(b)) => {
                let bb = if b {
                    BooleanBuffer::new_set(len)
                } else {
                    BooleanBuffer::new_unset(len)
                };
                Ok(BooleanArray::new(bb, None))
            }
            ColumnarValue::Scalar(other) => Err(Error::SqlExec(format!(
                "expected boolean expression, got {}",
                other.type_name()
            ))),
            ColumnarValue::Dynamic(vals) => {
                let mut out = Vec::with_capacity(vals.len());
                for v in vals {
                    match v {
                        Value::Null => out.push(None),
                        Value::Bool(b) => out.push(Some(b)),
                        other => {
                            return Err(Error::SqlExec(format!(
                                "expected boolean expression, got {}",
                                other.type_name()
                            )));
                        }
                    }
                }
                Ok(BooleanArray::from(out))
            }
        }
    }

    /// Convert to a non-null filter `BooleanArray` mask where SQL `NULL` becomes `false`.
    pub fn into_bool_mask(self, len: usize) -> Result<BooleanArray> {
        let b3 = self.into_bool_3vl(len)?;
        Ok(bool_3vl_to_mask(&b3))
    }
}

/// The values of consecutive parts of a batch, each with its number of rows.
fn concat_columnar(
    parts: impl Iterator<Item = Result<(ColumnarValue, usize)>>,
) -> Result<ColumnarValue> {
    let parts = parts.collect::<Result<Vec<_>>>()?;
    if let Some((ColumnarValue::Scalar(first), _)) = parts.first()
        && parts
            .iter()
            .all(|(part, _)| matches!(part, ColumnarValue::Scalar(v) if v == first))
    {
        return Ok(ColumnarValue::Scalar(first.clone()));
    }
    // Often some parts are the same value or NULL in all rows, and the others are arrays.
    let mut types = Vec::new();
    for (part, _) in &parts {
        match part {
            ColumnarValue::Array(array) if *array.data_type() == ArrowDataType::Null => {}
            ColumnarValue::Array(_) => types.push(part.data_type()),
            ColumnarValue::Scalar(Value::Null) => {}
            ColumnarValue::Scalar(value) => types.push(value_data_type(value)),
            ColumnarValue::Dynamic(_) => types.push(None),
        }
    }
    types.dedup();
    if types.is_empty() {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if let [Some(data_type)] = types[..] {
        let arrays = parts
            .into_iter()
            .map(|(part, rows)| part.into_array(rows, data_type))
            .collect::<Result<Vec<_>>>()?;
        return Ok(ColumnarValue::Array(stop::concat(&arrays)?));
    }
    let mut values = Vec::with_capacity(parts.iter().map(|(_, rows)| rows).sum());
    for (part, rows) in parts {
        stop::check()?;
        match part {
            ColumnarValue::Dynamic(part) => values.extend(part),
            part => {
                for row in 0..rows {
                    values.push(part.value_at(row)?);
                }
            }
        }
    }
    Ok(ColumnarValue::Dynamic(values))
}

fn bool_3vl_to_mask(arr: &BooleanArray) -> BooleanArray {
    match arr.nulls() {
        None => arr.clone(),
        Some(nulls) => {
            let combined = arr.values() & nulls.inner();
            BooleanArray::new(combined, None)
        }
    }
}

/// Pre-compiled constant non-null `IN (...)` lookup set for fast vectorized membership testing.
///
/// This type is public for direct construction of [`VecExpr::InList`]. Its optional
/// `const_set` field can be `None` to evaluate the list without a lookup set.
#[derive(Debug, Clone)]
pub enum ConstInSet {
    Bool(HashSet<bool>),
    Int32(HashSet<i32>),
    Int64(HashSet<i64>),
    UInt64(HashSet<u64>),
    Timestamp(HashSet<i64>),
    VarChar(HashSet<String>),
    VarBytes(HashSet<Vec<u8>>),
}

impl ConstInSet {
    fn try_compile(list: &[VecExpr]) -> Option<Self> {
        if list.is_empty() {
            return None;
        }
        let mut first_type: Option<DataType> = None;
        for item in list {
            let VecExpr::Literal(v) = item else {
                return None;
            };
            let dt = value_data_type(v)?; // NULL present => cannot use non-null fast set
            match first_type {
                None => first_type = Some(dt),
                Some(prev) if prev != dt => return None,
                _ => {}
            }
        }
        match first_type? {
            DataType::Bool => {
                let mut set = HashSet::with_capacity(list.len());
                for item in list {
                    if let VecExpr::Literal(Value::Bool(v)) = item {
                        set.insert(*v);
                    }
                }
                Some(ConstInSet::Bool(set))
            }
            DataType::Int32 => {
                let mut set = HashSet::with_capacity(list.len());
                for item in list {
                    if let VecExpr::Literal(Value::Int32(v)) = item {
                        set.insert(*v);
                    }
                }
                Some(ConstInSet::Int32(set))
            }
            DataType::Int64 => {
                let mut set = HashSet::with_capacity(list.len());
                for item in list {
                    if let VecExpr::Literal(Value::Int64(v)) = item {
                        set.insert(*v);
                    }
                }
                Some(ConstInSet::Int64(set))
            }
            DataType::UInt64 => {
                let mut set = HashSet::with_capacity(list.len());
                for item in list {
                    if let VecExpr::Literal(Value::UInt64(v)) = item {
                        set.insert(*v);
                    }
                }
                Some(ConstInSet::UInt64(set))
            }
            DataType::Timestamp => {
                let mut set = HashSet::with_capacity(list.len());
                for item in list {
                    if let VecExpr::Literal(Value::Timestamp(v)) = item {
                        set.insert(*v);
                    }
                }
                Some(ConstInSet::Timestamp(set))
            }
            DataType::VarChar => {
                let mut set = HashSet::with_capacity(list.len());
                for item in list {
                    if let VecExpr::Literal(Value::VarChar(v)) = item {
                        set.insert(v.clone());
                    }
                }
                Some(ConstInSet::VarChar(set))
            }
            DataType::VarBytes => {
                let mut set = HashSet::with_capacity(list.len());
                for item in list {
                    if let VecExpr::Literal(Value::VarBytes(v)) = item {
                        set.insert(v.clone());
                    }
                }
                Some(ConstInSet::VarBytes(set))
            }
            // Floats use `total_cmp` / `SqlNumber` with potential cross-numeric inputs;
            // lists use element-wise SQL comparison. Keep both on the general exact comparison path.
            DataType::Float32 | DataType::Float64 | DataType::List { .. } => None,
        }
    }
}

/// Vectorized SQL expression lowered from `MirExpr` or `BoundExpr`.
#[derive(Debug, Clone)]
pub enum VecExpr {
    Column {
        index: usize,
        name: String,
        data_type: DataType,
    },
    Param {
        index: usize,
    },
    Literal(Value),
    Unary {
        op: UnaryOp,
        expr: Box<VecExpr>,
    },
    Binary {
        left: Box<VecExpr>,
        op: BinaryOp,
        right: Box<VecExpr>,
    },
    AndChain(Vec<VecExpr>),
    OrChain(Vec<VecExpr>),
    IsNull(Box<VecExpr>),
    IsNotNull(Box<VecExpr>),
    Between {
        expr: Box<VecExpr>,
        low: Box<VecExpr>,
        high: Box<VecExpr>,
        negated: bool,
    },
    InList {
        expr: Box<VecExpr>,
        list: Vec<VecExpr>,
        negated: bool,
        const_set: Option<ConstInSet>,
    },
    Like {
        expr: Box<VecExpr>,
        pattern: Box<VecExpr>,
        negated: bool,
        case_insensitive: bool,
        const_pattern: Option<CompiledLike>,
    },
    Case {
        operand: Option<Box<VecExpr>>,
        when_then: Vec<(VecExpr, VecExpr)>,
        else_expr: Option<Box<VecExpr>>,
    },
    Cast {
        expr: Box<VecExpr>,
        target: DataType,
    },
    ScalarFunc {
        func: ScalarFunc,
        args: Vec<VecExpr>,
    },
    Udf {
        func: crate::exec::udf::UdfCall,
        args: Vec<VecExpr>,
    },
    /// Opaque compiled form of a composite expression. The other variants can still be
    /// assembled directly. Use [`VecExpr::compile`] to prepare them for repeated evaluation.
    Compiled(Arc<CompiledVecExpr>),
}

/// A composite expression with its static properties computed during compilation.
#[derive(Debug)]
pub struct CompiledVecExpr {
    expr: VecExpr,
    properties: ExprProperties,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BranchTypes {
    Exact,
    LosslessArrow,
}

/// Runtime type on successful evaluation, independently of SQL's type inference hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimeType {
    Null,
    Fixed(DataType),
    Unknown,
}

/// Possible key types across input batches, including the lossless widening
/// available to a CASE or COALESCE result.
#[derive(Clone, Copy)]
pub(crate) enum SortKeyType {
    Null,
    Fixed(DataType),
    LosslessNumeric(DataType),
    Numeric,
    Unknown,
}

impl SortKeyType {
    fn with_branch(self, other: Self) -> Self {
        use SortKeyType::*;

        match (self, other) {
            (Null, ty) | (ty, Null) => ty,
            (Fixed(a), Fixed(b)) if a == b => Fixed(a),
            (Fixed(a) | LosslessNumeric(a), Fixed(b) | LosslessNumeric(b))
                if is_numeric(a) && is_numeric(b) =>
            {
                lossless_common_type(a, b).map_or(Numeric, LosslessNumeric)
            }
            (Numeric, Numeric | LosslessNumeric(_)) | (LosslessNumeric(_), Numeric) => Numeric,
            (Numeric, Fixed(dt)) | (Fixed(dt), Numeric) if is_numeric(dt) => Numeric,
            _ => Unknown,
        }
    }
}

impl RuntimeType {
    fn accepts(self, predicate: impl FnOnce(DataType) -> bool) -> bool {
        match self {
            Self::Null => true,
            Self::Fixed(dt) => predicate(dt),
            Self::Unknown => false,
        }
    }

    fn comparison_is_infallible(self, other: Self) -> bool {
        match (self, other) {
            (Self::Null, _) | (_, Self::Null) => true,
            (Self::Fixed(a), Self::Fixed(b)) => match (a, b) {
                (
                    DataType::List {
                        elem: e1,
                        depth: d1,
                    },
                    DataType::List {
                        elem: e2,
                        depth: d2,
                    },
                ) => d1 == d2 && (e1 == e2 || (e1.is_numeric() && e2.is_numeric())),
                (a, b) => a == b || (is_numeric(a) && is_numeric(b)),
            },
            _ => false,
        }
    }

    fn or_null(self, result_type: DataType) -> Self {
        match self {
            Self::Null => Self::Null,
            _ => Self::Fixed(result_type),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ExprProperties {
    inferred_type: Option<DataType>,
    runtime_type: RuntimeType,
    fallible: bool,
    has_udf: bool,
    // CASE/COALESCE (and a few other operations) may change their output representation
    // when an input row outside the selection is present. Keep that row out of evaluation
    // when its presence could change the types or values assembled for the selected rows.
    batch_dependent: bool,
}

impl ExprProperties {
    const UNKNOWN: Self = Self {
        inferred_type: None,
        runtime_type: RuntimeType::Unknown,
        fallible: true,
        has_udf: false,
        batch_dependent: true,
    };

    const NULL: Self = Self {
        inferred_type: None,
        runtime_type: RuntimeType::Null,
        fallible: false,
        has_udf: false,
        batch_dependent: false,
    };

    fn needs_selection(self) -> bool {
        self.fallible || self.batch_dependent
    }

    fn needs_predicate_selection(self) -> bool {
        self.needs_selection() || !self.runtime_type.accepts(|dt| dt == DataType::Bool)
    }

    fn needs_comparison_selection(self, lhs_type: RuntimeType) -> bool {
        self.needs_selection() || !lhs_type.comparison_is_infallible(self.runtime_type)
    }

    /// Keep a conflict within this list terminal while ignoring children
    /// without a declared type, just as the HIR and MIR do. The runtime
    /// check remains conservative even when inference can give a hint.
    fn branches(mut items: impl Iterator<Item = Self>) -> Self {
        let mut result = items.next().unwrap_or(Self::NULL);
        let mut conflict = false;
        for other in items {
            if !conflict {
                let ty = unify_branch_types([result.inferred_type, other.inferred_type]);
                conflict =
                    ty.is_none() && result.inferred_type.is_some() && other.inferred_type.is_some();
                result.inferred_type = ty;
            }
            result.fallible |= other.fallible;
            result.batch_dependent |=
                other.batch_dependent || result.runtime_type != other.runtime_type;
            result.runtime_type = match (result.runtime_type, other.runtime_type) {
                (RuntimeType::Null, t) | (t, RuntimeType::Null) => t,
                (a, b) if a == b => a,
                _ => RuntimeType::Unknown,
            };
        }
        result
    }
}

// MIR and bound expressions differ in column resolution. Lower their common
// nodes directly, retaining each source's iterative boolean-chain collection.
macro_rules! lower_vec_expr {
    ($expr:expr, $source:ident, $collect_chain:ident, $recurse:expr, $($extra:pat => $extra_res:expr),+ $(,)?) => {{
        let lower = $recurse;
        let mut compiled = match $expr {
            $($extra => $extra_res,)+
            $source::Param { index, .. } => Self::Param { index: *index },
            $source::Literal(v) => Self::Literal(v.clone()),
            $source::Unary { op, expr } => Self::Unary {
                op: *op,
                expr: Box::new(lower(expr)?),
            },
            $source::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let terms = $collect_chain(left, right, *op)
                    .into_iter()
                    .map(&lower)
                    .collect::<std::result::Result<_, _>>()?;
                match op {
                    BinaryOp::And => Self::AndChain(terms),
                    _ => Self::OrChain(terms),
                }
            }
            $source::Binary { left, op, right } => Self::Binary {
                left: Box::new(lower(left)?),
                op: *op,
                right: Box::new(lower(right)?),
            },
            $source::IsNull(expr) => Self::IsNull(Box::new(lower(expr)?)),
            $source::IsNotNull(expr) => Self::IsNotNull(Box::new(lower(expr)?)),
            $source::Between {
                expr,
                low,
                high,
                negated,
            } => Self::Between {
                expr: Box::new(lower(expr)?),
                low: Box::new(lower(low)?),
                high: Box::new(lower(high)?),
                negated: *negated,
            },
            $source::InList {
                expr,
                list,
                negated,
            } => {
                let list = list
                    .iter()
                    .map(&lower)
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let const_set = ConstInSet::try_compile(&list);
                Self::InList {
                    expr: Box::new(lower(expr)?),
                    list,
                    negated: *negated,
                    const_set,
                }
            }
            $source::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => {
                let pattern = lower(pattern)?;
                let const_pattern = match &pattern {
                    Self::Literal(Value::VarChar(text)) => {
                        Some(CompiledLike::compile(text, *case_insensitive))
                    }
                    _ => None,
                };
                Self::Like {
                    expr: Box::new(lower(expr)?),
                    pattern: Box::new(pattern),
                    negated: *negated,
                    case_insensitive: *case_insensitive,
                    const_pattern,
                }
            }
            $source::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let lower_boxed = |expr| lower(expr).map(Box::new);
                Self::Case {
                    operand: operand.as_deref().map(lower_boxed).transpose()?,
                    when_then: when_then
                        .iter()
                        .map(|(when, then)| {
                            lower(when).and_then(|when| lower(then).map(|then| (when, then)))
                        })
                        .collect::<std::result::Result<Vec<_>, _>>()?,
                    else_expr: else_expr.as_deref().map(lower_boxed).transpose()?,
                }
            }
            $source::Cast { expr, target } => Self::Cast {
                expr: Box::new(lower(expr)?),
                target: *target,
            },
            $source::Udf { func, args } => Self::Udf {
                func: func.clone(),
                args: args
                    .iter()
                    .map(&lower)
                    .collect::<std::result::Result<_, _>>()?,
            },
            $source::ScalarFunc { func, args } => Self::ScalarFunc {
                func: *func,
                args: args
                    .iter()
                    .map(&lower)
                    .collect::<std::result::Result<_, _>>()?,
            },
        };
        compiled.cache_properties();
        Ok(compiled)
    }};
}

impl VecExpr {
    /// Compile a `MirExpr` (with `ColId -> slot` mapping) into a `VecExpr`.
    pub fn from_mir(
        expr: &MirExpr,
        col_slots: &BTreeMap<ColId, usize>,
        cols: &[ColInfo],
    ) -> Result<Self> {
        crate::stack::try_guarded(|| Self::from_mir_node(expr, col_slots, cols))
    }

    fn from_mir_node(
        expr: &MirExpr,
        col_slots: &BTreeMap<ColId, usize>,
        cols: &[ColInfo],
    ) -> Result<Self> {
        lower_vec_expr!(expr, MirExpr, collect_mir_chain, |child: &MirExpr| Self::from_mir(child, col_slots, cols),
            MirExpr::Col(c) => {
                let Some(&index) = col_slots.get(c) else {
                    return Err(Error::SqlPlan(format!(
                        "internal error: unresolved ColId {c} during VecExpr lowering"
                    )));
                };
                let info = cols.get(c.0 as usize).ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "internal error: missing column metadata for ColId {c} during VecExpr lowering"
                    ))
                })?;
                Self::Column {
                    index,
                    name: info.name.clone(),
                    data_type: info.data_type,
                }
            },
            MirExpr::Duration(us) => Self::Literal(Value::Int64(*us)),
            // The value has the type already, but only the cast says so.
            MirExpr::Param { index, data_type: Some(target) } => Self::Cast {
                expr: Box::new(Self::Param { index: *index }),
                target: *target,
            },
        )
    }

    /// Compile a positional `BoundExpr` into a `VecExpr`.
    pub fn from_bound(expr: &BoundExpr) -> Self {
        match Self::lower_bound(expr) {
            Ok(compiled) => compiled,
            Err(impossible) => match impossible {},
        }
    }

    fn lower_bound(expr: &BoundExpr) -> std::result::Result<Self, Infallible> {
        lower_vec_expr!(expr, BoundExpr, collect_bound_chain, Self::lower_bound,
            BoundExpr::ColumnRef { index, name, data_type } => Self::Column {
                index: *index,
                name: name.clone(),
                data_type: *data_type,
            },
            BoundExpr::Transition { index, .. } => Self::Param { index: *index }
        )
    }

    /// Prepare a manually assembled expression for repeated evaluation. Compilation is
    /// idempotent and reuses previously compiled subtrees.
    pub fn compile(mut self) -> Self {
        self.compile_in_place();
        self
    }

    fn compile_in_place(&mut self) {
        crate::stack::guarded(|| self.compile_node())
    }

    fn compile_node(&mut self) {
        match self {
            Self::Compiled(_) | Self::Column { .. } | Self::Param { .. } | Self::Literal(_) => {
                return;
            }
            Self::Unary { expr, .. }
            | Self::IsNull(expr)
            | Self::IsNotNull(expr)
            | Self::Cast { expr, .. } => expr.compile_in_place(),
            Self::Binary { left, right, .. }
            | Self::Like {
                expr: left,
                pattern: right,
                ..
            } => {
                left.compile_in_place();
                right.compile_in_place();
            }
            Self::AndChain(terms)
            | Self::OrChain(terms)
            | Self::ScalarFunc { args: terms, .. }
            | Self::Udf { args: terms, .. } => {
                for term in terms {
                    term.compile_in_place();
                }
            }
            Self::Between {
                expr, low, high, ..
            } => {
                expr.compile_in_place();
                low.compile_in_place();
                high.compile_in_place();
            }
            Self::InList { expr, list, .. } => {
                expr.compile_in_place();
                for item in list {
                    item.compile_in_place();
                }
            }
            Self::Case {
                operand,
                when_then,
                else_expr,
            } => {
                if let Some(operand) = operand {
                    operand.compile_in_place();
                }
                for (when, then) in when_then {
                    when.compile_in_place();
                    then.compile_in_place();
                }
                if let Some(else_expr) = else_expr {
                    else_expr.compile_in_place();
                }
            }
        }
        self.cache_properties();
    }

    fn cache_properties(&mut self) {
        if self.known_properties().is_some() {
            return;
        }
        let properties = self.properties();
        let expr = std::mem::replace(self, Self::Literal(Value::Null));
        *self = Self::Compiled(Arc::new(CompiledVecExpr { expr, properties }));
    }

    /// Infer the static `DataType` of this expression if known.
    pub fn inferred_type(&self) -> Option<DataType> {
        self.properties().inferred_type
    }

    /// Only a fixed runtime type can justify skipping active-row coercion checks.
    pub(crate) fn runtime_type(&self) -> Option<DataType> {
        match self.properties().runtime_type {
            RuntimeType::Fixed(dt) => Some(dt),
            _ => None,
        }
    }

    /// The type that the offsets of a `RANGE` need. If the key is always NULL, no offset is ever added
    /// to it, and the declared type is enough.
    pub(crate) fn range_key_type(&self) -> Option<DataType> {
        let properties = self.properties();
        match properties.runtime_type {
            RuntimeType::Fixed(dt) => Some(dt),
            RuntimeType::Null => properties.inferred_type,
            RuntimeType::Unknown => None,
        }
    }

    pub(crate) fn sort_key_type(&self, params: &[Value]) -> SortKeyType {
        use SortKeyType::*;

        match self.properties().runtime_type {
            RuntimeType::Null => return Null,
            RuntimeType::Fixed(dt) => return Fixed(dt),
            RuntimeType::Unknown => {}
        }
        match self {
            Self::Compiled(compiled) => compiled.expr.sort_key_type(params),
            Self::Param { index } => params
                .get(*index)
                .map_or(Unknown, |v| value_data_type(v).map_or(Null, Fixed)),
            Self::Case {
                when_then,
                else_expr,
                ..
            } => when_then
                .iter()
                .map(|(_, expr)| expr)
                .chain(else_expr.as_deref())
                .map(|expr| expr.sort_key_type(params))
                .fold(Null, SortKeyType::with_branch),
            Self::ScalarFunc {
                func: ScalarFunc::Coalesce | ScalarFunc::Greatest | ScalarFunc::Least,
                args,
            } => args
                .iter()
                .map(|expr| expr.sort_key_type(params))
                .fold(Null, SortKeyType::with_branch),
            Self::Binary {
                op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod,
                ..
            } => Numeric,
            Self::Binary {
                op: BinaryOp::TsAdd | BinaryOp::TsSub,
                ..
            } => Fixed(DataType::Timestamp),
            Self::Binary {
                op: BinaryOp::TsDiff,
                ..
            } => Fixed(DataType::Int64),
            Self::Unary {
                op: UnaryOp::Pos | UnaryOp::Neg,
                ..
            }
            | Self::ScalarFunc {
                func:
                    ScalarFunc::Abs
                    | ScalarFunc::Floor
                    | ScalarFunc::Ceil
                    | ScalarFunc::Round
                    | ScalarFunc::Trunc
                    | ScalarFunc::Sign
                    | ScalarFunc::Mod,
                ..
            } => Numeric,
            Self::ScalarFunc {
                func:
                    ScalarFunc::Power
                    | ScalarFunc::Sqrt
                    | ScalarFunc::Cbrt
                    | ScalarFunc::Exp
                    | ScalarFunc::Ln
                    | ScalarFunc::Log10
                    | ScalarFunc::Log2
                    | ScalarFunc::LogBase
                    | ScalarFunc::Pi
                    | ScalarFunc::Degrees
                    | ScalarFunc::Radians,
                ..
            } => Fixed(DataType::Float64),
            Self::ScalarFunc {
                func: ScalarFunc::NullIf,
                args,
            } => match args
                .first()
                .map_or(Unknown, |arg| arg.sort_key_type(params))
            {
                // The NULLIF evaluator preserves the original type of each retained row.
                LosslessNumeric(_) => Numeric,
                ty => ty,
            },
            _ => Unknown,
        }
    }

    /// True when both successful evaluations have fixed, comparable key families.
    pub(crate) fn has_same_fixed_family(&self, other: &Self) -> bool {
        let left = self.properties().runtime_type;
        let right = other.properties().runtime_type;
        matches!(
            (left, right),
            (RuntimeType::Fixed(_), RuntimeType::Fixed(_))
        ) && left.comparison_is_infallible(right)
    }

    /// Conservative check for SQL evaluation errors on a non-empty, schema-compatible batch.
    pub fn is_fallible(&self) -> bool {
        self.properties().fallible
    }

    /// Whether the value depends on the row, for batches with `width` columns.
    #[doc(hidden)]
    pub fn reads_columns(&self, width: usize) -> bool {
        let mut used = vec![false; width];
        self.mark_operands(&mut used);
        used.contains(&true)
    }

    pub(crate) fn has_udf(&self) -> bool {
        self.properties().has_udf
    }

    fn known_properties(&self) -> Option<ExprProperties> {
        let dt = match self {
            Self::Compiled(compiled) => return Some(compiled.properties),
            Self::Column { data_type, .. } => Some(*data_type),
            Self::Literal(value) => value_data_type(value),
            Self::Param { .. } => return Some(ExprProperties::UNKNOWN),
            _ => return None,
        };
        Some(ExprProperties {
            inferred_type: dt,
            runtime_type: dt.map_or(RuntimeType::Null, RuntimeType::Fixed),
            ..ExprProperties::NULL
        })
    }

    pub(crate) fn requires_active_rows(&self) -> bool {
        self.eval_properties().needs_predicate_selection()
    }

    /// Keep positional slots stable when a guarded expression demands only
    /// part of a wide batch. Inactive slots carry bufferless Null arrays.
    fn mark_operands(&self, used: &mut [bool]) {
        match self {
            Self::Compiled(c) => c.expr.mark_operands(used),
            Self::Column { index, .. } => {
                if let Some(slot) = used.get_mut(*index) {
                    *slot = true
                }
            }
            Self::Literal(_) | Self::Param { .. } => {}
            Self::Unary { expr, .. }
            | Self::Cast { expr, .. }
            | Self::IsNull(expr)
            | Self::IsNotNull(expr) => expr.mark_operands(used),
            Self::Binary { left, right, .. }
            | Self::Like {
                expr: left,
                pattern: right,
                ..
            } => {
                left.mark_operands(used);
                right.mark_operands(used);
            }
            Self::AndChain(args)
            | Self::OrChain(args)
            | Self::ScalarFunc { args, .. }
            | Self::Udf { args, .. } => {
                for a in args {
                    a.mark_operands(used);
                }
            }
            Self::Between {
                expr, low, high, ..
            } => {
                expr.mark_operands(used);
                low.mark_operands(used);
                high.mark_operands(used);
            }
            Self::InList { expr, list, .. } => {
                expr.mark_operands(used);
                for e in list {
                    e.mark_operands(used);
                }
            }
            Self::Case {
                operand,
                when_then,
                else_expr,
            } => {
                for e in operand.iter().chain(else_expr) {
                    e.mark_operands(used);
                }
                for (w, t) in when_then {
                    w.mark_operands(used);
                    t.mark_operands(used);
                }
            }
        }
    }

    pub(crate) fn operand_bytes(&self, batch: &RecordBatch, len: usize) -> usize {
        let mut used = vec![false; batch.num_columns()];
        self.mark_operands(&mut used);
        // Indices, plus at most a 16-byte view descriptor and one
        // validity bit per gathered slot. Byte-view payload stays shared.
        used.into_iter()
            .filter(|x| *x)
            .count()
            .saturating_mul(len.saturating_mul(17).saturating_add(128))
            .saturating_add(len.saturating_mul(4))
            .saturating_add(64)
    }

    pub(crate) fn active_operands(
        &self,
        batch: &RecordBatch,
        indices: &UInt32Array,
    ) -> Result<RecordBatch> {
        if batch.num_columns() == 0 {
            return zero_col_record_batch(batch.schema(), indices.len());
        }
        let mut used = vec![false; batch.num_columns()];
        self.mark_operands(&mut used);
        let mut cols = Vec::with_capacity(batch.num_columns());
        for (i, col) in batch.columns().iter().enumerate() {
            let arr = if used[i] {
                take::take(col, indices, None)?
            } else {
                Arc::new(NullArray::new(indices.len())) as ArrayRef
            };
            cols.push((batch.schema_ref().field(i).name(), arr));
        }
        let output = RecordBatch::try_from_iter(cols)?;
        #[cfg(any(test, feature = "test-hooks"))]
        super::profile::transfer("operand_gather", batch, None, &output, None);
        Ok(output)
    }

    fn eval_properties(&self) -> ExprProperties {
        // Uncompiled composites remain supported. Use active rows conservatively, without
        // analyzing their subtrees during evaluation.
        self.known_properties().unwrap_or(ExprProperties::UNKNOWN)
    }

    fn properties(&self) -> ExprProperties {
        self.known_properties().unwrap_or_else(|| self.analyze())
    }

    fn analyze(&self) -> ExprProperties {
        crate::stack::guarded(|| self.analyze_node())
    }

    fn analyze_node(&self) -> ExprProperties {
        use RuntimeType::{Fixed, Null, Unknown};

        let mut has_udf = matches!(self, Self::Udf { .. });
        let mut child_fallible = false;
        let mut child_batch_dependent = false;
        let mut child = |expr: &VecExpr| {
            let properties = expr.properties();
            has_udf |= properties.has_udf;
            child_fallible |= properties.fallible;
            child_batch_dependent |= properties.batch_dependent;
            properties
        };
        let fixed = |dt, fallible| (Some(dt), Fixed(dt), fallible);
        let mut batch_dependent = false;
        let (inferred_type, runtime_type, fallible) = match self {
            Self::Udf { func, args } => {
                for arg in args {
                    child(arg);
                }
                batch_dependent = !func.0.immutable;
                fixed(func.result_type(), true)
            }
            Self::Column { .. } | Self::Param { .. } | Self::Literal(_) | Self::Compiled(_) => {
                unreachable!("only composite expressions require analysis")
            }
            Self::IsNull(expr) | Self::IsNotNull(expr) => {
                child(expr);
                fixed(DataType::Bool, false)
            }
            Self::Unary { op, expr } => {
                let arg = child(expr);
                let rt = arg.runtime_type;
                let inferred = infer_unary_type(*op, || arg.inferred_type);
                match op {
                    UnaryOp::Not => (
                        inferred,
                        rt.or_null(DataType::Bool),
                        !rt.accepts(|dt| dt == DataType::Bool),
                    ),
                    UnaryOp::Pos => (inferred, rt, !rt.accepts(is_numeric)),
                    UnaryOp::BitwiseNot => (inferred, rt, !rt.accepts(is_bitwise_integer)),
                    UnaryOp::Neg => (
                        // The vectorized result type reflects the signed result of UINT64 negation.
                        inferred,
                        match rt {
                            Fixed(dt) => infer_unary_type(*op, || Some(dt)).map_or(Unknown, Fixed),
                            other => other,
                        },
                        !rt.accepts(|dt| matches!(dt, DataType::Float32 | DataType::Float64)),
                    ),
                }
            }
            Self::AndChain(terms) | Self::OrChain(terms) => {
                let mut conversion_can_fail = false;
                for term in terms {
                    conversion_can_fail |=
                        !child(term).runtime_type.accepts(|dt| dt == DataType::Bool);
                }
                fixed(DataType::Bool, conversion_can_fail)
            }
            Self::Binary { left, op, right } => {
                let l = child(left);
                let r = child(right);
                let (lt, rt) = (l.runtime_type, r.runtime_type);
                let inferred = infer_binary_type(*op, || (l.inferred_type, r.inferred_type));
                let (runtime, fallible) = match op {
                    BinaryOp::Add
                    | BinaryOp::Sub
                    | BinaryOp::Mul
                    | BinaryOp::Div
                    | BinaryOp::Mod => {
                        let runtime = match (lt, rt) {
                            (Null, _) | (_, Null) => Null,
                            (Fixed(a), Fixed(b)) => {
                                promote_numeric_type(a, b).map_or(Unknown, Fixed)
                            }
                            _ => Unknown,
                        };
                        (runtime, true)
                    }
                    BinaryOp::TsAdd => {
                        let runtime = match (lt, rt) {
                            (Null, _) | (_, Null) => Null,
                            (Fixed(DataType::Timestamp), Fixed(DataType::Int64))
                            | (Fixed(DataType::Int64), Fixed(DataType::Timestamp)) => {
                                Fixed(DataType::Timestamp)
                            }
                            _ => Unknown,
                        };
                        (runtime, true)
                    }
                    BinaryOp::TsSub => {
                        let runtime = match (lt, rt) {
                            (Null, _) | (_, Null) => Null,
                            (Fixed(DataType::Timestamp), Fixed(DataType::Int64)) => {
                                Fixed(DataType::Timestamp)
                            }
                            _ => Unknown,
                        };
                        (runtime, true)
                    }
                    BinaryOp::TsDiff => {
                        let runtime = match (lt, rt) {
                            (Null, _) | (_, Null) => Null,
                            (Fixed(DataType::Timestamp), Fixed(DataType::Timestamp)) => {
                                Fixed(DataType::Int64)
                            }
                            _ => Unknown,
                        };
                        (runtime, true)
                    }
                    BinaryOp::Concat => (
                        if lt == Null || rt == Null {
                            Null
                        } else {
                            Fixed(DataType::VarChar)
                        },
                        false,
                    ),
                    BinaryOp::And | BinaryOp::Or => (
                        Fixed(DataType::Bool),
                        !lt.accepts(|dt| dt == DataType::Bool)
                            || !rt.accepts(|dt| dt == DataType::Bool),
                    ),
                    BinaryOp::BitwiseAnd
                    | BinaryOp::BitwiseOr
                    | BinaryOp::BitwiseXor
                    | BinaryOp::ShiftLeft
                    | BinaryOp::ShiftRight => {
                        let runtime = match (lt, rt) {
                            (Null, _) | (_, Null) => Null,
                            (Fixed(a), Fixed(b)) => {
                                bitwise_result_type(*op, a, b).map_or(Unknown, Fixed)
                            }
                            _ => Unknown,
                        };
                        // Shifts check their amount and `UINT64` operands check their sign.
                        (runtime, true)
                    }
                    _ => (Fixed(DataType::Bool), !lt.comparison_is_infallible(rt)),
                };
                (inferred, runtime, fallible)
            }
            Self::Between {
                expr, low, high, ..
            } => {
                let expr_type = child(expr).runtime_type;
                let low_type = child(low).runtime_type;
                let high_type = child(high).runtime_type;
                fixed(
                    DataType::Bool,
                    !expr_type.comparison_is_infallible(low_type)
                        || !expr_type.comparison_is_infallible(high_type),
                )
            }
            Self::InList { expr, list, .. } => {
                let lhs = child(expr).runtime_type;
                let mut comparison_can_fail = false;
                for item in list {
                    comparison_can_fail |= !lhs.comparison_is_infallible(child(item).runtime_type);
                }
                (
                    Some(DataType::Bool),
                    lhs.or_null(DataType::Bool),
                    comparison_can_fail,
                )
            }
            Self::Like { expr, pattern, .. } => {
                let lhs = child(expr).runtime_type;
                let rhs = child(pattern).runtime_type;
                fixed(
                    DataType::Bool,
                    lhs != Null
                        && rhs != Null
                        && (!lhs.accepts(|dt| dt == DataType::VarChar)
                            || !rhs.accepts(|dt| dt == DataType::VarChar)),
                )
            }
            Self::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let operand_type = operand.as_deref().map(|op| child(op).runtime_type);
                let mut condition_can_fail = false;
                for (when, _) in when_then {
                    let when_type = child(when).runtime_type;
                    condition_can_fail |= match operand_type {
                        Some(lhs) => !lhs.comparison_is_infallible(when_type),
                        None => !when_type.accepts(|dt| dt == DataType::Bool),
                    };
                }
                let result = ExprProperties::branches(
                    when_then
                        .iter()
                        .map(|(_, then)| then)
                        .chain(else_expr.as_deref())
                        .map(&mut child),
                );
                batch_dependent = result.batch_dependent;
                (
                    result.inferred_type,
                    result.runtime_type,
                    condition_can_fail,
                )
            }
            Self::Cast { expr, target } => {
                let rt = child(expr).runtime_type;
                // `FLOAT64` has a value for every number.
                let widens =
                    |dt| *target == DataType::Float64 && promote_numeric_type(dt, dt).is_some();
                (
                    Some(*target),
                    rt.or_null(*target),
                    !rt.accepts(|dt| dt == *target || widens(dt)),
                )
            }
            Self::ScalarFunc {
                func: ScalarFunc::Coalesce,
                args,
            } => {
                let result = ExprProperties::branches(args.iter().map(&mut child));
                batch_dependent = result.batch_dependent;
                (result.inferred_type, result.runtime_type, false)
            }
            Self::ScalarFunc {
                func: ScalarFunc::Greatest | ScalarFunc::Least,
                args,
            } => {
                let valid_arity = !args.is_empty();
                let arg_props: Vec<ExprProperties> = args.iter().map(&mut child).collect();
                let mut cmp_fallible = !valid_arity;
                for i in 0..arg_props.len() {
                    for j in (i + 1)..arg_props.len() {
                        if !arg_props[i]
                            .runtime_type
                            .comparison_is_infallible(arg_props[j].runtime_type)
                        {
                            cmp_fallible = true;
                        }
                    }
                }
                let result = ExprProperties::branches(arg_props.into_iter());
                batch_dependent = result.batch_dependent;
                (result.inferred_type, result.runtime_type, cmp_fallible)
            }
            Self::ScalarFunc {
                func: ScalarFunc::Concat,
                args,
            } => {
                for arg in args {
                    child(arg);
                }
                fixed(DataType::VarChar, false)
            }
            Self::ScalarFunc {
                func: ScalarFunc::Pi | ScalarFunc::Random,
                args,
            } => {
                for arg in args {
                    child(arg);
                }
                fixed(DataType::Float64, !args.is_empty())
            }
            Self::ScalarFunc {
                func: ScalarFunc::Hash64,
                args,
            } => {
                for arg in args {
                    child(arg);
                }
                fixed(DataType::UInt64, args.is_empty())
            }
            Self::ScalarFunc { func, args } => {
                let arg_props: Vec<ExprProperties> = args.iter().map(&mut child).collect();
                let first = arg_props
                    .first()
                    .copied()
                    .unwrap_or(ExprProperties::UNKNOWN);
                let rt = first.runtime_type;
                let valid_arity = scalar_func_has_valid_arity(*func, args.len());
                let inferred = func.inferred_type(arg_props.iter().map(|p| p.inferred_type));
                match func {
                    ScalarFunc::Lower | ScalarFunc::Upper | ScalarFunc::Trim => (
                        inferred,
                        rt.or_null(DataType::VarChar),
                        !valid_arity || !rt.accepts(|dt| dt == DataType::VarChar),
                    ),
                    ScalarFunc::Length => (
                        inferred,
                        rt.or_null(DataType::Int64),
                        !valid_arity
                            || !rt
                                .accepts(|dt| matches!(dt, DataType::VarChar | DataType::VarBytes)),
                    ),
                    ScalarFunc::Abs => (
                        inferred,
                        rt,
                        !valid_arity
                            || !rt.accepts(|dt| {
                                matches!(
                                    dt,
                                    DataType::Float32 | DataType::Float64 | DataType::UInt64
                                )
                            }),
                    ),
                    ScalarFunc::Floor | ScalarFunc::Ceil | ScalarFunc::Sign => {
                        (inferred, rt, !valid_arity || !rt.accepts(is_numeric))
                    }
                    ScalarFunc::BitCount => (
                        inferred,
                        rt.or_null(DataType::Int64),
                        !valid_arity || !rt.accepts(is_bitwise_integer),
                    ),
                    ScalarFunc::Round | ScalarFunc::Trunc => {
                        let scale_rt = arg_props.get(1).map(|p| p.runtime_type);
                        let runtime = match scale_rt {
                            Some(Null) => Null,
                            _ => rt,
                        };
                        let is_fallible = !valid_arity
                            || (rt != Null && !matches!(scale_rt, Some(Null)))
                                && (!rt.accepts(is_numeric)
                                    || scale_rt.is_some_and(|st| {
                                        !st.accepts(|dt| {
                                            matches!(dt, DataType::Int32 | DataType::Int64)
                                        }) || (*func == ScalarFunc::Round
                                            && !rt.accepts(|dt| {
                                                matches!(dt, DataType::Float32 | DataType::Float64)
                                            }))
                                    }));
                        (inferred, runtime, is_fallible)
                    }
                    ScalarFunc::Cbrt
                    | ScalarFunc::Exp
                    | ScalarFunc::Degrees
                    | ScalarFunc::Radians => (
                        inferred,
                        rt.or_null(DataType::Float64),
                        !valid_arity || !rt.accepts(is_numeric),
                    ),
                    ScalarFunc::Sqrt | ScalarFunc::Ln | ScalarFunc::Log10 | ScalarFunc::Log2 => (
                        inferred,
                        rt.or_null(DataType::Float64),
                        !valid_arity || rt != Null,
                    ),
                    ScalarFunc::Power | ScalarFunc::LogBase => {
                        let rhs = arg_props.get(1).copied().unwrap_or(ExprProperties::UNKNOWN);
                        let runtime = match (rt, rhs.runtime_type) {
                            (Null, _) | (_, Null) => Null,
                            (Fixed(_), Fixed(_)) => Fixed(DataType::Float64),
                            _ => Unknown,
                        };
                        (
                            inferred,
                            runtime,
                            !valid_arity || (rt != Null && rhs.runtime_type != Null),
                        )
                    }
                    ScalarFunc::Mod => {
                        let rhs = arg_props.get(1).copied().unwrap_or(ExprProperties::UNKNOWN);
                        let runtime = match (rt, rhs.runtime_type) {
                            (Null, _) | (_, Null) => Null,
                            (Fixed(a), Fixed(b)) => {
                                promote_numeric_type(a, b).map_or(Unknown, Fixed)
                            }
                            _ => Unknown,
                        };
                        (
                            inferred,
                            runtime,
                            !valid_arity || (rt != Null && rhs.runtime_type != Null),
                        )
                    }
                    ScalarFunc::NullIf => {
                        let rhs = arg_props.get(1).copied().unwrap_or(ExprProperties::UNKNOWN);
                        // All-equal batches can produce untyped NULL even when the first argument
                        // has a concrete type.
                        batch_dependent = rt != Null;
                        (
                            inferred,
                            rt,
                            !valid_arity || !rt.comparison_is_infallible(rhs.runtime_type),
                        )
                    }
                    ScalarFunc::Substring => {
                        batch_dependent = true;
                        (inferred, Fixed(DataType::VarChar), true)
                    }
                    ScalarFunc::MakeArray(dt) => (Some(*dt), Fixed(*dt), true),
                    ScalarFunc::ArrayCat
                    | ScalarFunc::ArrayAppend
                    | ScalarFunc::ArrayPrepend
                    | ScalarFunc::ArrayIndex
                    | ScalarFunc::ArraySlice
                    | ScalarFunc::Cardinality
                    | ScalarFunc::ArrayDistinct
                    | ScalarFunc::ArraySort
                    | ScalarFunc::Ntile
                    | ScalarFunc::RowKey
                    | ScalarFunc::RowText
                    | ScalarFunc::ArrayLength
                    | ScalarFunc::ArrayPosition
                    | ScalarFunc::ArrayContains
                    | ScalarFunc::ArrayContainsAll
                    | ScalarFunc::ArrayContainedBy
                    | ScalarFunc::ArrayOverlap
                    | ScalarFunc::ArrayAny(_)
                    | ScalarFunc::ArrayAll(_) => (inferred, inferred.map_or(Unknown, Fixed), true),
                    ScalarFunc::SetSeed => (Some(DataType::Bool), Null, true),
                    ScalarFunc::Coalesce
                    | ScalarFunc::Concat
                    | ScalarFunc::Greatest
                    | ScalarFunc::Least
                    | ScalarFunc::Pi
                    | ScalarFunc::Random
                    | ScalarFunc::Hash64 => unreachable!(),
                }
            }
        };
        ExprProperties {
            inferred_type,
            runtime_type,
            has_udf,
            fallible: child_fallible || fallible,
            batch_dependent: child_batch_dependent || batch_dependent || runtime_type == Unknown,
        }
    }

    /// Evaluate over `batch` and `params`, returning a `ColumnarValue`.
    ///
    /// On a 0-row batch, returns an empty result immediately without evaluating fallible ops
    /// (matching SQL row-by-row semantics on empty tables).
    pub fn eval(&self, batch: &RecordBatch, params: &[Value]) -> Result<ColumnarValue> {
        let len = batch.num_rows();
        if len == 0 {
            return Ok(match self.inferred_type() {
                Some(dt) => ColumnarValue::Array(new_empty_array(&dt.to_arrow_type())),
                None => ColumnarValue::Dynamic(Vec::new()),
            });
        }
        if let Some(parts) = self.stoppable_parts(batch) {
            return self.eval_parts(parts, params, BranchTypes::LosslessArrow);
        }
        self.eval_with_branch_types(batch, params, BranchTypes::LosslessArrow)
    }

    /// Evaluate and coerce into an Arrow `ArrayRef` of `target_type` with `batch.num_rows()` rows.
    pub fn eval_array(
        &self,
        batch: &RecordBatch,
        params: &[Value],
        target_type: DataType,
    ) -> Result<ArrayRef> {
        let len = batch.num_rows();
        if len == 0 {
            return Ok(new_empty_array(&target_type.to_arrow_type()));
        }
        if let Some(parts) = self.stoppable_parts(batch) {
            let mut start = 0;
            let parts = parts
                .iter()
                .map(|part| {
                    let result = self
                        .eval_array(part, params, target_type)
                        .map_err(|e| super::udf::map_row(e, |i| start + i))?;
                    start += part.num_rows();
                    Ok(result)
                })
                .collect::<Result<Vec<_>>>()?;
            return stop::concat(&parts);
        }
        self.eval_with_branch_types(batch, params, BranchTypes::Exact)?
            .into_array(len, target_type)
    }

    /// Evaluate as a non-null filter `BooleanArray` (`NULL` treated as `false`).
    pub fn eval_bool_mask(&self, batch: &RecordBatch, params: &[Value]) -> Result<BooleanArray> {
        let len = batch.num_rows();
        if len == 0 {
            return Ok(BooleanArray::from(Vec::<bool>::new()));
        }
        if let Some(parts) = self.stoppable_parts(batch) {
            let mut start = 0;
            let parts = parts
                .iter()
                .map(|part| {
                    let result = self
                        .eval_bool_mask(part, params)
                        .map_err(|e| super::udf::map_row(e, |i| start + i))?;
                    start += part.num_rows();
                    Ok(Arc::new(result) as ArrayRef)
                })
                .collect::<Result<Vec<_>>>()?;
            return Ok(stop::concat(&parts)?.as_boolean().clone());
        }
        self.eval_with_branch_types(batch, params, BranchTypes::Exact)?
            .into_bool_mask(len)
    }

    /// Evaluate as a nullable 3-valued `BooleanArray` (`Some(true)`, `Some(false)`, `None`).
    pub fn eval_bool_3vl(&self, batch: &RecordBatch, params: &[Value]) -> Result<BooleanArray> {
        let len = batch.num_rows();
        if len == 0 {
            return Ok(BooleanArray::from(Vec::<Option<bool>>::new()));
        }
        self.eval_non_empty(batch, params)?.into_bool_3vl(len)
    }

    /// Return a compact branch result. For a strict call over plain operands,
    /// pack the selected lanes from the original buffers without a gather per
    /// argument. Composite operands can themselves fail, so narrow those first.
    pub(crate) fn eval_selected(
        &self,
        batch: &RecordBatch,
        params: &[Value],
        indices: &[u32],
    ) -> Result<ColumnarValue> {
        let expr = match self {
            Self::Compiled(c) => &c.expr,
            other => other,
        };
        if let Self::Udf { func, args } = expr
            && args.iter().all(|a| {
                matches!(
                    a,
                    Self::Column { .. } | Self::Literal(_) | Self::Param { .. }
                )
            })
        {
            let result = eval_udf(
                func,
                args,
                batch,
                params,
                super::udf::ActiveRows::Selected(indices),
            )?;
            return take_columnar_value(&result, indices);
        }
        let sub = take_sub_batch(self, batch, indices)?;
        self.eval_non_empty(&sub, params)
            .map_err(|e| super::udf::map_row(e, |i| indices[i] as usize))
    }

    pub(crate) fn eval_non_empty(
        &self,
        batch: &RecordBatch,
        params: &[Value],
    ) -> Result<ColumnarValue> {
        if let Some(parts) = self.stoppable_parts(batch) {
            return self.eval_parts(parts, params, BranchTypes::Exact);
        }
        self.eval_with_branch_types(batch, params, BranchTypes::Exact)
    }

    fn eval_parts(
        &self,
        parts: Vec<RecordBatch>,
        params: &[Value],
        branch_types: BranchTypes,
    ) -> Result<ColumnarValue> {
        let mut start = 0;
        concat_columnar(parts.into_iter().map(|part| {
            let value = self
                .eval_with_branch_types(&part, params, branch_types)
                .map_err(|e| super::udf::map_row(e, |i| start + i))?;
            start += part.num_rows();
            Ok((value, part.num_rows()))
        }))
    }

    /// Parts of `batch` to evaluate one after the other, so that this ends soon if the thread is
    /// [stopped](crate::exec::stop) while there are many rows, or long texts or arrays. `None` if
    /// the whole batch is evaluated at once.
    pub(crate) fn stoppable_parts(&self, batch: &RecordBatch) -> Option<Vec<RecordBatch>> {
        /// Bytes that a slow function handles in a few milliseconds.
        const PART: usize = 256 * 1024;
        /// The same for short values.
        const ROWS: usize = 16 * 1024;
        let trivial = matches!(
            self,
            Self::Column { .. } | Self::Literal(_) | Self::Param { .. }
        );
        let rows = batch.num_rows();
        if trivial || rows <= 1 || !stop::is_polling() {
            return None;
        }
        let long = has_long_columns(batch);
        let row_bytes = |row| row_long_bytes(batch, row);
        if rows <= ROWS && (!long || (0..rows).map(row_bytes).sum::<usize>() <= PART) {
            return None;
        }
        let mut parts = Vec::new();
        let (mut start, mut bytes) = (0, 0);
        if !long {
            let starts = (0..rows).step_by(ROWS);
            parts.extend(starts.map(|start| batch.slice(start, ROWS.min(rows - start))));
            return Some(parts);
        }
        for row in 0..rows {
            let more = row_bytes(row);
            // A part has one row, or at most `PART` bytes and `ROWS` rows, so it is not split again.
            if row > start && (bytes + more > PART || row - start == ROWS) {
                parts.push(batch.slice(start, row - start));
                (start, bytes) = (row, 0);
            }
            bytes += more;
        }
        parts.push(batch.slice(start, rows - start));
        Some(parts)
    }

    fn eval_with_branch_types(
        &self,
        batch: &RecordBatch,
        params: &[Value],
        branch_types: BranchTypes,
    ) -> Result<ColumnarValue> {
        stop::check()?;
        crate::stack::try_guarded(|| self.eval_node(batch, params, branch_types))
    }

    fn eval_node(
        &self,
        batch: &RecordBatch,
        params: &[Value],
        branch_types: BranchTypes,
    ) -> Result<ColumnarValue> {
        let len = batch.num_rows();
        // Only the root can widen branch results. Children keep their per-row types for
        // operations such as checked arithmetic, whose semantics depend on those types.
        match self {
            VecExpr::Compiled(compiled) => {
                compiled
                    .expr
                    .eval_with_branch_types(batch, params, branch_types)
            }
            VecExpr::Column { index, .. } => {
                let col = batch
                    .columns()
                    .get(*index)
                    .ok_or_else(|| Error::SqlExec(format!("column index {index} out of bounds")))?;
                Ok(ColumnarValue::Array(Arc::clone(col)))
            }
            VecExpr::Param { index } => {
                let v = params.get(*index).cloned().ok_or_else(|| {
                    Error::SqlExec(format!("missing SQL parameter ${}", index + 1))
                })?;
                Ok(ColumnarValue::Scalar(v))
            }
            VecExpr::Literal(v) => Ok(ColumnarValue::Scalar(v.clone())),
            VecExpr::Unary { op, expr } => {
                let val = expr.eval_non_empty(batch, params)?;
                eval_unary(*op, val)
            }
            VecExpr::AndChain(terms) => eval_bool_chain(terms, false, batch, params),
            VecExpr::OrChain(terms) => eval_bool_chain(terms, true, batch, params),
            VecExpr::Binary { left, op, right } => match op {
                BinaryOp::And | BinaryOp::Or => eval_bool_chain(
                    [left.as_ref(), right.as_ref()],
                    *op == BinaryOp::Or,
                    batch,
                    params,
                ),
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                    let lv = left.eval_non_empty(batch, params)?;
                    let rv = right.eval_non_empty(batch, params)?;
                    eval_binary_arith(lv, *op, rv, len)
                }
                BinaryOp::TsAdd | BinaryOp::TsSub | BinaryOp::TsDiff => {
                    let lv = left.eval_non_empty(batch, params)?;
                    let rv = right.eval_non_empty(batch, params)?;
                    eval_binary_ts_arith(lv, *op, rv, len)
                }
                BinaryOp::BitwiseAnd
                | BinaryOp::BitwiseOr
                | BinaryOp::BitwiseXor
                | BinaryOp::ShiftLeft
                | BinaryOp::ShiftRight => {
                    let lv = left.eval_non_empty(batch, params)?;
                    let rv = right.eval_non_empty(batch, params)?;
                    bitwise::eval_binary_bitwise(lv, *op, rv, len)
                }
                BinaryOp::Eq
                | BinaryOp::Ne
                | BinaryOp::Lt
                | BinaryOp::Le
                | BinaryOp::Gt
                | BinaryOp::Ge
                | BinaryOp::IsDistinctFrom
                | BinaryOp::IsNotDistinctFrom => {
                    let lv = left.eval_non_empty(batch, params)?;
                    let rv = right.eval_non_empty(batch, params)?;
                    let res = eval_binary_cmp(&lv, *op, &rv, len)?;
                    Ok(ColumnarValue::Array(Arc::new(res)))
                }
                BinaryOp::Concat => {
                    let lv = left.eval_non_empty(batch, params)?;
                    let rv = right.eval_non_empty(batch, params)?;
                    eval_binary_concat(&lv, &rv, len)
                }
            },
            VecExpr::IsNull(e) => {
                let val = e.eval_non_empty(batch, params)?;
                Ok(eval_is_null(&val, len, false))
            }
            VecExpr::IsNotNull(e) => {
                let val = e.eval_non_empty(batch, params)?;
                Ok(eval_is_null(&val, len, true))
            }
            VecExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let v = expr.eval_non_empty(batch, params)?;
                let lo = low.eval_non_empty(batch, params)?;
                let hi = high.eval_non_empty(batch, params)?;
                let ge_lo = eval_binary_cmp(&v, BinaryOp::Ge, &lo, len)?;
                let le_hi = eval_binary_cmp(&v, BinaryOp::Le, &hi, len)?;
                let between = and_kleene(&ge_lo, &le_hi)?;
                let res = if *negated { not(&between)? } else { between };
                Ok(ColumnarValue::Array(Arc::new(res)))
            }
            VecExpr::InList {
                expr,
                list,
                negated,
                const_set,
            } => eval_in_list(expr, list, *negated, const_set.as_ref(), batch, params),
            VecExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
                const_pattern,
            } => eval_like(
                expr,
                pattern,
                *negated,
                *case_insensitive,
                const_pattern.as_ref(),
                batch,
                params,
            ),
            VecExpr::Case {
                operand,
                when_then,
                else_expr,
            } => eval_case(
                operand.as_deref(),
                when_then,
                else_expr.as_deref(),
                batch,
                params,
                branch_types,
            ),
            VecExpr::Cast { expr, target } => {
                let val = expr.eval_non_empty(batch, params)?;
                eval_cast(val, *target)
            }
            VecExpr::Udf { func, args } => {
                eval_udf(func, args, batch, params, super::udf::ActiveRows::All)
            }
            VecExpr::ScalarFunc { func, args } => {
                eval_scalar_func(*func, args, batch, params, branch_types)
            }
        }
    }
}

fn eval_udf(
    func: &super::udf::UdfCall,
    args: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
    active: super::udf::ActiveRows<'_>,
) -> Result<ColumnarValue> {
    let rows = batch.num_rows();
    func.check_arity(args.len())?;
    let arguments = args
        .iter()
        .zip(func.0.signature.parameters())
        .map(|(arg, ty)| {
            let value = arg.eval_non_empty(batch, params)?;
            // CASE and COALESCE preserve exact per-row types internally.
            let target = ty.to_data_type();
            if value.data_type() == Some(target) {
                Ok(value)
            } else {
                eval_cast(value, target)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    func.0
        .call(rows, &arguments, active)
        .map(ColumnarValue::Array)
}

impl fmt::Display for VecExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            VecExpr::Compiled(compiled) => fmt::Display::fmt(&compiled.expr, f),
            VecExpr::Column { name, .. } => write!(f, "{name}"),
            VecExpr::Param { index } => write!(f, "${}", index + 1),
            VecExpr::Literal(v) => format_expr_literal(f, v),
            VecExpr::Unary { op, expr } => op.format(f, expr),
            VecExpr::AndChain(terms) | VecExpr::OrChain(terms) => {
                let op = if matches!(self, VecExpr::AndChain(_)) {
                    BinaryOp::And
                } else {
                    BinaryOp::Or
                };
                let symbol = op.symbol();
                write!(f, "(")?;
                for (i, term) in terms.iter().enumerate() {
                    if i > 0 {
                        write!(f, " {symbol} ")?;
                    }
                    write!(f, "{term}")?;
                }
                write!(f, ")")
            }
            VecExpr::Binary { left, op, right } => write!(f, "({left} {} {right})", op.symbol()),
            VecExpr::IsNull(e) => write!(f, "({e} IS NULL)"),
            VecExpr::IsNotNull(e) => write!(f, "({e} IS NOT NULL)"),
            VecExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                if *negated {
                    write!(f, "({expr} NOT BETWEEN {low} AND {high})")
                } else {
                    write!(f, "({expr} BETWEEN {low} AND {high})")
                }
            }
            VecExpr::InList {
                expr,
                list,
                negated,
                ..
            } => {
                let items: Vec<String> = list.iter().map(ToString::to_string).collect();
                if *negated {
                    write!(f, "({expr} NOT IN ({}))", items.join(", "))
                } else {
                    write!(f, "({expr} IN ({}))", items.join(", "))
                }
            }
            VecExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
                ..
            } => {
                let kw = like_operator(*negated, *case_insensitive);
                write!(f, "({expr} {kw} {pattern})")
            }
            VecExpr::Case { .. } => write!(f, "CASE ... END"),
            VecExpr::Cast { expr, target } => write!(f, "CAST({expr} AS {})", target.name()),
            VecExpr::Udf { func, args } => {
                let items: Vec<String> = args.iter().map(ToString::to_string).collect();
                write!(f, "{func:?}({})", items.join(", "))
            }
            VecExpr::ScalarFunc { func, args } => {
                let items: Vec<String> = args.iter().map(ToString::to_string).collect();
                write!(f, "{func:?}({})", items.join(", "))
            }
        }
    }
}

mod array;
use array::*;
mod binary;
mod bitwise;
use binary::*;
mod predicates;
use predicates::*;
mod branches;
use branches::*;
mod scalar;
pub(crate) use scalar::*;
#[cfg(test)]
mod tests;
