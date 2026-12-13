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
    arrow_type_to_fdb, extract_value_at, value_to_array, zero_col_record_batch,
};
/// Optional precompiled pattern payload for direct construction of [`VecExpr::Like`].
pub use crate::sql::expr::like::CompiledLike;
use crate::sql::expr::like::LikeMatcher;
use crate::sql::expr::{
    BinaryOp, BoundExpr, ScalarFunc, UnaryOp, collect_bound_chain, eval_abs_scalar,
    eval_arith_scalar, eval_unary_scalar, format_expr_literal, like_operator, sql_compare,
};
use crate::sql::ir::{ColId, ColInfo, MirExpr, collect_mir_chain};
use crate::sql::types::{
    ColumnReader, SqlNumber, coerce_value, float_to_integer, format_value, parse_timestamp_micros,
    promote_numeric_type, value_data_type,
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

    /// Materialize into an Arrow `ArrayRef` of `len` rows coerced to `target_type`.
    pub fn into_array(self, len: usize, target_type: DataType) -> Result<ArrayRef> {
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
    /// produce a `NullArray` of `len` rows. To allow explicit coercion, use [`Self::into_array`].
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

/// Convert a nullable 3-valued `BooleanArray` into a non-null filter mask (`NULL -> false`).
#[inline]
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
            // keep floats on the general exact comparison path.
            DataType::Float32 | DataType::Float64 => None,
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
            (Self::Fixed(a), Self::Fixed(b)) => a == b || (is_numeric(a) && is_numeric(b)),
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
        batch_dependent: true,
    };

    const NULL: Self = Self {
        inferred_type: None,
        runtime_type: RuntimeType::Null,
        fallible: false,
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

    fn with_branch(mut self, other: Self) -> Self {
        self.inferred_type = self.inferred_type.or(other.inferred_type);
        self.fallible |= other.fallible;
        self.batch_dependent |= other.batch_dependent || self.runtime_type != other.runtime_type;
        self.runtime_type = match (self.runtime_type, other.runtime_type) {
            (RuntimeType::Null, t) | (t, RuntimeType::Null) => t,
            (a, b) if a == b => a,
            _ => RuntimeType::Unknown,
        };
        self
    }
}

// MIR and bound expressions differ in column resolution. Lower their common
// nodes directly, retaining each source's iterative boolean-chain collection.
macro_rules! lower_vec_expr {
    ($expr:expr, $source:ident, $collect_chain:ident, $recurse:expr, $column:pat => $resolve:expr) => {{
        let lower = $recurse;
        let mut compiled = match $expr {
            $column => $resolve,
            $source::Param { index } => Self::Param { index: *index },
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
            }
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
            }
        )
    }

    /// Prepare a manually assembled expression for repeated evaluation. Compilation is
    /// idempotent and reuses previously compiled subtrees.
    pub fn compile(mut self) -> Self {
        self.compile_in_place();
        self
    }

    fn compile_in_place(&mut self) {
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
            Self::AndChain(terms) | Self::OrChain(terms) | Self::ScalarFunc { args: terms, .. } => {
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
                func: ScalarFunc::Coalesce,
                args,
            } => args
                .iter()
                .map(|expr| expr.sort_key_type(params))
                .fold(Null, SortKeyType::with_branch),
            Self::Binary {
                op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod,
                ..
            } => Numeric,
            Self::Unary {
                op: UnaryOp::Pos | UnaryOp::Neg,
                ..
            }
            | Self::ScalarFunc {
                func: ScalarFunc::Abs,
                ..
            } => Numeric,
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

    fn eval_properties(&self) -> ExprProperties {
        // Uncompiled composites remain supported. Use active rows conservatively, without
        // analyzing their subtrees during evaluation.
        self.known_properties().unwrap_or(ExprProperties::UNKNOWN)
    }

    fn properties(&self) -> ExprProperties {
        self.known_properties().unwrap_or_else(|| self.analyze())
    }

    fn analyze(&self) -> ExprProperties {
        use RuntimeType::{Fixed, Null, Unknown};

        let mut child_fallible = false;
        let mut child_batch_dependent = false;
        let mut child = |expr: &VecExpr| {
            let properties = expr.properties();
            child_fallible |= properties.fallible;
            child_batch_dependent |= properties.batch_dependent;
            properties
        };
        let fixed = |dt, fallible| (Some(dt), Fixed(dt), fallible);
        let mut batch_dependent = false;
        let (inferred_type, runtime_type, fallible) = match self {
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
                let inferred = op.inferred_type(|| arg.inferred_type);
                match op {
                    UnaryOp::Not => (
                        inferred,
                        rt.or_null(DataType::Bool),
                        !rt.accepts(|dt| dt == DataType::Bool),
                    ),
                    UnaryOp::Pos => (inferred, rt, !rt.accepts(is_numeric)),
                    UnaryOp::Neg => (
                        // The vectorized result type reflects the signed result of UINT64 negation.
                        inferred.map(negated_type),
                        match rt {
                            Fixed(dt) => Fixed(negated_type(dt)),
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
                let inferred = op.inferred_type(|| (l.inferred_type, r.inferred_type));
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
                let mut result: Option<ExprProperties> = None;
                for (when, then) in when_then {
                    let when_type = child(when).runtime_type;
                    condition_can_fail |= match operand_type {
                        Some(lhs) => !lhs.comparison_is_infallible(when_type),
                        None => !when_type.accepts(|dt| dt == DataType::Bool),
                    };
                    let then = child(then);
                    result = Some(result.map_or(then, |prev| prev.with_branch(then)));
                }
                let fallback = else_expr
                    .as_deref()
                    .map_or(ExprProperties::NULL, &mut child);
                let result = result.map_or(fallback, |prev| prev.with_branch(fallback));
                batch_dependent = result.batch_dependent;
                (
                    result.inferred_type,
                    result.runtime_type,
                    condition_can_fail,
                )
            }
            Self::Cast { expr, target } => {
                let rt = child(expr).runtime_type;
                (
                    Some(*target),
                    rt.or_null(*target),
                    !rt.accepts(|dt| dt == *target),
                )
            }
            Self::ScalarFunc {
                func: ScalarFunc::Coalesce,
                args,
            } => {
                let result = args
                    .iter()
                    .map(&mut child)
                    .fold(ExprProperties::NULL, ExprProperties::with_branch);
                batch_dependent = result.batch_dependent;
                (result.inferred_type, result.runtime_type, false)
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
            Self::ScalarFunc { func, args } => {
                let first = args.first().map_or(ExprProperties::UNKNOWN, &mut child);
                let rt = first.runtime_type;
                let valid_arity = scalar_func_has_valid_arity(*func, args.len());
                let inferred = func.inferred_type(std::iter::once(first.inferred_type));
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
                    ScalarFunc::NullIf => {
                        let rhs = args.get(1).map_or(ExprProperties::UNKNOWN, &mut child);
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
                    ScalarFunc::Coalesce | ScalarFunc::Concat => unreachable!(),
                }
            }
        };
        ExprProperties {
            inferred_type,
            runtime_type,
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
        self.eval_non_empty(batch, params)?
            .into_array(len, target_type)
    }

    /// Evaluate as a non-null filter `BooleanArray` (`NULL` treated as `false`).
    pub fn eval_bool_mask(&self, batch: &RecordBatch, params: &[Value]) -> Result<BooleanArray> {
        let len = batch.num_rows();
        if len == 0 {
            return Ok(BooleanArray::from(Vec::<bool>::new()));
        }
        self.eval_non_empty(batch, params)?.into_bool_mask(len)
    }

    /// Evaluate as a nullable 3-valued `BooleanArray` (`Some(true)`, `Some(false)`, `None`).
    pub fn eval_bool_3vl(&self, batch: &RecordBatch, params: &[Value]) -> Result<BooleanArray> {
        let len = batch.num_rows();
        if len == 0 {
            return Ok(BooleanArray::from(Vec::<Option<bool>>::new()));
        }
        self.eval_non_empty(batch, params)?.into_bool_3vl(len)
    }

    pub(crate) fn eval_non_empty(
        &self,
        batch: &RecordBatch,
        params: &[Value],
    ) -> Result<ColumnarValue> {
        self.eval_with_branch_types(batch, params, BranchTypes::Exact)
    }

    fn eval_with_branch_types(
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
            VecExpr::ScalarFunc { func, args } => {
                eval_scalar_func(*func, args, batch, params, branch_types)
            }
        }
    }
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
            VecExpr::ScalarFunc { func, args } => {
                let items: Vec<String> = args.iter().map(ToString::to_string).collect();
                write!(f, "{func:?}({})", items.join(", "))
            }
        }
    }
}

#[inline]
fn is_numeric(dt: DataType) -> bool {
    matches!(
        dt,
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

fn negated_type(dt: DataType) -> DataType {
    match dt {
        DataType::UInt64 => DataType::Int64,
        other => other,
    }
}

fn take_sub_batch(batch: &RecordBatch, indices: &[u32]) -> Result<RecordBatch> {
    if batch.num_columns() == 0 {
        return zero_col_record_batch(batch.schema(), indices.len());
    }
    let idx_arr = UInt32Array::from(indices.to_vec());
    Ok(take::take_record_batch(batch, &idx_arr)?)
}

// =========================================================================
// Unary Operations
// =========================================================================

fn eval_unary(op: UnaryOp, val: ColumnarValue) -> Result<ColumnarValue> {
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

fn eval_bool_chain<'a>(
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
        let sub = take_sub_batch(batch, &active)?;
        let rhs = term
            .eval_non_empty(&sub, params)?
            .into_bool_3vl(active.len())?;
        let mut merged: Vec<_> = acc.iter().collect();
        for (orig, r) in active.into_iter().zip(rhs.iter()) {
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

fn eval_binary_arith(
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

fn eval_binary_cmp(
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
    // 1. Same-type fast paths
    if lt == rt {
        return match lt {
            DataType::Float32 => eval_cmp_f32_total(lhs, op, rhs, len),
            DataType::Float64 => eval_cmp_f64_total(lhs, op, rhs, len),
            _ => eval_cmp_arrow_same_type(lhs, lt, op, rhs, len),
        };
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
        Value::Timestamp(v) => apply(&TimestampMicrosecondArray::new_scalar(*v)),
        Value::VarChar(v) => apply(&StringViewArray::new_scalar(v.as_str())),
        Value::VarBytes(v) => apply(&BinaryViewArray::new_scalar(v.as_slice())),
        other => Err(Error::SqlExec(format!(
            "unexpected scalar {} in same-type Arrow comparison",
            other.type_name()
        ))),
    }
}

fn eval_cmp_f32_total(
    lhs: &ColumnarValue,
    op: BinaryOp,
    rhs: &ColumnarValue,
    len: usize,
) -> Result<BooleanArray> {
    let is_null_safe = matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);
    match (lhs, rhs) {
        (ColumnarValue::Array(la), ColumnarValue::Array(ra)) => {
            let l = la.as_any().downcast_ref::<Float32Array>().unwrap();
            let r = ra.as_any().downcast_ref::<Float32Array>().unwrap();
            let lv = l.values();
            let rv = r.values();
            if is_null_safe {
                let mut b = BooleanBufferBuilder::new(len);
                let ne = op == BinaryOp::IsDistinctFrom;
                for i in 0..len {
                    let eq = match (l.is_null(i), r.is_null(i)) {
                        (true, true) => true,
                        (true, false) | (false, true) => false,
                        (false, false) => lv[i].total_cmp(&rv[i]) == Ordering::Equal,
                    };
                    b.append(if ne { !eq } else { eq });
                }
                Ok(BooleanArray::new(b.finish(), None))
            } else {
                let nulls = NullBuffer::union(l.nulls(), r.nulls());
                let mut b = BooleanBufferBuilder::new(len);
                for i in 0..len {
                    b.append(ordering_matches(lv[i].total_cmp(&rv[i]), op));
                }
                Ok(BooleanArray::new(b.finish(), nulls))
            }
        }
        (ColumnarValue::Array(la), ColumnarValue::Scalar(Value::Float32(rv))) => {
            let l = la.as_any().downcast_ref::<Float32Array>().unwrap();
            let lv = l.values();
            if is_null_safe {
                let mut b = BooleanBufferBuilder::new(len);
                let ne = op == BinaryOp::IsDistinctFrom;
                for i in 0..len {
                    let eq = !l.is_null(i) && lv[i].total_cmp(rv) == Ordering::Equal;
                    b.append(if ne { !eq } else { eq });
                }
                Ok(BooleanArray::new(b.finish(), None))
            } else {
                let mut b = BooleanBufferBuilder::new(len);
                for i in 0..len {
                    b.append(ordering_matches(lv[i].total_cmp(rv), op));
                }
                Ok(BooleanArray::new(b.finish(), l.nulls().cloned()))
            }
        }
        (ColumnarValue::Scalar(Value::Float32(lv)), ColumnarValue::Array(ra)) => {
            let r = ra.as_any().downcast_ref::<Float32Array>().unwrap();
            let rv = r.values();
            if is_null_safe {
                let mut b = BooleanBufferBuilder::new(len);
                let ne = op == BinaryOp::IsDistinctFrom;
                for i in 0..len {
                    let eq = !r.is_null(i) && lv.total_cmp(&rv[i]) == Ordering::Equal;
                    b.append(if ne { !eq } else { eq });
                }
                Ok(BooleanArray::new(b.finish(), None))
            } else {
                let mut b = BooleanBufferBuilder::new(len);
                for i in 0..len {
                    b.append(ordering_matches(lv.total_cmp(&rv[i]), op));
                }
                Ok(BooleanArray::new(b.finish(), r.nulls().cloned()))
            }
        }
        _ => unreachable!("same-type f32 comparison covered above"),
    }
}

fn eval_cmp_f64_total(
    lhs: &ColumnarValue,
    op: BinaryOp,
    rhs: &ColumnarValue,
    len: usize,
) -> Result<BooleanArray> {
    let is_null_safe = matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);
    match (lhs, rhs) {
        (ColumnarValue::Array(la), ColumnarValue::Array(ra)) => {
            let l = la.as_any().downcast_ref::<Float64Array>().unwrap();
            let r = ra.as_any().downcast_ref::<Float64Array>().unwrap();
            let lv = l.values();
            let rv = r.values();
            if is_null_safe {
                let mut b = BooleanBufferBuilder::new(len);
                let ne = op == BinaryOp::IsDistinctFrom;
                for i in 0..len {
                    let eq = match (l.is_null(i), r.is_null(i)) {
                        (true, true) => true,
                        (true, false) | (false, true) => false,
                        (false, false) => lv[i].total_cmp(&rv[i]) == Ordering::Equal,
                    };
                    b.append(if ne { !eq } else { eq });
                }
                Ok(BooleanArray::new(b.finish(), None))
            } else {
                let nulls = NullBuffer::union(l.nulls(), r.nulls());
                let mut b = BooleanBufferBuilder::new(len);
                for i in 0..len {
                    b.append(ordering_matches(lv[i].total_cmp(&rv[i]), op));
                }
                Ok(BooleanArray::new(b.finish(), nulls))
            }
        }
        (ColumnarValue::Array(la), ColumnarValue::Scalar(Value::Float64(rv))) => {
            let l = la.as_any().downcast_ref::<Float64Array>().unwrap();
            let lv = l.values();
            if is_null_safe {
                let mut b = BooleanBufferBuilder::new(len);
                let ne = op == BinaryOp::IsDistinctFrom;
                for i in 0..len {
                    let eq = !l.is_null(i) && lv[i].total_cmp(rv) == Ordering::Equal;
                    b.append(if ne { !eq } else { eq });
                }
                Ok(BooleanArray::new(b.finish(), None))
            } else {
                let mut b = BooleanBufferBuilder::new(len);
                for i in 0..len {
                    b.append(ordering_matches(lv[i].total_cmp(rv), op));
                }
                Ok(BooleanArray::new(b.finish(), l.nulls().cloned()))
            }
        }
        (ColumnarValue::Scalar(Value::Float64(lv)), ColumnarValue::Array(ra)) => {
            let r = ra.as_any().downcast_ref::<Float64Array>().unwrap();
            let rv = r.values();
            if is_null_safe {
                let mut b = BooleanBufferBuilder::new(len);
                let ne = op == BinaryOp::IsDistinctFrom;
                for i in 0..len {
                    let eq = !r.is_null(i) && lv.total_cmp(&rv[i]) == Ordering::Equal;
                    b.append(if ne { !eq } else { eq });
                }
                Ok(BooleanArray::new(b.finish(), None))
            } else {
                let mut b = BooleanBufferBuilder::new(len);
                for i in 0..len {
                    b.append(ordering_matches(lv.total_cmp(&rv[i]), op));
                }
                Ok(BooleanArray::new(b.finish(), r.nulls().cloned()))
            }
        }
        _ => unreachable!("same-type f64 comparison covered above"),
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

fn eval_is_null_bool_buf(val: &ColumnarValue, len: usize) -> BooleanBuffer {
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

fn eval_is_null(val: &ColumnarValue, len: usize, negated: bool) -> ColumnarValue {
    let is_null_buf = eval_is_null_bool_buf(val, len);
    let buf = if negated { !&is_null_buf } else { is_null_buf };
    ColumnarValue::Array(Arc::new(BooleanArray::new(buf, None)))
}

fn eval_in_list(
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
            let sub_batch = take_sub_batch(batch, &active)?;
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

fn eval_like(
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

fn string_views(value: &ColumnarValue) -> Option<&StringViewArray> {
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

fn eval_binary_concat(
    lhs: &ColumnarValue,
    rhs: &ColumnarValue,
    len: usize,
) -> Result<ColumnarValue> {
    if matches!(lhs, ColumnarValue::Scalar(Value::Null))
        || matches!(rhs, ColumnarValue::Scalar(Value::Null))
    {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    if let (ColumnarValue::Scalar(a), ColumnarValue::Scalar(b)) = (lhs, rhs) {
        return Ok(ColumnarValue::Scalar(Value::VarChar(format!(
            "{}{}",
            format_value(a),
            format_value(b)
        ))));
    }

    match (string_views(lhs), string_views(rhs), lhs, rhs) {
        (Some(left), Some(right), _, _) => {
            return Ok(concat_string_views(left.iter().zip(right.iter()), len));
        }
        (Some(left), _, _, ColumnarValue::Scalar(Value::VarChar(right))) => {
            let right = std::iter::repeat(Some(right.as_str()));
            return Ok(concat_string_views(left.iter().zip(right), len));
        }
        (_, Some(right), ColumnarValue::Scalar(Value::VarChar(left)), _) => {
            let left = std::iter::repeat(Some(left.as_str()));
            return Ok(concat_string_views(left.zip(right.iter()), len));
        }
        _ => {}
    }

    let mut builder = StringViewBuilder::with_capacity(len);
    let mut buf = String::new();
    for i in 0..len {
        let lv = lhs.value_at(i)?;
        let rv = rhs.value_at(i)?;
        if matches!(lv, Value::Null) || matches!(rv, Value::Null) {
            builder.append_null();
        } else {
            buf.clear();
            buf.push_str(&format_value(&lv));
            buf.push_str(&format_value(&rv));
            builder.append_value(&buf);
        }
    }
    Ok(ColumnarValue::Array(Arc::new(builder.finish())))
}

fn concat_string_views<'a>(
    pairs: impl Iterator<Item = (Option<&'a str>, Option<&'a str>)>,
    len: usize,
) -> ColumnarValue {
    let mut builder = StringViewBuilder::with_capacity(len);
    let mut buf = String::new();
    for (left, right) in pairs {
        if let (Some(left), Some(right)) = (left, right) {
            buf.clear();
            buf.push_str(left);
            buf.push_str(right);
            builder.append_value(&buf);
        } else {
            builder.append_null();
        }
    }
    ColumnarValue::Array(Arc::new(builder.finish()))
}

// =========================================================================
// Active-Row Short-Circuiting CASE WHEN
// =========================================================================

fn take_columnar_value(val: &ColumnarValue, indices: &[u32]) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(v.clone())),
        ColumnarValue::Array(arr) => {
            let idx_arr = UInt32Array::from(indices.to_vec());
            Ok(ColumnarValue::Array(take::take(
                arr.as_ref(),
                &idx_arr,
                None,
            )?))
        }
        ColumnarValue::Dynamic(vals) => {
            let mut sub = Vec::with_capacity(indices.len());
            for &idx in indices {
                sub.push(vals[idx as usize].clone());
            }
            Ok(ColumnarValue::Dynamic(sub))
        }
    }
}

fn eval_case(
    operand: Option<&VecExpr>,
    when_then: &[(VecExpr, VecExpr)],
    else_expr: Option<&VecExpr>,
    batch: &RecordBatch,
    params: &[Value],
    branch_types: BranchTypes,
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let op_val = operand
        .map(|o| o.eval_non_empty(batch, params))
        .transpose()?;
    let op_type = operand.map(|expr| expr.eval_properties().runtime_type);

    let mut remaining: Vec<u32> = (0..len as u32).collect();
    let mut segments: Vec<(Vec<u32>, ColumnarValue)> = Vec::new();

    for (when_e, then_e) in when_then {
        if remaining.is_empty() {
            break;
        }
        let properties = when_e.eval_properties();
        let needs_selection = match op_type {
            Some(lhs) => properties.needs_comparison_selection(lhs),
            None => properties.needs_predicate_selection(),
        };
        let sub = (remaining.len() < len && needs_selection)
            .then(|| take_sub_batch(batch, &remaining))
            .transpose()?;
        let when_batch = sub.as_ref().unwrap_or(batch);
        let when_val = when_e.eval_non_empty(when_batch, params)?;
        let when_len = when_batch.num_rows();
        let cond_mask = match &op_val {
            Some(lhs) => {
                let selected_lhs = sub
                    .as_ref()
                    .map(|_| take_columnar_value(lhs, &remaining))
                    .transpose()?;
                let lhs = selected_lhs.as_ref().unwrap_or(lhs);
                bool_3vl_to_mask(&eval_binary_cmp(lhs, BinaryOp::Eq, &when_val, when_len)?)
            }
            None => when_val.into_bool_mask(when_len)?,
        };
        let matched_at = |pos, orig| cond_mask.value(if sub.is_some() { pos } else { orig });
        let true_count = if when_len == remaining.len() {
            cond_mask.true_count()
        } else {
            remaining
                .iter()
                .filter(|&&orig| cond_mask.value(orig as usize))
                .count()
        };
        if true_count == 0 {
            continue;
        }

        if true_count == remaining.len() {
            let taken = std::mem::take(&mut remaining);
            let result = eval_case_result(then_e, batch, params, &taken, sub.as_ref())?;
            segments.push((taken, result));
            break;
        }

        let mut matched = Vec::with_capacity(true_count);
        let mut next_remaining = Vec::with_capacity(remaining.len() - true_count);
        for (pos, &orig) in remaining.iter().enumerate() {
            if matched_at(pos, orig as usize) {
                matched.push(orig);
            } else {
                next_remaining.push(orig);
            }
        }
        let result = eval_case_result(then_e, batch, params, &matched, None)?;
        segments.push((matched, result));
        remaining = next_remaining;
    }

    if !remaining.is_empty() {
        let result = match else_expr {
            Some(expr) => eval_case_result(expr, batch, params, &remaining, None)?,
            None => ColumnarValue::Scalar(Value::Null),
        };
        segments.push((remaining, result));
    }

    assemble_segments(segments, len, branch_types)
}

fn eval_case_result(
    expr: &VecExpr,
    batch: &RecordBatch,
    params: &[Value],
    matched: &[u32],
    matched_batch: Option<&RecordBatch>,
) -> Result<ColumnarValue> {
    if matched.len() == batch.num_rows() {
        expr.eval_non_empty(batch, params)
    } else if !expr.eval_properties().needs_selection() {
        let result = expr.eval_non_empty(batch, params)?;
        take_columnar_value(&result, matched)
    } else if let Some(sub) = matched_batch {
        expr.eval_non_empty(sub, params)
    } else {
        let sub = take_sub_batch(batch, matched)?;
        expr.eval_non_empty(&sub, params)
    }
}

/// Determine if two concrete `DataType`s can be losslessly unified into a single Arrow type
/// without losing precision on `Int64`/`UInt64` or breaking `SqlNumber` equality.
#[inline]
fn lossless_common_type(a: DataType, b: DataType) -> Option<DataType> {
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
        _ => None,
    }
}

fn assemble_segments(
    mut segments: Vec<(Vec<u32>, ColumnarValue)>,
    len: usize,
    branch_types: BranchTypes,
) -> Result<ColumnarValue> {
    if segments.is_empty() {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    // A single full segment is already in row order. Only revisit its type if it is
    // dynamic and this is the result boundary.
    let single_full_segment = segments.len() == 1 && segments[0].0.len() == len;
    if single_full_segment
        && (branch_types == BranchTypes::Exact
            || !matches!(segments[0].1, ColumnarValue::Dynamic(_)))
    {
        return Ok(segments.pop().unwrap().1);
    }

    let common = {
        let mut types = segments.iter().flat_map(|(_, segment)| {
            let values = match segment {
                ColumnarValue::Dynamic(values) => values.as_slice(),
                _ => &[],
            };
            segment
                .data_type()
                .into_iter()
                .chain(values.iter().filter_map(value_data_type))
        });
        let Some(first) = types.next() else {
            return Ok(ColumnarValue::Scalar(Value::Null));
        };
        types.try_fold(first, |a, b| match branch_types {
            BranchTypes::Exact => (a == b).then_some(a),
            BranchTypes::LosslessArrow => lossless_common_type(a, b),
        })
    };

    let Some(target_dt) = common else {
        if single_full_segment {
            return Ok(segments.pop().unwrap().1);
        }
        let mut out = vec![Value::Null; len];
        for (indices, seg_val) in segments {
            for (pos, &orig) in indices.iter().enumerate() {
                out[orig as usize] = seg_val.value_at(pos)?;
            }
        }
        return Ok(ColumnarValue::Dynamic(out));
    };
    if single_full_segment {
        let arr = segments.pop().unwrap().1.into_array(len, target_dt)?;
        return Ok(ColumnarValue::Array(arr));
    }

    // Scatter typed Arrow segments into one concrete Arrow array of `target_dt`.
    let mut out_arrays: Vec<(Vec<u32>, ArrayRef)> = Vec::with_capacity(segments.len());
    for (indices, seg_val) in segments {
        let seg_len = indices.len();
        let arr = seg_val.into_array(seg_len, target_dt)?;
        out_arrays.push((indices, arr));
    }
    let scattered = scatter_typed_segments(&out_arrays, target_dt, len);
    Ok(ColumnarValue::Array(scattered))
}

fn scatter_typed_segments(segments: &[(Vec<u32>, ArrayRef)], dt: DataType, len: usize) -> ArrayRef {
    macro_rules! scatter_prim {
        ($arr_ty:ty, $val_ty:ty, $zero:expr) => {{
            let mut vals = vec![$zero; len];
            let mut valid = BooleanBufferBuilder::new(len);
            valid.append_n(len, false);
            let mut has_nulls = false;
            for (indices, arr) in segments {
                let a = arr.as_any().downcast_ref::<$arr_ty>().unwrap();
                let av = a.values();
                for (pos, &orig) in indices.iter().enumerate() {
                    if a.is_null(pos) {
                        has_nulls = true;
                    } else {
                        vals[orig as usize] = av[pos];
                        valid.set_bit(orig as usize, true);
                    }
                }
            }
            let nulls = has_nulls.then(|| NullBuffer::new(valid.finish()));
            Arc::new(<$arr_ty>::new(ScalarBuffer::from(vals), nulls)) as ArrayRef
        }};
    }

    match dt {
        DataType::Bool => {
            let mut vals = vec![None; len];
            for (indices, arr) in segments {
                let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                for (pos, &orig) in indices.iter().enumerate() {
                    vals[orig as usize] = (!a.is_null(pos)).then(|| a.value(pos));
                }
            }
            Arc::new(BooleanArray::from(vals))
        }
        DataType::Int32 => scatter_prim!(Int32Array, i32, 0i32),
        DataType::Int64 => scatter_prim!(Int64Array, i64, 0i64),
        DataType::UInt64 => scatter_prim!(UInt64Array, u64, 0u64),
        DataType::Float32 => scatter_prim!(Float32Array, f32, 0.0f32),
        DataType::Float64 => scatter_prim!(Float64Array, f64, 0.0f64),
        DataType::Timestamp => scatter_prim!(TimestampMicrosecondArray, i64, 0i64),
        DataType::VarChar => {
            let mut slots: Vec<Option<(usize, usize)>> = vec![None; len];
            for (seg_idx, (indices, arr)) in segments.iter().enumerate() {
                let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                for (pos, &orig) in indices.iter().enumerate() {
                    if !a.is_null(pos) {
                        slots[orig as usize] = Some((seg_idx, pos));
                    }
                }
            }
            let mut builder = StringViewBuilder::with_capacity(len);
            for slot in slots {
                match slot {
                    None => builder.append_null(),
                    Some((seg_idx, pos)) => {
                        let a = segments[seg_idx]
                            .1
                            .as_any()
                            .downcast_ref::<StringViewArray>()
                            .unwrap();
                        builder.append_value(a.value(pos));
                    }
                }
            }
            Arc::new(builder.finish())
        }
        DataType::VarBytes => {
            let mut slots: Vec<Option<(usize, usize)>> = vec![None; len];
            for (seg_idx, (indices, arr)) in segments.iter().enumerate() {
                let a = arr.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                for (pos, &orig) in indices.iter().enumerate() {
                    if !a.is_null(pos) {
                        slots[orig as usize] = Some((seg_idx, pos));
                    }
                }
            }
            let mut builder = BinaryViewBuilder::with_capacity(len);
            for slot in slots {
                match slot {
                    None => builder.append_null(),
                    Some((seg_idx, pos)) => {
                        let a = segments[seg_idx]
                            .1
                            .as_any()
                            .downcast_ref::<BinaryViewArray>()
                            .unwrap();
                        builder.append_value(a.value(pos));
                    }
                }
            }
            Arc::new(builder.finish())
        }
    }
}

// =========================================================================
// Vectorized CAST (1-for-1 with `sql::types::coerce_value`)
// =========================================================================

fn eval_cast(val: ColumnarValue, target: DataType) -> Result<ColumnarValue> {
    match val {
        ColumnarValue::Scalar(v) => Ok(ColumnarValue::Scalar(coerce_value(v, target)?)),
        ColumnarValue::Array(arr) => {
            if matches!(arr.data_type(), ArrowDataType::Null) {
                return Ok(ColumnarValue::Array(new_null_array(
                    &target.to_arrow_type(),
                    arr.len(),
                )));
            }
            if arrow_type_to_fdb(arr.data_type())? == target {
                return Ok(ColumnarValue::Array(arr));
            }
            Ok(ColumnarValue::Array(cast_array(arr.as_ref(), target)?))
        }
        ColumnarValue::Dynamic(vals) => Ok(ColumnarValue::Array(dynamic_values_to_array(
            &vals, target,
        )?)),
    }
}

fn dynamic_values_to_inferred_array(vals: &[Value], len: usize) -> Result<ArrayRef> {
    let mut types = vals.iter().filter_map(value_data_type);
    let Some(first) = types.next() else {
        return Ok(Arc::new(NullArray::new(len)));
    };
    let target = types.try_fold(first, |a, b| {
        if a == b {
            return Ok(a);
        }
        promote_numeric_type(a, b).ok_or_else(|| {
            Error::SqlExec(format!(
                "cannot infer a common array type for {} and {}",
                a.name(),
                b.name()
            ))
        })
    })?;

    let array = dynamic_values_to_array(vals, target)?;
    // Integer narrowing is range-checked by coercion. Successful FLOAT64 casts can
    // still round wide integers or change the signaling bit of a FLOAT32 NaN.
    if target == DataType::Float64 {
        let floats = array.as_primitive::<Float64Type>();
        for (value, &cast_value) in vals.iter().zip(floats.values().iter()) {
            if matches!(
                value,
                Value::Int64(_) | Value::UInt64(_) | Value::Float32(_)
            ) {
                let original = SqlNumber::from_value(value).unwrap();
                let converted = SqlNumber::from_f64(cast_value);
                if original.cmp(converted) != Ordering::Equal {
                    return Err(Error::SqlExec(format!(
                        "inferred FLOAT64 array would change a {} value",
                        value.type_name()
                    )));
                }
            }
        }
    }

    Ok(array)
}

fn dynamic_values_to_array(vals: &[Value], target: DataType) -> Result<ArrayRef> {
    let n = vals.len();
    if n == 0 {
        return Ok(new_empty_array(&target.to_arrow_type()));
    }
    macro_rules! build_prim {
        ($arr_ty:ty, $pat:path) => {{
            let mut out = Vec::with_capacity(n);
            for v in vals {
                match coerce_value(v.clone(), target)? {
                    Value::Null => out.push(None),
                    $pat(x) => out.push(Some(x)),
                    _ => unreachable!(),
                }
            }
            Ok(Arc::new(<$arr_ty>::from(out)) as ArrayRef)
        }};
    }
    match target {
        DataType::Bool => build_prim!(BooleanArray, Value::Bool),
        DataType::Int32 => build_prim!(Int32Array, Value::Int32),
        DataType::Int64 => build_prim!(Int64Array, Value::Int64),
        DataType::UInt64 => build_prim!(UInt64Array, Value::UInt64),
        DataType::Float32 => build_prim!(Float32Array, Value::Float32),
        DataType::Float64 => build_prim!(Float64Array, Value::Float64),
        DataType::Timestamp => build_prim!(TimestampMicrosecondArray, Value::Timestamp),
        DataType::VarChar => {
            let mut b = StringViewBuilder::with_capacity(n);
            for v in vals {
                match coerce_value(v.clone(), target)? {
                    Value::Null => b.append_null(),
                    Value::VarChar(s) => b.append_value(&s),
                    _ => unreachable!(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::VarBytes => {
            let mut b = BinaryViewBuilder::with_capacity(n);
            for v in vals {
                match coerce_value(v.clone(), target)? {
                    Value::Null => b.append_null(),
                    Value::VarBytes(bytes) => b.append_value(&bytes),
                    _ => unreachable!(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

fn cast_uint64_to_int64(a: &UInt64Array, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
    let mut vals = Vec::with_capacity(a.len());
    for (i, &x) in a.values().iter().enumerate() {
        if nulls.as_ref().is_some_and(|nulls| nulls.is_null(i)) {
            vals.push(0);
        } else {
            vals.push(
                i64::try_from(x)
                    .map_err(|_| Error::SqlExec(format!("integer {x} out of range for INT64")))?,
            );
        }
    }
    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls)))
}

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

fn scalar_func_has_valid_arity(func: ScalarFunc, count: usize) -> bool {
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

fn eval_scalar_func(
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
            .then(|| take_sub_batch(batch, &remaining))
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
        let sub = take_sub_batch(batch, &active1)?;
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
            let sub = take_sub_batch(batch, &active2_orig)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::sql::expr::eval_expr;
    use crate::types::OrdValue;

    mod differential;

    #[test]
    fn predicate_apis_preserve_three_valued_logic_and_filter_nulls() {
        let schema = arrow_schema_from_types(&[
            ("nullable", DataType::Bool, true),
            ("required", DataType::Bool, false),
        ]);
        let batch = rows_to_record_batch(
            &schema,
            &[
                vec![Value::Bool(true), Value::Bool(true)],
                vec![Value::Null, Value::Bool(false)],
                vec![Value::Bool(false), Value::Bool(true)],
            ],
        )
        .unwrap();

        for (predicate, expected_3vl, expected_mask) in [
            (
                VecExpr::from_bound(&col(0, "nullable", DataType::Bool)),
                [Some(true), None, Some(false)],
                [true, false, false],
            ),
            (
                VecExpr::from_bound(&col(1, "required", DataType::Bool)),
                [Some(true), Some(false), Some(true)],
                [true, false, true],
            ),
            (VecExpr::Literal(Value::Null), [None; 3], [false; 3]),
        ] {
            let values = predicate.eval_bool_3vl(&batch, &[]).unwrap();
            assert_eq!(values, BooleanArray::from(expected_3vl.to_vec()));
            let mask = predicate.eval_bool_mask(&batch, &[]).unwrap();
            assert_eq!(mask, BooleanArray::from(expected_mask.to_vec()));
            assert_eq!(mask.null_count(), 0);
        }
    }

    #[test]
    fn predicate_apis_skip_evaluation_on_empty_batches() {
        let empty = zero_col_record_batch(arrow_schema_from_types(&[]), 0).unwrap();
        let predicate = VecExpr::Param { index: 0 };
        assert!(predicate.eval_bool_3vl(&empty, &[]).unwrap().is_empty());
        assert!(predicate.eval_bool_mask(&empty, &[]).unwrap().is_empty());
    }

    #[test]
    fn inferred_array_preserves_exact_dynamic_numeric_values() {
        let integers = ColumnarValue::Dynamic(vec![
            Value::UInt64(7),
            Value::Int32(-1),
            Value::Int64(i64::MAX),
            Value::Null,
        ]);
        let integers = integers.into_array_inferred(4).unwrap();
        assert_eq!(
            integers.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(7), Some(-1), Some(i64::MAX), None])
        );

        let exact_u64 = 1_u64 << 63;
        let floats = ColumnarValue::Dynamic(vec![
            Value::Int64(i64::MIN),
            Value::UInt64(exact_u64),
            Value::Float32(-0.0),
            Value::Float64(1.5),
            Value::Null,
        ]);
        let floats = floats.into_array_inferred(5).unwrap();
        let floats = floats.as_primitive::<Float64Type>();
        assert_eq!(
            floats,
            &Float64Array::from(vec![
                Some(i64::MIN as f64),
                Some(exact_u64 as f64),
                Some(-0.0),
                Some(1.5),
                None,
            ])
        );
        assert_eq!(floats.value(2).to_bits(), (-0.0f64).to_bits());
    }

    #[test]
    fn inferred_array_materializes_untyped_nulls() {
        for (value, len) in [
            (ColumnarValue::Scalar(Value::Null), 2),
            (ColumnarValue::Dynamic(vec![Value::Null; 3]), 3),
            (ColumnarValue::Dynamic(Vec::new()), 0),
        ] {
            let array = value.into_array_inferred(len).unwrap();
            assert_eq!(array.data_type(), &ArrowDataType::Null);
            assert_eq!(array.len(), len);
        }
    }

    #[test]
    fn inferred_array_rejects_incompatible_dynamic_values() {
        for values in [
            vec![Value::Int32(1), Value::VarChar("2".into())],
            vec![Value::VarChar("2".into()), Value::Int32(1)],
            vec![Value::Int32(1), Value::VarChar("2".into()), Value::Int32(3)],
        ] {
            let len = values.len();
            assert!(matches!(
                ColumnarValue::Dynamic(values).into_array_inferred(len),
                Err(Error::SqlExec(_))
            ));
        }
    }

    #[test]
    fn inferred_array_rejects_numeric_rounding_but_explicit_cast_allows_it() {
        let values = vec![Value::UInt64(u64::MAX), Value::Float64(1.5)];
        let dynamic = ColumnarValue::Dynamic(values);
        let explicit = dynamic.clone().into_array(2, DataType::Float64).unwrap();
        let explicit = explicit.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(explicit.values().as_ref(), &[u64::MAX as f64, 1.5]);
        assert!(matches!(
            dynamic.into_array_inferred(2),
            Err(Error::SqlExec(_))
        ));
    }

    /// Assert bit-exact equivalence between scalar `eval_expr` row-by-row and `VecExpr::eval`
    /// over a `RecordBatch`, including `-0.0` vs `+0.0`, `NaN`/`-NaN`, NULLs, and error cases.
    fn assert_scalar_vec_equiv(
        expr: &BoundExpr,
        schema_cols: &[(&str, DataType, bool)],
        rows: &[Vec<Value>],
        params: &[Value],
    ) {
        let schema = arrow_schema_from_types(schema_cols);
        let batch = rows_to_record_batch(&schema, rows).unwrap();
        assert_scalar_vec_batch_equiv(expr, &VecExpr::from_bound(expr), &batch, rows, params);
    }

    fn assert_scalar_vec_batch_equiv(
        expr: &BoundExpr,
        vec_expr: &VecExpr,
        batch: &RecordBatch,
        rows: &[Vec<Value>],
        params: &[Value],
    ) {
        assert_eq!(batch.num_rows(), rows.len(), "{expr}");
        let scalar: Vec<_> = rows
            .iter()
            .map(|row| eval_expr(expr, row, params))
            .collect();
        let successes: Vec<_> = scalar
            .iter()
            .enumerate()
            .filter_map(|(i, result)| result.as_ref().ok().map(|value| (i, value)))
            .collect();
        if successes.len() == rows.len() {
            assert_vector_values(vec_expr, batch, params, &successes);
            return;
        }

        let signature = |error: &Error| (std::mem::discriminant(error), error.to_string());
        let batch_error = vec_expr
            .eval(batch, params)
            .expect_err("failing scalar rows");
        let failures: Vec<_> = scalar
            .iter()
            .enumerate()
            .filter_map(|(i, result)| result.as_ref().err().map(|error| (i, signature(error))))
            .collect();
        let batch_error = signature(&batch_error);
        // Kernels may report any failing row first. Check each failure independently as well.
        assert!(
            failures
                .iter()
                .any(|(_, expected)| *expected == batch_error),
            "{expr}: vector error {batch_error:?} did not match scalar errors {failures:?}"
        );
        if rows.len() > 1 {
            for (i, expected) in failures {
                let error = vec_expr.eval(&batch.slice(i, 1), params).unwrap_err();
                assert_eq!(
                    signature(&error),
                    expected,
                    "{expr}, row {i}: {:?}",
                    rows[i]
                );
            }
        }
        if !successes.is_empty() {
            let successful_rows: Vec<_> = successes.iter().map(|(i, _)| rows[*i].clone()).collect();
            let subset = rows_to_record_batch(&batch.schema(), &successful_rows).unwrap();
            assert_vector_values(vec_expr, &subset, params, &successes);
        }
    }

    fn assert_vector_values(
        expr: &VecExpr,
        batch: &RecordBatch,
        params: &[Value],
        expected: &[(usize, &Value)],
    ) {
        let result = expr
            .eval(batch, params)
            .unwrap_or_else(|error| panic!("{expr}: scalar succeeded, vector returned {error}"));
        let len = match &result {
            ColumnarValue::Array(array) => array.len(),
            ColumnarValue::Dynamic(values) => values.len(),
            ColumnarValue::Scalar(_) => batch.num_rows(),
        };
        assert_eq!(len, expected.len(), "{expr}");
        for (i, (row, value)) in expected.iter().enumerate() {
            let actual = result.value_at(i).unwrap();
            assert_eq!(value.as_ord(), OrdValue(actual), "{expr}, row {row}");
        }
    }

    fn col(index: usize, name: &str, data_type: DataType) -> BoundExpr {
        BoundExpr::ColumnRef {
            index,
            name: name.into(),
            data_type,
        }
    }

    fn assert_sliced_scalar_vec_equiv(
        expr: &BoundExpr,
        schema_cols: &[(&str, DataType, bool)],
        rows: &[Vec<Value>],
    ) {
        let schema = arrow_schema_from_types(schema_cols);
        let batch = rows_to_record_batch(&schema, rows)
            .unwrap()
            .slice(1, rows.len() - 1);
        assert_scalar_vec_batch_equiv(expr, &VecExpr::from_bound(expr), &batch, &rows[1..], &[]);
    }

    #[test]
    fn arithmetic_narrowing_uses_only_non_null_pairs() {
        for (dt, signed) in [
            (DataType::Int32, Value::Int32(2)),
            (DataType::Int64, Value::Int64(2)),
        ] {
            let schema = [("u", DataType::UInt64, true), ("i", dt, true)];
            let u = col(0, "u", DataType::UInt64);
            let i = col(1, "i", dt);
            let wide = Value::UInt64(u64::MAX);
            let rows = [
                vec![wide.clone(), signed.clone()],
                vec![wide.clone(), Value::Null],
                vec![Value::Null, signed.clone()],
                vec![Value::UInt64(2), signed.clone()],
            ];
            let active = [rows[1].clone(), rows[0].clone()];
            let null_signed = [rows[0].clone(), rows[1].clone()];
            for op in [
                BinaryOp::Add,
                BinaryOp::Sub,
                BinaryOp::Mul,
                BinaryOp::Div,
                BinaryOp::Mod,
            ] {
                for (left, right) in [(u.clone(), i.clone()), (i.clone(), u.clone())] {
                    let expr = BoundExpr::Binary {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    };
                    assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
                    assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
                }
                for (left, right) in [
                    (BoundExpr::Literal(wide.clone()), i.clone()),
                    (i.clone(), BoundExpr::Literal(wide.clone())),
                ] {
                    let expr = BoundExpr::Binary {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    };
                    assert_sliced_scalar_vec_equiv(&expr, &schema, &null_signed);
                    assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
                }
            }
        }
    }

    #[test]
    fn unsupported_arithmetic_requires_a_non_null_pair() {
        let schema = [("b", DataType::Bool, true), ("u", DataType::UInt64, true)];
        let b = col(0, "b", DataType::Bool);
        let u = col(1, "u", DataType::UInt64);
        let rows = [
            vec![Value::Bool(true), Value::UInt64(2)],
            vec![Value::Bool(true), Value::Null],
            vec![Value::Null, Value::UInt64(2)],
        ];
        let active = [rows[1].clone(), rows[2].clone(), rows[0].clone()];
        for op in [
            BinaryOp::Add,
            BinaryOp::Sub,
            BinaryOp::Mul,
            BinaryOp::Div,
            BinaryOp::Mod,
        ] {
            for (left, right, inactive) in [
                (b.clone(), u.clone(), rows.as_slice()),
                (u.clone(), b.clone(), rows.as_slice()),
                (BoundExpr::Literal(Value::Bool(true)), u.clone(), &rows[..2]),
                (u.clone(), BoundExpr::Literal(Value::Bool(true)), &rows[..2]),
            ] {
                let expr = BoundExpr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
                assert_sliced_scalar_vec_equiv(&expr, &schema, inactive);
                assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
            }
        }
    }

    #[test]
    fn scalar_arithmetic_preserves_operand_order_and_nulls() {
        for (lhs, rhs) in [
            (Value::Int32(7), Value::Int32(2)),
            (Value::Int64(7), Value::Int64(2)),
            (Value::UInt64(7), Value::UInt64(2)),
            (Value::Float32(7.0), Value::Float32(2.0)),
            (Value::Float64(7.0), Value::Float64(2.0)),
        ] {
            let dt = value_data_type(&lhs).unwrap();
            let schema = [("l", dt, true), ("r", dt, true)];
            let l = col(0, "l", dt);
            let r = col(1, "r", dt);
            let rows = [
                vec![Value::Null, Value::Null],
                vec![Value::Null, rhs.clone()],
                vec![lhs.clone(), Value::Null],
                vec![lhs.clone(), rhs.clone()],
            ];
            for op in [
                BinaryOp::Add,
                BinaryOp::Sub,
                BinaryOp::Mul,
                BinaryOp::Div,
                BinaryOp::Mod,
            ] {
                for (left, right) in [
                    (l.clone(), BoundExpr::Literal(rhs.clone())),
                    (BoundExpr::Literal(lhs.clone()), r.clone()),
                ] {
                    let expr = BoundExpr::Binary {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    };
                    assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
                }
            }
        }
    }

    #[test]
    fn checked_arithmetic_errors_require_an_active_lane() {
        let div_rem = [BinaryOp::Div, BinaryOp::Mod];
        for (lhs, rhs, ops) in [
            (Value::Int32(i32::MIN), Value::Int32(-1), div_rem.as_slice()),
            (Value::Int64(i64::MIN), Value::Int64(-1), &div_rem),
            (Value::Int64(1), Value::Int64(0), &div_rem),
            (Value::UInt64(1), Value::UInt64(0), &div_rem),
            (Value::Float32(1.0), Value::Float32(-0.0), &div_rem),
            (Value::Float64(1.0), Value::Float64(0.0), &div_rem),
            (Value::Float64(1.0), Value::Float64(-0.0), &div_rem),
            (
                Value::Int32(i32::MAX),
                Value::Int32(2),
                &[BinaryOp::Add, BinaryOp::Mul],
            ),
            (Value::UInt64(0), Value::UInt64(1), &[BinaryOp::Sub]),
        ] {
            let dt = value_data_type(&lhs).unwrap();
            let schema = [("l", dt, true), ("r", dt, true)];
            let l = col(0, "l", dt);
            let r = col(1, "r", dt);
            let active = vec![lhs.clone(), rhs.clone()];
            let inactive_left = vec![Value::Null, rhs.clone()];
            let inactive_right = vec![lhs.clone(), Value::Null];
            for &op in ops {
                for (left, right, inactive) in [
                    (l.clone(), r.clone(), inactive_left.clone()),
                    (
                        l.clone(),
                        BoundExpr::Literal(rhs.clone()),
                        inactive_left.clone(),
                    ),
                    (
                        BoundExpr::Literal(lhs.clone()),
                        r.clone(),
                        inactive_right.clone(),
                    ),
                ] {
                    let expr = BoundExpr::Binary {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    };
                    assert_sliced_scalar_vec_equiv(
                        &expr,
                        &schema,
                        &[active.clone(), inactive.clone()],
                    );
                    assert_sliced_scalar_vec_equiv(
                        &expr,
                        &schema,
                        &[active.clone(), inactive, active.clone()],
                    );
                }
            }
        }
    }

    #[test]
    fn typed_nulls_propagate_before_unary_and_function_dispatch() {
        for value in [
            Value::Bool(true),
            Value::Int32(1),
            Value::Int64(1),
            Value::UInt64(1),
            Value::Float32(1.0),
            Value::Float64(1.0),
            Value::Timestamp(1),
            Value::VarChar("text".into()),
            Value::VarBytes(vec![1]),
        ] {
            let dt = value_data_type(&value).unwrap();
            let schema = [("v", dt, true)];
            let arg = col(0, "v", dt);
            let rows = [vec![value.clone()], vec![Value::Null], vec![Value::Null]];
            let active = [rows[1].clone(), rows[1].clone(), vec![value]];
            for op in [UnaryOp::Not, UnaryOp::Pos, UnaryOp::Neg] {
                let expr = BoundExpr::Unary {
                    op,
                    expr: Box::new(arg.clone()),
                };
                assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
                assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
            }
            for func in [
                ScalarFunc::Lower,
                ScalarFunc::Upper,
                ScalarFunc::Trim,
                ScalarFunc::Length,
                ScalarFunc::Abs,
            ] {
                let expr = BoundExpr::ScalarFunc {
                    func,
                    args: vec![arg.clone()],
                };
                assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
                assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
            }
            let substring = BoundExpr::ScalarFunc {
                func: ScalarFunc::Substring,
                args: vec![arg.clone(), BoundExpr::Literal(Value::Int64(1))],
            };
            assert_sliced_scalar_vec_equiv(&substring, &schema, &rows);
            assert_sliced_scalar_vec_equiv(&substring, &schema, &active);
            let expr = BoundExpr::Binary {
                left: Box::new(arg),
                op: BinaryOp::And,
                right: Box::new(BoundExpr::Literal(Value::Bool(true))),
            };
            assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
            assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
        }
    }

    #[test]
    fn substring_checks_non_null_input_before_start_and_length() {
        let schema = [("s", DataType::Int32, true)];
        let rows = [vec![Value::Int32(1)], vec![Value::Null]];
        let active = [rows[1].clone(), rows[1].clone(), rows[0].clone()];
        let div_zero = BoundExpr::Binary {
            left: Box::new(BoundExpr::Literal(Value::Int64(1))),
            op: BinaryOp::Div,
            right: Box::new(BoundExpr::Literal(Value::Int64(0))),
        };
        for start in [
            BoundExpr::Literal(Value::Null),
            BoundExpr::Literal(Value::VarChar("invalid start".into())),
            div_zero.clone(),
            BoundExpr::Literal(Value::Int64(1)),
        ] {
            let expr = BoundExpr::ScalarFunc {
                func: ScalarFunc::Substring,
                args: vec![col(0, "s", DataType::Int32), start, div_zero.clone()],
            };
            assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
            assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
        }
        let s = col(0, "s", DataType::Int32);
        let mixed = BoundExpr::Case {
            operand: None,
            when_then: vec![(
                BoundExpr::IsNull(Box::new(s.clone())),
                BoundExpr::Literal(Value::VarChar("text".into())),
            )],
            else_expr: Some(Box::new(s)),
        };
        let expr = BoundExpr::ScalarFunc {
            func: ScalarFunc::Substring,
            args: vec![mixed, BoundExpr::Literal(Value::Null), div_zero],
        };
        assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
    }

    #[test]
    fn differential_total_cmp_floats_and_cross_numeric() {
        let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001);
        let pos_nan1 = f64::from_bits(0x7FF8_0000_0000_0001);
        let pos_nan2 = f64::from_bits(0x7FF8_0000_0000_0002);
        let schema = [
            ("f64", DataType::Float64, true),
            ("f32", DataType::Float32, true),
            ("i64", DataType::Int64, true),
            ("u64", DataType::UInt64, true),
            ("i32", DataType::Int32, true),
        ];
        let rows = vec![
            vec![
                Value::Float64(-0.0),
                Value::Float32(-0.0),
                Value::Int64(0),
                Value::UInt64(0),
                Value::Int32(0),
            ],
            vec![
                Value::Float64(0.0),
                Value::Float32(0.0),
                Value::Int64(0),
                Value::UInt64(0),
                Value::Int32(0),
            ],
            vec![
                Value::Float64(pos_nan1),
                Value::Float32(f32::NAN),
                Value::Int64(i64::MAX),
                Value::UInt64(u64::MAX),
                Value::Int32(i32::MAX),
            ],
            vec![
                Value::Float64(neg_nan),
                Value::Float32(-f32::INFINITY),
                Value::Int64(i64::MIN),
                Value::UInt64(1),
                Value::Int32(i32::MIN),
            ],
            vec![
                Value::Float64(pos_nan2),
                Value::Float32(1.0),
                Value::Int64(-1),
                Value::UInt64(i64::MAX as u64 + 1),
                Value::Int32(1),
            ],
            vec![Value::Null; 5],
        ];

        for op in [
            BinaryOp::Eq,
            BinaryOp::Ne,
            BinaryOp::Lt,
            BinaryOp::Le,
            BinaryOp::Gt,
            BinaryOp::Ge,
            BinaryOp::IsDistinctFrom,
            BinaryOp::IsNotDistinctFrom,
        ] {
            // -0.0 vs +0.0 scalar and column
            let e1 = BoundExpr::Binary {
                left: Box::new(col(0, "f64", DataType::Float64)),
                op,
                right: Box::new(BoundExpr::Literal(Value::Float64(0.0))),
            };
            assert_scalar_vec_equiv(&e1, &schema, &rows, &[]);

            let e2 = BoundExpr::Binary {
                left: Box::new(col(0, "f64", DataType::Float64)),
                op,
                right: Box::new(BoundExpr::Literal(Value::Float64(-0.0))),
            };
            assert_scalar_vec_equiv(&e2, &schema, &rows, &[]);

            let e3 = BoundExpr::Binary {
                left: Box::new(col(0, "f64", DataType::Float64)),
                op,
                right: Box::new(BoundExpr::Literal(Value::Float64(pos_nan1))),
            };
            assert_scalar_vec_equiv(&e3, &schema, &rows, &[]);

            // Cross-numeric: f64 vs f32, i64 vs u64, f64 vs i64, i32 vs u64
            for (l_idx, l_dt, r_idx, r_dt) in [
                (0, DataType::Float64, 1, DataType::Float32),
                (2, DataType::Int64, 3, DataType::UInt64),
                (0, DataType::Float64, 2, DataType::Int64),
                (4, DataType::Int32, 3, DataType::UInt64),
                (4, DataType::Int32, 2, DataType::Int64),
            ] {
                let ec = BoundExpr::Binary {
                    left: Box::new(col(l_idx, "l", l_dt)),
                    op,
                    right: Box::new(col(r_idx, "r", r_dt)),
                };
                assert_scalar_vec_equiv(&ec, &schema, &rows, &[]);
            }
        }
    }

    #[test]
    fn differential_checked_arithmetic_overflow_div_zero_and_short_circuit() {
        let schema = [
            ("a", DataType::Int64, true),
            ("b", DataType::Int64, true),
            ("f", DataType::Float64, true),
            ("u", DataType::UInt64, true),
        ];

        // Overflow on i64::MAX + 1
        let add_ovf = BoundExpr::Binary {
            left: Box::new(col(0, "a", DataType::Int64)),
            op: BinaryOp::Add,
            right: Box::new(BoundExpr::Literal(Value::Int64(1))),
        };
        assert_scalar_vec_equiv(
            &add_ovf,
            &schema,
            &[vec![
                Value::Int64(i64::MAX),
                Value::Int64(1),
                Value::Float64(1.0),
                Value::UInt64(1),
            ]],
            &[],
        );

        // NULL lane with 0 divisor must NOT error; non-null 0 divisor MUST error
        let div_e = BoundExpr::Binary {
            left: Box::new(col(0, "a", DataType::Int64)),
            op: BinaryOp::Div,
            right: Box::new(col(1, "b", DataType::Int64)),
        };
        assert_scalar_vec_equiv(
            &div_e,
            &schema,
            &[
                vec![Value::Int64(10), Value::Null, Value::Null, Value::Null],
                vec![Value::Null, Value::Int64(0), Value::Null, Value::Null],
                vec![Value::Int64(10), Value::Int64(2), Value::Null, Value::Null],
            ],
            &[],
        );
        // i64::MIN / -1 and i64::MIN % -1 overflow
        for op in [BinaryOp::Div, BinaryOp::Mod] {
            let e = BoundExpr::Binary {
                left: Box::new(col(0, "a", DataType::Int64)),
                op,
                right: Box::new(col(1, "b", DataType::Int64)),
            };
            assert_scalar_vec_equiv(
                &e,
                &schema,
                &[vec![
                    Value::Int64(i64::MIN),
                    Value::Int64(-1),
                    Value::Null,
                    Value::Null,
                ]],
                &[],
            );
        }

        // Float division by -0.0 must error
        let fdiv = BoundExpr::Binary {
            left: Box::new(col(2, "f", DataType::Float64)),
            op: BinaryOp::Div,
            right: Box::new(BoundExpr::Literal(Value::Float64(-0.0))),
        };
        assert_scalar_vec_equiv(
            &fdiv,
            &schema,
            &[vec![
                Value::Null,
                Value::Null,
                Value::Float64(1.0),
                Value::Null,
            ]],
            &[],
        );

        // Short-circuiting: `b != 0 AND a / b > 2` must NOT error when b = 0!
        let sc_and = BoundExpr::Binary {
            left: Box::new(BoundExpr::Binary {
                left: Box::new(col(1, "b", DataType::Int64)),
                op: BinaryOp::Ne,
                right: Box::new(BoundExpr::Literal(Value::Int64(0))),
            }),
            op: BinaryOp::And,
            right: Box::new(BoundExpr::Binary {
                left: Box::new(div_e.clone()),
                op: BinaryOp::Gt,
                right: Box::new(BoundExpr::Literal(Value::Int64(2))),
            }),
        };
        let sc_rows = vec![
            vec![Value::Int64(10), Value::Int64(0), Value::Null, Value::Null],
            vec![Value::Int64(10), Value::Int64(2), Value::Null, Value::Null],
            vec![Value::Int64(10), Value::Null, Value::Null, Value::Null],
            vec![Value::Int64(1), Value::Int64(5), Value::Null, Value::Null],
        ];
        assert_scalar_vec_equiv(&sc_and, &schema, &sc_rows, &[]);

        // Short-circuiting: `b = 0 OR a / b > 2` must NOT error when b = 0!
        let sc_or = BoundExpr::Binary {
            left: Box::new(BoundExpr::Binary {
                left: Box::new(col(1, "b", DataType::Int64)),
                op: BinaryOp::Eq,
                right: Box::new(BoundExpr::Literal(Value::Int64(0))),
            }),
            op: BinaryOp::Or,
            right: Box::new(BoundExpr::Binary {
                left: Box::new(div_e.clone()),
                op: BinaryOp::Gt,
                right: Box::new(BoundExpr::Literal(Value::Int64(2))),
            }),
        };
        assert_scalar_vec_equiv(&sc_or, &schema, &sc_rows, &[]);

        // Short-circuiting CASE: `CASE WHEN b != 0 THEN a / b ELSE -1 END`
        let sc_case = BoundExpr::Case {
            operand: None,
            when_then: vec![(
                BoundExpr::Binary {
                    left: Box::new(col(1, "b", DataType::Int64)),
                    op: BinaryOp::Ne,
                    right: Box::new(BoundExpr::Literal(Value::Int64(0))),
                },
                div_e,
            )],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::Int64(-1)))),
        };
        assert_scalar_vec_equiv(&sc_case, &schema, &sc_rows, &[]);

        // Short-circuiting COALESCE: `COALESCE(a, 1 / 0)` when a is non-null
        let sc_coal = BoundExpr::ScalarFunc {
            func: ScalarFunc::Coalesce,
            args: vec![
                col(0, "a", DataType::Int64),
                BoundExpr::Binary {
                    left: Box::new(BoundExpr::Literal(Value::Int64(1))),
                    op: BinaryOp::Div,
                    right: Box::new(BoundExpr::Literal(Value::Int64(0))),
                },
            ],
        };
        assert_scalar_vec_equiv(&sc_coal, &schema, &sc_rows, &[]);

        // Unary negation on UInt64 -> Int64 (and overflow for > i64::MAX)
        let neg_u = BoundExpr::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(col(3, "u", DataType::UInt64)),
        };
        assert_scalar_vec_equiv(
            &neg_u,
            &schema,
            &[
                vec![Value::Null, Value::Null, Value::Null, Value::UInt64(0)],
                vec![Value::Null, Value::Null, Value::Null, Value::UInt64(42)],
                vec![Value::Null, Value::Null, Value::Null, Value::Null],
            ],
            &[],
        );
        assert_scalar_vec_equiv(
            &neg_u,
            &schema,
            &[vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::UInt64(u64::MAX),
            ]],
            &[],
        );

        // Empty batch with fallible expression must NOT error
        assert_scalar_vec_equiv(&add_ovf, &schema, &[], &[]);
    }

    #[test]
    fn ilike_unicode_across_pattern_sources_and_string_views() {
        let schema = arrow_schema_from_types(&[
            ("text", DataType::VarChar, true),
            ("pattern", DataType::VarChar, true),
        ]);
        let overflow = "x".repeat(32);
        for (text, pattern, matched) in [
            ("K", "k", true),
            ("K", "K", true),
            ("Kelvin", "K%", true),
            ("İx", "i%", true),
            ("xK", "%K", true),
            (&format!("{overflow}K{overflow}"), "%K%", true),
            ("İ", "_", false),
            ("İ", "__", true),
            ("ΟΣ", "%ς", true),
            ("ΟΣΑ", "%_σ_", true),
            ("AAABaAc", "%aABaA%", true),
            ("ababaXc", "%aBa_c%", true),
            ("K_%\\", r"k\_\%\", true),
            ("ſ", "s", false),
            ("ẞ", "ss", false),
        ] {
            let text = Value::VarChar(text.into());
            let pattern = Value::VarChar(pattern.into());
            let rows = [
                vec![text.clone(), pattern.clone()],
                vec![Value::Null, pattern.clone()],
                vec![text.clone(), Value::Null],
            ];
            let batch = rows_to_record_batch(&schema, &rows).unwrap();
            for negated in [false, true] {
                let expected = Value::Bool(matched ^ negated);
                for (expr, pat, null_row) in [
                    (
                        col(0, "text", DataType::VarChar),
                        BoundExpr::Literal(pattern.clone()),
                        1,
                    ),
                    (
                        col(0, "text", DataType::VarChar),
                        BoundExpr::Param { index: 0 },
                        1,
                    ),
                    (
                        col(0, "text", DataType::VarChar),
                        col(1, "pattern", DataType::VarChar),
                        1,
                    ),
                    (
                        BoundExpr::Literal(text.clone()),
                        col(1, "pattern", DataType::VarChar),
                        2,
                    ),
                ] {
                    let expr = BoundExpr::Like {
                        expr: Box::new(expr),
                        pattern: Box::new(pat),
                        negated,
                        case_insensitive: true,
                    };
                    let params = std::slice::from_ref(&pattern);
                    let vector = VecExpr::from_bound(&expr).eval(&batch, params).unwrap();
                    for (i, expected) in [(0, &expected), (null_row, &Value::Null)] {
                        assert_eq!(&eval_expr(&expr, &rows[i], params).unwrap(), expected);
                        assert_eq!(&vector.value_at(i).unwrap(), expected, "{expr}, row {i}");
                    }
                }
            }
        }
    }

    #[test]
    fn shared_lowering_preserves_negation_type_and_spelling() {
        let expr = BoundExpr::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(BoundExpr::Literal(Value::UInt64(5))),
        };
        let mir = MirExpr::from_bound_expr_no_cols(&expr).unwrap();
        let schema = arrow_schema_from_types(&[]);
        let batch = zero_col_record_batch(schema, 1).unwrap();
        assert_eq!(expr.inferred_type(), Some(DataType::UInt64));
        assert_eq!(eval_expr(&expr, &[], &[]).unwrap(), Value::Int64(-5));
        for vector in [
            VecExpr::from_bound(&expr),
            VecExpr::from_mir(&mir, &BTreeMap::new(), &[]).unwrap(),
        ] {
            assert_eq!(vector.to_string(), "-(5)");
            assert_eq!(vector.inferred_type(), Some(DataType::Int64));
            assert_eq!(
                vector.eval(&batch, &[]).unwrap().value_at(0).unwrap(),
                Value::Int64(-5)
            );
        }
    }

    #[test]
    fn from_mir_reports_missing_column_metadata_and_unresolved_slot() {
        let cols = [ColInfo {
            name: "x".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let slots = BTreeMap::from([(ColId(1), 0)]);

        let error = VecExpr::from_mir(&MirExpr::Col(ColId(1)), &slots, &cols).unwrap_err();
        assert!(matches!(
            error,
            Error::SqlPlan(message) if message.contains("missing column metadata for ColId c1")
        ));

        let error = VecExpr::from_mir(&MirExpr::Col(ColId(0)), &slots, &cols).unwrap_err();
        assert!(matches!(
            error,
            Error::SqlPlan(message)
                if message == "internal error: unresolved ColId c0 during VecExpr lowering"
        ));
    }

    #[test]
    fn binary_concat_broadcasts_strings_over_sliced_views() {
        let schema = arrow_schema_from_types(&[("text", DataType::VarChar, true)]);
        let input = [
            Some("excluded"),
            Some(""),
            Some("hello"),
            None,
            Some("café"),
            Some("a long UTF-8 string with 日本語"),
        ];
        let views = StringViewArray::from(input.to_vec());
        let batch = RecordBatch::try_new(schema, vec![Arc::new(views)])
            .unwrap()
            .slice(1, input.len() - 1);

        for literal in ["", "|", "🧪"] {
            let column = col(0, "text", DataType::VarChar);
            let scalar = BoundExpr::Literal(Value::VarChar(literal.into()));
            for (left, right, scalar_first) in [
                (column.clone(), scalar.clone(), false),
                (scalar, column, true),
            ] {
                let expr = BoundExpr::Binary {
                    left: Box::new(left),
                    op: BinaryOp::Concat,
                    right: Box::new(right),
                };
                let value = VecExpr::from_bound(&expr).eval(&batch, &[]).unwrap();
                let actual = string_views(&value).expect("concatenation yields string views");
                let expected: Vec<_> = input[1..]
                    .iter()
                    .map(|value| {
                        value.map(|text| {
                            if scalar_first {
                                format!("{literal}{text}")
                            } else {
                                format!("{text}{literal}")
                            }
                        })
                    })
                    .collect();
                assert!(
                    actual.iter().eq(expected.iter().map(Option::as_deref)),
                    "{expr}: expected {expected:?}, got {actual:?}"
                );
            }
        }
    }

    #[test]
    fn differential_strings_like_overflow_views_in_between_cast_and_funcs() {
        let long_s = format!("prefix-héllo-{}-suffix", "z".repeat(1200));
        let schema = [
            ("s", DataType::VarChar, true),
            ("n", DataType::Int64, true),
            ("b", DataType::Bool, true),
            ("bin", DataType::VarBytes, true),
        ];
        let rows = vec![
            vec![
                Value::VarChar(long_s.clone()),
                Value::Int64(10),
                Value::Bool(true),
                Value::VarBytes(b"abc".to_vec()),
            ],
            vec![
                Value::VarChar("  Alice_100%  ".into()),
                Value::Int64(20),
                Value::Bool(false),
                Value::VarBytes(vec![0u8; 50]),
            ],
            vec![
                Value::VarChar("héllo".into()),
                Value::Int64(30),
                Value::Null,
                Value::Null,
            ],
            vec![Value::Null; 4],
        ];

        // LIKE / ILIKE patterns (exact, prefix, suffix, contains, escaped, wildcard)
        for (pat, ci, neg) in [
            ("prefix-%", false, false),
            ("%suffix", false, false),
            ("%HÉLLO%", true, false),
            ("%ALICE\\_100\\%%", true, false),
            ("h_llo", false, true),
            ("héllo", false, false),
        ] {
            let e = BoundExpr::Like {
                expr: Box::new(col(0, "s", DataType::VarChar)),
                pattern: Box::new(BoundExpr::Literal(Value::VarChar(pat.into()))),
                negated: neg,
                case_insensitive: ci,
            };
            assert_scalar_vec_equiv(&e, &schema, &rows, &[]);
        }

        // IN list (constant fast path + NULL-containing 3VL path)
        for (list, neg) in [
            (
                vec![
                    BoundExpr::Literal(Value::Int64(10)),
                    BoundExpr::Literal(Value::Int64(30)),
                ],
                false,
            ),
            (
                vec![
                    BoundExpr::Literal(Value::Int64(10)),
                    BoundExpr::Literal(Value::Null),
                ],
                true,
            ),
        ] {
            let e = BoundExpr::InList {
                expr: Box::new(col(1, "n", DataType::Int64)),
                list,
                negated: neg,
            };
            assert_scalar_vec_equiv(&e, &schema, &rows, &[]);
        }

        // BETWEEN with NULL bound (`10 BETWEEN NULL AND 5` -> FALSE!)
        let bet = BoundExpr::Between {
            expr: Box::new(col(1, "n", DataType::Int64)),
            low: Box::new(BoundExpr::Literal(Value::Null)),
            high: Box::new(BoundExpr::Literal(Value::Int64(15))),
            negated: false,
        };
        assert_scalar_vec_equiv(&bet, &schema, &rows, &[]);

        // Scalar functions: LOWER, UPPER, TRIM, LENGTH, SUBSTRING, CONCAT, NULLIF, ABS
        for expr in [
            BoundExpr::ScalarFunc {
                func: ScalarFunc::Lower,
                args: vec![col(0, "s", DataType::VarChar)],
            },
            BoundExpr::ScalarFunc {
                func: ScalarFunc::Upper,
                args: vec![col(0, "s", DataType::VarChar)],
            },
            BoundExpr::ScalarFunc {
                func: ScalarFunc::Trim,
                args: vec![col(0, "s", DataType::VarChar)],
            },
            BoundExpr::ScalarFunc {
                func: ScalarFunc::Length,
                args: vec![col(0, "s", DataType::VarChar)],
            },
            BoundExpr::ScalarFunc {
                func: ScalarFunc::Length,
                args: vec![col(3, "bin", DataType::VarBytes)],
            },
            BoundExpr::ScalarFunc {
                func: ScalarFunc::Substring,
                args: vec![
                    col(0, "s", DataType::VarChar),
                    BoundExpr::Literal(Value::Int64(-1)),
                    BoundExpr::Literal(Value::Int64(4)),
                ],
            },
            BoundExpr::ScalarFunc {
                func: ScalarFunc::Concat,
                args: vec![
                    col(0, "s", DataType::VarChar),
                    BoundExpr::Literal(Value::VarChar(":".into())),
                    col(1, "n", DataType::Int64),
                ],
            },
            BoundExpr::Binary {
                left: Box::new(col(0, "s", DataType::VarChar)),
                op: BinaryOp::Concat,
                right: Box::new(col(1, "n", DataType::Int64)),
            },
            BoundExpr::ScalarFunc {
                func: ScalarFunc::NullIf,
                args: vec![
                    col(1, "n", DataType::Int64),
                    BoundExpr::Literal(Value::Int64(20)),
                ],
            },
            BoundExpr::ScalarFunc {
                func: ScalarFunc::Abs,
                args: vec![BoundExpr::Unary {
                    op: UnaryOp::Neg,
                    expr: Box::new(col(1, "n", DataType::Int64)),
                }],
            },
            BoundExpr::Cast {
                expr: Box::new(col(1, "n", DataType::Int64)),
                target: DataType::VarChar,
            },
        ] {
            assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        }

        // Dynamic mixed-type CASE: `CASE WHEN b THEN CAST($1 AS UINT64) ELSE $2 END`
        let dyn_case = BoundExpr::Case {
            operand: None,
            when_then: vec![(
                col(2, "b", DataType::Bool),
                BoundExpr::Cast {
                    expr: Box::new(BoundExpr::Param { index: 0 }),
                    target: DataType::UInt64,
                },
            )],
            else_expr: Some(Box::new(BoundExpr::Param { index: 1 })),
        };
        assert_scalar_vec_equiv(
            &dyn_case,
            &schema,
            &rows,
            &[Value::UInt64(u64::MAX), Value::Float64(8.5)],
        );
    }

    #[test]
    fn in_comparison_uses_only_unmatched_rows() {
        let schema = [
            ("ts", DataType::Timestamp, true),
            ("s", DataType::VarChar, true),
        ];
        let epoch = Value::VarChar("1970-01-01 00:00:00".into());
        let rows = [
            vec![Value::Timestamp(1), Value::VarChar("unavailable".into())],
            vec![Value::Timestamp(0), epoch.clone()],
            vec![Value::Timestamp(2), epoch.clone()],
            vec![Value::Null, Value::Null],
        ];
        let ts = col(0, "ts", DataType::Timestamp);
        let s = col(1, "s", DataType::VarChar);

        for (lhs, first, second) in [
            (ts.clone(), Value::Timestamp(1), s.clone()),
            (s, Value::VarChar("unavailable".into()), ts),
        ] {
            for negated in [false, true] {
                let expr = BoundExpr::InList {
                    expr: Box::new(lhs.clone()),
                    list: vec![BoundExpr::Literal(first.clone()), second.clone()],
                    negated,
                };
                assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
            }
        }
    }

    #[test]
    fn boolean_short_circuit_masks_runtime_case_conversion() {
        let schema = arrow_schema_from_types(&[("b", DataType::Bool, false)]);
        let rows = [vec![Value::Bool(false)], vec![Value::Bool(true)]];
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        let b = col(0, "b", DataType::Bool);
        let rhs = BoundExpr::Case {
            operand: None,
            when_then: vec![(b.clone(), BoundExpr::Literal(Value::Bool(true)))],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::Int64(8)))),
        };

        for (op, lhs, expected) in [
            (BinaryOp::And, b.clone(), [Some(false), Some(true)]),
            (
                BinaryOp::Or,
                BoundExpr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(b.clone()),
                },
                [Some(true), Some(true)],
            ),
        ] {
            let bound = BoundExpr::Binary {
                left: Box::new(lhs.clone()),
                op,
                right: Box::new(rhs.clone()),
            };
            let direct = VecExpr::Binary {
                left: Box::new(VecExpr::from_bound(&lhs)),
                op,
                right: Box::new(VecExpr::from_bound(&rhs)),
            };
            for expr in [VecExpr::from_bound(&bound), direct] {
                let actual = expr.eval_bool_3vl(&batch, &[]).unwrap();
                assert_eq!(actual.iter().collect::<Vec<_>>(), expected);
            }
        }
    }

    #[test]
    fn and_short_circuit_masks_nested_case_comparison() {
        let schema = [
            ("b", DataType::Bool, false),
            ("ts", DataType::Timestamp, false),
            ("s", DataType::VarChar, false),
        ];
        let rows = [
            vec![
                Value::Bool(false),
                Value::Timestamp(0),
                Value::VarChar("unavailable".into()),
            ],
            vec![
                Value::Bool(true),
                Value::Timestamp(0),
                Value::VarChar("1970-01-01 00:00:00".into()),
            ],
        ];
        let expr = BoundExpr::Binary {
            left: Box::new(col(0, "b", DataType::Bool)),
            op: BinaryOp::And,
            right: Box::new(BoundExpr::Case {
                operand: Some(Box::new(col(1, "ts", DataType::Timestamp))),
                when_then: vec![(
                    col(2, "s", DataType::VarChar),
                    BoundExpr::Literal(Value::Bool(true)),
                )],
                else_expr: Some(Box::new(BoundExpr::Literal(Value::Bool(false)))),
            }),
        };
        assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
    }

    #[test]
    fn searched_case_masks_fallible_predicate_conversion() {
        let schema = [("b", DataType::Bool, false)];
        let b = col(0, "b", DataType::Bool);
        let condition = BoundExpr::Case {
            operand: None,
            when_then: vec![(b.clone(), BoundExpr::Literal(Value::Bool(true)))],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::Int64(8)))),
        };
        let expr = BoundExpr::Case {
            operand: None,
            when_then: vec![
                (
                    BoundExpr::Unary {
                        op: UnaryOp::Not,
                        expr: Box::new(b),
                    },
                    BoundExpr::Literal(Value::Int64(1)),
                ),
                (condition.clone(), BoundExpr::Literal(Value::Int64(2))),
            ],
            else_expr: None,
        };
        let rows = [vec![Value::Bool(false)], vec![Value::Bool(true)]];
        assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);

        let nested = VecExpr::from_bound(&BoundExpr::Case {
            operand: None,
            when_then: vec![(condition, BoundExpr::Literal(Value::Bool(true)))],
            else_expr: None,
        });
        assert!(nested.is_fallible());
        let batch = rows_to_record_batch(&arrow_schema_from_types(&schema), &rows).unwrap();
        let error = nested.eval(&batch, &[]).unwrap_err();
        assert!(
            matches!(error, Error::SqlExec(message) if message == "expected boolean expression, got INT64")
        );
    }

    #[test]
    fn case_and_coalesce_select_full_width_branch_results() {
        let schema = [
            ("b", DataType::Bool, false),
            ("first", DataType::Int64, true),
            ("second", DataType::Int64, true),
        ];
        let rows = [
            vec![Value::Bool(true), Value::Null, Value::Int64(11)],
            vec![Value::Bool(false), Value::Int64(5), Value::Int64(12)],
            vec![Value::Bool(false), Value::Null, Value::Null],
            vec![Value::Bool(true), Value::Int64(7), Value::Int64(14)],
        ];
        let first = col(1, "first", DataType::Int64);
        let second = col(2, "second", DataType::Int64);
        let searched = BoundExpr::Case {
            operand: None,
            when_then: vec![
                (col(0, "b", DataType::Bool), first.clone()),
                (
                    BoundExpr::IsNotNull(Box::new(first.clone())),
                    second.clone(),
                ),
            ],
            else_expr: Some(Box::new(second.clone())),
        };
        let coalesce = BoundExpr::ScalarFunc {
            func: ScalarFunc::Coalesce,
            args: vec![first, second, BoundExpr::Literal(Value::Int64(99))],
        };
        for expr in [searched, coalesce] {
            assert!(!VecExpr::from_bound(&expr).is_fallible());
            assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        }
    }

    #[test]
    fn heterogeneous_branches_preserve_active_row_types() {
        let schema = [("b", DataType::Bool, false), ("n", DataType::Int32, true)];
        let rows = [
            vec![Value::Bool(true), Value::Null],
            vec![Value::Bool(false), Value::Int32(6)],
        ];
        let batch = rows_to_record_batch(&arrow_schema_from_types(&schema), &rows).unwrap();
        let b = col(0, "b", DataType::Bool);
        let mixed = BoundExpr::Case {
            operand: None,
            when_then: vec![(b.clone(), BoundExpr::Literal(Value::Int32(5)))],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::Int64(7)))),
        };
        let narrowed_case = BoundExpr::Case {
            operand: None,
            when_then: vec![(b, mixed.clone())],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::Int32(6)))),
        };
        let narrowed_coalesce = BoundExpr::ScalarFunc {
            func: ScalarFunc::Coalesce,
            args: vec![col(1, "n", DataType::Int32), mixed],
        };
        for expr in [narrowed_case, narrowed_coalesce] {
            let expr = VecExpr::from_bound(&expr);
            assert!(!expr.is_fallible());
            let result = expr.eval(&batch, &[]).unwrap();
            assert!(matches!(result.value_at(0).unwrap(), Value::Int32(5)));
            assert!(matches!(result.value_at(1).unwrap(), Value::Int32(6)));
        }
    }

    #[test]
    fn mixed_integer_branches_preserve_checked_arithmetic() {
        let schema = [("b", DataType::Bool, false), ("n", DataType::Int32, true)];
        let rows = [
            vec![Value::Bool(true), Value::Int32(i32::MAX)],
            vec![Value::Bool(false), Value::Null],
        ];
        let batch = rows_to_record_batch(&arrow_schema_from_types(&schema), &rows).unwrap();
        let narrow = col(1, "n", DataType::Int32);
        let wide = BoundExpr::Literal(Value::Int64(i64::MAX - 1));
        let case = BoundExpr::Case {
            operand: None,
            when_then: vec![(col(0, "b", DataType::Bool), narrow.clone())],
            else_expr: Some(Box::new(wide.clone())),
        };
        let coalesce = BoundExpr::ScalarFunc {
            func: ScalarFunc::Coalesce,
            args: vec![narrow, wide],
        };
        let expected = Error::SqlExec("INT32 arithmetic overflow".into()).to_string();
        let mixed_errors = [case, coalesce].map(|branch| {
            let root = VecExpr::from_bound(&branch).eval(&batch, &[]).unwrap();
            assert_eq!(root.data_type(), Some(DataType::Int64));
            assert_eq!(root.value_at(0).unwrap(), Value::Int64(i64::from(i32::MAX)));
            assert_eq!(root.value_at(1).unwrap(), Value::Int64(i64::MAX - 1));

            let expr = BoundExpr::Binary {
                left: Box::new(branch),
                op: BinaryOp::Add,
                right: Box::new(BoundExpr::Literal(Value::Int32(1))),
            };
            let scalar = eval_expr(&expr, &rows[0], &[]).unwrap_err();
            assert_eq!(scalar.to_string(), expected);
            let vector = VecExpr::from_bound(&expr);
            let narrow = vector.eval(&batch.slice(0, 1), &[]).unwrap_err();
            assert_eq!(narrow.to_string(), expected);
            let wide = vector.eval(&batch.slice(1, 1), &[]).unwrap();
            assert_eq!(wide.value_at(0).unwrap(), Value::Int64(i64::MAX));

            vector.eval(&batch, &[]).err().map(|e| e.to_string())
        });
        assert_eq!(mixed_errors, [Some(expected.clone()), Some(expected)]);
    }

    #[test]
    fn nested_float_branches_keep_row_precision_until_projection() {
        let schema = [("b", DataType::Bool, false)];
        let rows = [vec![Value::Bool(true)], vec![Value::Bool(false)]];
        let batch = rows_to_record_batch(&arrow_schema_from_types(&schema), &rows).unwrap();
        let b = col(0, "b", DataType::Bool);
        let case = BoundExpr::Case {
            operand: None,
            when_then: vec![(b.clone(), BoundExpr::Literal(Value::Float32(16_777_216.0)))],
            else_expr: None,
        };
        let branch = BoundExpr::ScalarFunc {
            func: ScalarFunc::Coalesce,
            args: vec![case, BoundExpr::Literal(Value::Float64(16_777_216.0))],
        };
        let branch = BoundExpr::Case {
            operand: None,
            when_then: vec![(BoundExpr::Literal(Value::Bool(true)), branch)],
            else_expr: None,
        };
        let root = VecExpr::from_bound(&branch).eval(&batch, &[]).unwrap();
        assert_eq!(root.data_type(), Some(DataType::Float64));
        assert_eq!(root.value_at(0).unwrap(), Value::Float64(16_777_216.0));
        assert_eq!(root.value_at(1).unwrap(), Value::Float64(16_777_216.0));

        let expr = BoundExpr::Binary {
            left: Box::new(branch),
            op: BinaryOp::Add,
            right: Box::new(BoundExpr::Literal(Value::Float32(1.0))),
        };
        assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        let output = VecExpr::from_bound(&expr)
            .eval_array(&batch, &[], DataType::Float64)
            .unwrap();
        let output = output.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(output.values().as_ref(), &[16_777_216.0, 16_777_217.0]);

        let incompatible = VecExpr::from_bound(&BoundExpr::Case {
            operand: None,
            when_then: vec![(b, BoundExpr::Literal(Value::UInt64(u64::MAX)))],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::Float64(0.5)))),
        });
        let ColumnarValue::Dynamic(values) = incompatible.eval(&batch, &[]).unwrap() else {
            panic!("mixed UINT64 and FLOAT64 must retain their exact values");
        };
        assert_eq!(values, [Value::UInt64(u64::MAX), Value::Float64(0.5)]);
    }

    #[test]
    fn compiled_metadata_is_shared_and_checks_function_arity() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<VecExpr>();

        let expr = VecExpr::ScalarFunc {
            func: ScalarFunc::Lower,
            args: Vec::new(),
        }
        .compile();
        let VecExpr::Compiled(first) = &expr else {
            panic!("function must be compiled")
        };
        let VecExpr::Compiled(second) = expr.clone().compile() else {
            panic!("function must stay compiled")
        };
        assert!(Arc::ptr_eq(first, &second));
        assert_eq!(expr.inferred_type(), Some(DataType::VarChar));
        assert!(expr.is_fallible());

        let rows = [vec![Value::Bool(true)], vec![Value::Bool(false)]];
        let schema = arrow_schema_from_types(&[("b", DataType::Bool, false)]);
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        assert!(matches!(expr.eval(&batch, &[]), Err(Error::SqlExec(_))));

        let skipped = VecExpr::AndChain(vec![VecExpr::Literal(Value::Bool(false)), expr]).compile();
        let actual = skipped.eval_bool_3vl(&batch, &[]).unwrap();
        assert_eq!(
            actual.iter().collect::<Vec<_>>(),
            [Some(false), Some(false)]
        );
    }

    #[test]
    fn long_and_or_chains_are_stack_safe() {
        let schema = [("x", DataType::Int64, false)];
        let rows = vec![vec![Value::Int64(1)], vec![Value::Int64(2)]];
        let mut expr = BoundExpr::Binary {
            left: Box::new(col(0, "x", DataType::Int64)),
            op: BinaryOp::Gt,
            right: Box::new(BoundExpr::Literal(Value::Int64(0))),
        };
        for _ in 0..2000 {
            expr = BoundExpr::Binary {
                left: Box::new(expr),
                op: BinaryOp::And,
                right: Box::new(BoundExpr::Literal(Value::Bool(true))),
            };
        }
        let ve = VecExpr::from_bound(&expr);
        assert!(matches!(ve, VecExpr::Compiled(compiled)
            if matches!(&compiled.expr, VecExpr::AndChain(terms) if terms.len() == 2001)));
        assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
    }

    #[test]
    fn differential_casts_timestamps_operand_case_in_short_circuit_and_null_lane_arith() {
        let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001);
        let schema = [
            ("ts", DataType::Timestamp, true),
            ("s", DataType::VarChar, true),
            ("i64", DataType::Int64, true),
            ("f64", DataType::Float64, true),
            ("bin", DataType::VarBytes, true),
        ];
        let rows = vec![
            vec![
                Value::Timestamp(1_700_000_000_000_000),
                Value::VarChar("2023-11-14 22:13:20".into()),
                Value::Int64(10),
                Value::Float64(neg_nan),
                Value::VarBytes(b"hello".to_vec()),
            ],
            vec![
                Value::Timestamp(0),
                Value::VarChar("1970-01-01 00:00:00".into()),
                Value::Int64(20),
                Value::Float64(-0.0),
                Value::VarBytes(b"world".to_vec()),
            ],
            vec![Value::Null; 5],
        ];

        // Timestamp <-> VarChar comparisons in both directions (including IS [NOT] DISTINCT FROM)
        for op in [
            BinaryOp::Eq,
            BinaryOp::Lt,
            BinaryOp::Ge,
            BinaryOp::IsDistinctFrom,
            BinaryOp::IsNotDistinctFrom,
        ] {
            let e1 = BoundExpr::Binary {
                left: Box::new(col(0, "ts", DataType::Timestamp)),
                op,
                right: Box::new(col(1, "s", DataType::VarChar)),
            };
            assert_scalar_vec_equiv(&e1, &schema, &rows, &[]);
            let e2 = BoundExpr::Binary {
                left: Box::new(col(1, "s", DataType::VarChar)),
                op,
                right: Box::new(col(0, "ts", DataType::Timestamp)),
            };
            assert_scalar_vec_equiv(&e2, &schema, &rows, &[]);
        }

        // Casts: Float64(-NaN) -> VarChar, Timestamp <-> Int64/VarChar, VarBytes <-> VarChar, VarChar -> Bool
        for expr in [
            BoundExpr::Cast {
                expr: Box::new(col(3, "f64", DataType::Float64)),
                target: DataType::VarChar,
            },
            BoundExpr::Cast {
                expr: Box::new(col(0, "ts", DataType::Timestamp)),
                target: DataType::Int64,
            },
            BoundExpr::Cast {
                expr: Box::new(col(0, "ts", DataType::Timestamp)),
                target: DataType::VarChar,
            },
            BoundExpr::Cast {
                expr: Box::new(col(1, "s", DataType::VarChar)),
                target: DataType::Timestamp,
            },
            BoundExpr::Cast {
                expr: Box::new(col(4, "bin", DataType::VarBytes)),
                target: DataType::VarChar,
            },
            BoundExpr::Cast {
                expr: Box::new(col(1, "s", DataType::VarChar)),
                target: DataType::VarBytes,
            },
            BoundExpr::Cast {
                expr: Box::new(col(2, "i64", DataType::Int64)),
                target: DataType::Int32,
            },
            BoundExpr::Cast {
                expr: Box::new(col(2, "i64", DataType::Int64)),
                target: DataType::UInt64,
            },
            BoundExpr::Cast {
                expr: Box::new(col(2, "i64", DataType::Int64)),
                target: DataType::Float32,
            },
        ] {
            assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        }

        // Operand CASE with NULL WHEN (must never match NULL = NULL) and short-circuiting WHEN
        let op_case = BoundExpr::Case {
            operand: Some(Box::new(col(2, "i64", DataType::Int64))),
            when_then: vec![
                (
                    BoundExpr::Literal(Value::Null),
                    BoundExpr::Literal(Value::VarChar("never".into())),
                ),
                (
                    BoundExpr::Literal(Value::Int64(10)),
                    BoundExpr::Literal(Value::VarChar("ten".into())),
                ),
                (
                    BoundExpr::Literal(Value::Int64(20)),
                    BoundExpr::Literal(Value::VarChar("twenty".into())),
                ),
            ],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::VarChar("other".into())))),
        };
        assert_scalar_vec_equiv(&op_case, &schema, &rows, &[]);

        // Short-circuiting IN: `i64 IN (10, 20, 1/0)` on rows {10, 20, NULL} must NOT error!
        let sc_in = BoundExpr::InList {
            expr: Box::new(col(2, "i64", DataType::Int64)),
            list: vec![
                BoundExpr::Literal(Value::Int64(10)),
                BoundExpr::Literal(Value::Int64(20)),
                BoundExpr::Binary {
                    left: Box::new(BoundExpr::Literal(Value::Int64(1))),
                    op: BinaryOp::Div,
                    right: Box::new(BoundExpr::Literal(Value::Int64(0))),
                },
            ],
            negated: false,
        };
        assert_scalar_vec_equiv(&sc_in, &schema, &rows, &[]);

        // SUBSTRING with negative length skipped on NULL text row
        let sub_null_only = BoundExpr::ScalarFunc {
            func: ScalarFunc::Substring,
            args: vec![
                col(1, "s", DataType::VarChar),
                BoundExpr::Literal(Value::Int64(1)),
                BoundExpr::Literal(Value::Int64(-5)),
            ],
        };
        assert_scalar_vec_equiv(&sub_null_only, &schema, &[vec![Value::Null; 5]], &[]);
        // Non-null text with negative length MUST error
        assert_scalar_vec_equiv(&sub_null_only, &schema, &rows, &[]);

        // Null lane containing `i64::MAX` in raw Arrow buffer must NOT trigger overflow in `add`!
        let dirty_l = Int64Array::new(
            ScalarBuffer::from(vec![i64::MAX, 5]),
            Some(NullBuffer::from(vec![false, true])),
        );
        let dirty_r = Int64Array::new(ScalarBuffer::from(vec![1, 7]), None);
        let dirty_schema =
            arrow_schema_from_types(&[("l", DataType::Int64, true), ("r", DataType::Int64, false)]);
        let dirty_batch =
            RecordBatch::try_new(dirty_schema, vec![Arc::new(dirty_l), Arc::new(dirty_r)]).unwrap();
        let add_ve = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(col(0, "l", DataType::Int64)),
            op: BinaryOp::Add,
            right: Box::new(col(1, "r", DataType::Int64)),
        });
        let res = add_ve
            .eval_array(&dirty_batch, &[], DataType::Int64)
            .unwrap();
        let out = res.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(out.is_null(0));
        assert_eq!(out.value(1), 12);

        // Verify `VecExpr::from_mir` lowering and Display formatting
        let mut slots = BTreeMap::new();
        slots.insert(ColId(0), 0);
        let col_infos = vec![ColInfo {
            name: "x".into(),
            data_type: DataType::Int64,
            nullable: true,
        }];
        let mir = MirExpr::Binary {
            left: Box::new(MirExpr::Col(ColId(0))),
            op: BinaryOp::Gt,
            right: Box::new(MirExpr::Literal(Value::Int64(5))),
        };
        let ve = VecExpr::from_mir(&mir, &slots, &col_infos).unwrap();
        assert_eq!(ve.to_string(), "(x > 5)");
        assert!(!ve.is_fallible());
        assert!(matches!(ve, VecExpr::Compiled(compiled) if !compiled.properties.fallible));
    }
}
