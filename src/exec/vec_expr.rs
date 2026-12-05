//! Column-at-a-time vectorized Arrow 60 expression evaluator (`VecExpr`).
//!
//! Preserves `fdb`'s exact SQL semantics:
//! - IEEE-754 `total_cmp` ordering for `Float32` / `Float64` (`-0.0 < +0.0`, NaN ordered by bits)
//! - Exact cross-numeric `SqlNumber` comparisons without precision loss on `i64`/`u64`
//! - Checked integer arithmetic overflow and integer/float division-by-zero errors
//! - Strict SQL 3-valued Kleene NULL logic with active-row short-circuiting for fallible branches
//! - Zero-allocation `StringViewArray` slice scanning for `LIKE` / `ILIKE`

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow_arith::boolean::{and_kleene, not, or_kleene};
use arrow_arith::numeric::{add, mul, sub};
use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Datum, Float32Array, Float64Array, Int32Array,
    Int64Array, NullArray, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt32Array,
    UInt64Array, new_empty_array, new_null_array,
};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, NullBuffer, ScalarBuffer};
use arrow_ord::cmp;
use arrow_schema::{ArrowError, DataType as ArrowDataType, TimeUnit};
use arrow_select::take;

use crate::error::{Error, Result};
use crate::exec::batch::{
    arrow_type_to_fdb, extract_value_at, value_to_array, zero_col_record_batch,
};
use crate::sql::expr::{
    BinaryOp, BoundExpr, ScalarFunc, UnaryOp, collect_bound_chain, like_match, sql_compare,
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
    /// Exact per-row fallback for heterogeneous runtime expressions (such as
    /// `CASE WHEN b THEN CAST($1 AS UINT64) ELSE $2 END` mixing incompatible numeric
    /// precision or untyped runtime parameter types).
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

    /// Materialize into an Arrow `ArrayRef` keeping its own concrete type (or `NullArray` if untyped NULL).
    pub fn into_array_inferred(self, len: usize) -> Result<ArrayRef> {
        match self {
            ColumnarValue::Array(arr) => Ok(arr),
            ColumnarValue::Scalar(Value::Null) => Ok(Arc::new(NullArray::new(len))),
            ColumnarValue::Scalar(v) => {
                let dt = value_data_type(&v).unwrap();
                value_to_array(&v, dt, len)
            }
            ColumnarValue::Dynamic(vals) => {
                let mut inferred = None;
                for v in &vals {
                    if let Some(dt) = value_data_type(v) {
                        inferred = match inferred {
                            None => Some(dt),
                            Some(prev) if prev == dt => Some(prev),
                            Some(prev) => promote_numeric_type(prev, dt),
                        };
                    }
                }
                match inferred {
                    Some(dt) => dynamic_values_to_array(&vals, dt),
                    None => Ok(Arc::new(NullArray::new(len))),
                }
            }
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
                ArrowDataType::Null => Ok(BooleanArray::new_null(len)),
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
pub fn bool_3vl_to_mask(arr: &BooleanArray) -> BooleanArray {
    match arr.nulls() {
        None => arr.clone(),
        Some(nulls) => {
            let combined = arr.values() & nulls.inner();
            BooleanArray::new(combined, None)
        }
    }
}

/// Pre-compiled constant non-null `IN (...)` lookup set for fast vectorized membership testing.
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

/// Pre-compiled matcher for constant `LIKE` / `ILIKE` patterns.
#[derive(Debug, Clone)]
pub enum CompiledLike {
    Exact(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
    ExactAsciiCi(String),
    PrefixAsciiCi(String),
    SuffixAsciiCi(String),
    ContainsAsciiCi(String),
    General {
        pattern_chars: Vec<char>,
        case_insensitive: bool,
    },
}

impl CompiledLike {
    fn compile(pattern: &str, case_insensitive: bool) -> Self {
        let has_escape = pattern.contains('\\');
        let has_underscore = pattern.contains('_');
        if !has_escape && !has_underscore {
            let leading = pattern.starts_with('%');
            let trailing = pattern.ends_with('%');
            let core = pattern.trim_start_matches('%').trim_end_matches('%');
            if !core.contains('%') {
                if !case_insensitive {
                    return match (leading, trailing) {
                        (false, false) => Self::Exact(pattern.to_string()),
                        (false, true) => Self::Prefix(core.to_string()),
                        (true, false) => Self::Suffix(core.to_string()),
                        (true, true) => Self::Contains(core.to_string()),
                    };
                } else if core.is_ascii() {
                    let lower = core.to_ascii_lowercase();
                    return match (leading, trailing) {
                        (false, false) => Self::ExactAsciiCi(lower),
                        (false, true) => Self::PrefixAsciiCi(lower),
                        (true, false) => Self::SuffixAsciiCi(lower),
                        (true, true) => Self::ContainsAsciiCi(lower),
                    };
                }
            }
        }
        let pattern_chars = if case_insensitive {
            pattern.to_lowercase().chars().collect()
        } else {
            pattern.chars().collect()
        };
        Self::General {
            pattern_chars,
            case_insensitive,
        }
    }

    #[inline]
    fn matches(&self, text: &str) -> bool {
        match self {
            Self::Exact(p) => text == p,
            Self::Prefix(p) => text.starts_with(p.as_str()),
            Self::Suffix(p) => text.ends_with(p.as_str()),
            Self::Contains(p) => text.contains(p.as_str()),
            Self::ExactAsciiCi(p) => text.eq_ignore_ascii_case(p),
            Self::PrefixAsciiCi(p) => {
                text.len() >= p.len()
                    && text.is_char_boundary(p.len())
                    && text[..p.len()].eq_ignore_ascii_case(p)
            }
            Self::SuffixAsciiCi(p) => {
                text.len() >= p.len()
                    && text.is_char_boundary(text.len() - p.len())
                    && text[text.len() - p.len()..].eq_ignore_ascii_case(p)
            }
            Self::ContainsAsciiCi(p) => {
                if p.is_empty() {
                    return true;
                }
                if text.is_ascii() {
                    let tb = text.as_bytes();
                    let pb = p.as_bytes();
                    tb.windows(pb.len()).any(|w| w.eq_ignore_ascii_case(pb))
                } else {
                    text.to_lowercase().contains(p.as_str())
                }
            }
            Self::General {
                pattern_chars,
                case_insensitive,
            } => {
                if *case_insensitive {
                    like_match_precompiled(&text.to_lowercase(), pattern_chars)
                } else {
                    like_match_precompiled(text, pattern_chars)
                }
            }
        }
    }
}

fn like_match_precompiled(text: &str, p: &[char]) -> bool {
    let t: Vec<char> = text.chars().collect();
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < t.len() {
        if pi < p.len() && p[pi] == '\\' && pi + 1 < p.len() {
            if t[ti] == p[pi + 1] {
                ti += 1;
                pi += 2;
                continue;
            }
        } else if pi < p.len() && p[pi] == '%' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
            continue;
        } else if pi < p.len() && (p[pi] == '_' || p[pi] == t[ti]) {
            ti += 1;
            pi += 1;
            continue;
        }

        if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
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
}

impl VecExpr {
    /// Compile a `MirExpr` (with `ColId -> slot` mapping) into a `VecExpr`.
    pub fn from_mir(
        expr: &MirExpr,
        col_slots: &BTreeMap<ColId, usize>,
        cols: &[ColInfo],
    ) -> Result<Self> {
        Ok(match expr {
            MirExpr::Col(c) => {
                let Some(&index) = col_slots.get(c) else {
                    return Err(Error::SqlPlan(format!(
                        "internal error: unresolved ColId {c} during VecExpr lowering"
                    )));
                };
                let info = &cols[c.0 as usize];
                VecExpr::Column {
                    index,
                    name: info.name.clone(),
                    data_type: info.data_type,
                }
            }
            MirExpr::Param { index } => VecExpr::Param { index: *index },
            MirExpr::Literal(v) => VecExpr::Literal(v.clone()),
            MirExpr::Unary { op, expr } => VecExpr::Unary {
                op: *op,
                expr: Box::new(Self::from_mir(expr, col_slots, cols)?),
            },
            MirExpr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => {
                let chain = collect_mir_chain(left, right, BinaryOp::And);
                let mut terms = Vec::with_capacity(chain.len());
                for item in chain {
                    terms.push(Self::from_mir(item, col_slots, cols)?);
                }
                VecExpr::AndChain(terms)
            }
            MirExpr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => {
                let chain = collect_mir_chain(left, right, BinaryOp::Or);
                let mut terms = Vec::with_capacity(chain.len());
                for item in chain {
                    terms.push(Self::from_mir(item, col_slots, cols)?);
                }
                VecExpr::OrChain(terms)
            }
            MirExpr::Binary { left, op, right } => VecExpr::Binary {
                left: Box::new(Self::from_mir(left, col_slots, cols)?),
                op: *op,
                right: Box::new(Self::from_mir(right, col_slots, cols)?),
            },
            MirExpr::IsNull(e) => VecExpr::IsNull(Box::new(Self::from_mir(e, col_slots, cols)?)),
            MirExpr::IsNotNull(e) => {
                VecExpr::IsNotNull(Box::new(Self::from_mir(e, col_slots, cols)?))
            }
            MirExpr::Between {
                expr,
                low,
                high,
                negated,
            } => VecExpr::Between {
                expr: Box::new(Self::from_mir(expr, col_slots, cols)?),
                low: Box::new(Self::from_mir(low, col_slots, cols)?),
                high: Box::new(Self::from_mir(high, col_slots, cols)?),
                negated: *negated,
            },
            MirExpr::InList {
                expr,
                list,
                negated,
            } => {
                let mut compiled = Vec::with_capacity(list.len());
                for item in list {
                    compiled.push(Self::from_mir(item, col_slots, cols)?);
                }
                let const_set = ConstInSet::try_compile(&compiled);
                VecExpr::InList {
                    expr: Box::new(Self::from_mir(expr, col_slots, cols)?),
                    list: compiled,
                    negated: *negated,
                    const_set,
                }
            }
            MirExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => {
                let pat = Self::from_mir(pattern, col_slots, cols)?;
                let const_pattern = match &pat {
                    VecExpr::Literal(Value::VarChar(s)) => {
                        Some(CompiledLike::compile(s, *case_insensitive))
                    }
                    _ => None,
                };
                VecExpr::Like {
                    expr: Box::new(Self::from_mir(expr, col_slots, cols)?),
                    pattern: Box::new(pat),
                    negated: *negated,
                    case_insensitive: *case_insensitive,
                    const_pattern,
                }
            }
            MirExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let operand = operand
                    .as_ref()
                    .map(|o| Self::from_mir(o, col_slots, cols).map(Box::new))
                    .transpose()?;
                let mut wt = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    wt.push((
                        Self::from_mir(w, col_slots, cols)?,
                        Self::from_mir(t, col_slots, cols)?,
                    ));
                }
                let else_expr = else_expr
                    .as_ref()
                    .map(|e| Self::from_mir(e, col_slots, cols).map(Box::new))
                    .transpose()?;
                VecExpr::Case {
                    operand,
                    when_then: wt,
                    else_expr,
                }
            }
            MirExpr::Cast { expr, target } => VecExpr::Cast {
                expr: Box::new(Self::from_mir(expr, col_slots, cols)?),
                target: *target,
            },
            MirExpr::ScalarFunc { func, args } => {
                let mut out = Vec::with_capacity(args.len());
                for a in args {
                    out.push(Self::from_mir(a, col_slots, cols)?);
                }
                VecExpr::ScalarFunc {
                    func: *func,
                    args: out,
                }
            }
        })
    }

    /// Compile a positional `BoundExpr` into a `VecExpr`.
    pub fn from_bound(expr: &BoundExpr) -> Self {
        match expr {
            BoundExpr::ColumnRef {
                index,
                name,
                data_type,
            } => VecExpr::Column {
                index: *index,
                name: name.clone(),
                data_type: *data_type,
            },
            BoundExpr::Param { index } => VecExpr::Param { index: *index },
            BoundExpr::Literal(v) => VecExpr::Literal(v.clone()),
            BoundExpr::Unary { op, expr } => VecExpr::Unary {
                op: *op,
                expr: Box::new(Self::from_bound(expr)),
            },
            BoundExpr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => {
                let chain = collect_bound_chain(left, right, BinaryOp::And);
                VecExpr::AndChain(chain.into_iter().map(Self::from_bound).collect())
            }
            BoundExpr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => {
                let chain = collect_bound_chain(left, right, BinaryOp::Or);
                VecExpr::OrChain(chain.into_iter().map(Self::from_bound).collect())
            }
            BoundExpr::Binary { left, op, right } => VecExpr::Binary {
                left: Box::new(Self::from_bound(left)),
                op: *op,
                right: Box::new(Self::from_bound(right)),
            },
            BoundExpr::IsNull(e) => VecExpr::IsNull(Box::new(Self::from_bound(e))),
            BoundExpr::IsNotNull(e) => VecExpr::IsNotNull(Box::new(Self::from_bound(e))),
            BoundExpr::Between {
                expr,
                low,
                high,
                negated,
            } => VecExpr::Between {
                expr: Box::new(Self::from_bound(expr)),
                low: Box::new(Self::from_bound(low)),
                high: Box::new(Self::from_bound(high)),
                negated: *negated,
            },
            BoundExpr::InList {
                expr,
                list,
                negated,
            } => {
                let compiled: Vec<VecExpr> = list.iter().map(Self::from_bound).collect();
                let const_set = ConstInSet::try_compile(&compiled);
                VecExpr::InList {
                    expr: Box::new(Self::from_bound(expr)),
                    list: compiled,
                    negated: *negated,
                    const_set,
                }
            }
            BoundExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => {
                let pat = Self::from_bound(pattern);
                let const_pattern = match &pat {
                    VecExpr::Literal(Value::VarChar(s)) => {
                        Some(CompiledLike::compile(s, *case_insensitive))
                    }
                    _ => None,
                };
                VecExpr::Like {
                    expr: Box::new(Self::from_bound(expr)),
                    pattern: Box::new(pat),
                    negated: *negated,
                    case_insensitive: *case_insensitive,
                    const_pattern,
                }
            }
            BoundExpr::Case {
                operand,
                when_then,
                else_expr,
            } => VecExpr::Case {
                operand: operand.as_ref().map(|o| Box::new(Self::from_bound(o))),
                when_then: when_then
                    .iter()
                    .map(|(w, t)| (Self::from_bound(w), Self::from_bound(t)))
                    .collect(),
                else_expr: else_expr.as_ref().map(|e| Box::new(Self::from_bound(e))),
            },
            BoundExpr::Cast { expr, target } => VecExpr::Cast {
                expr: Box::new(Self::from_bound(expr)),
                target: *target,
            },
            BoundExpr::ScalarFunc { func, args } => VecExpr::ScalarFunc {
                func: *func,
                args: args.iter().map(Self::from_bound).collect(),
            },
        }
    }

    /// Infer the static `DataType` of this expression if known.
    pub fn inferred_type(&self) -> Option<DataType> {
        match self {
            VecExpr::Column { data_type, .. } => Some(*data_type),
            VecExpr::Param { .. } => None,
            VecExpr::Literal(v) => value_data_type(v),
            VecExpr::Unary {
                op: UnaryOp::Not, ..
            } => Some(DataType::Bool),
            VecExpr::Unary {
                op: UnaryOp::Neg,
                expr,
            } => match expr.inferred_type() {
                Some(DataType::UInt64) => Some(DataType::Int64),
                other => other,
            },
            VecExpr::Unary { expr, .. } => expr.inferred_type(),
            VecExpr::AndChain(_)
            | VecExpr::OrChain(_)
            | VecExpr::IsNull(_)
            | VecExpr::IsNotNull(_)
            | VecExpr::Between { .. }
            | VecExpr::InList { .. }
            | VecExpr::Like { .. } => Some(DataType::Bool),
            VecExpr::Binary { op, left, right } => match op {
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
                BinaryOp::Concat => Some(DataType::VarChar),
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                    match (left.inferred_type(), right.inferred_type()) {
                        (Some(a), Some(b)) => promote_numeric_type(a, b),
                        (Some(t), None) | (None, Some(t)) => Some(t),
                        (None, None) => None,
                    }
                }
            },
            VecExpr::Case {
                when_then,
                else_expr,
                ..
            } => {
                for (_, t) in when_then {
                    if let Some(dt) = t.inferred_type() {
                        return Some(dt);
                    }
                }
                else_expr.as_deref().and_then(VecExpr::inferred_type)
            }
            VecExpr::Cast { target, .. } => Some(*target),
            VecExpr::ScalarFunc { func, args } => match func {
                ScalarFunc::Lower
                | ScalarFunc::Upper
                | ScalarFunc::Substring
                | ScalarFunc::Trim
                | ScalarFunc::Concat => Some(DataType::VarChar),
                ScalarFunc::Length => Some(DataType::Int64),
                ScalarFunc::Coalesce => args.iter().find_map(VecExpr::inferred_type),
                ScalarFunc::NullIf | ScalarFunc::Abs => {
                    args.first().and_then(VecExpr::inferred_type)
                }
            },
        }
    }

    /// Conservative check: `true` if evaluating this expression on a non-empty batch can return `Err`.
    ///
    /// Used by `AndChain`, `OrChain`, `Case`, `Coalesce`, and `InList` to decide whether untaken
    /// rows must be masked out before evaluating a subexpression.
    pub fn is_fallible(&self) -> bool {
        match self {
            VecExpr::Column { .. } | VecExpr::Literal(_) => false,
            VecExpr::Param { .. } => true,
            VecExpr::IsNull(e) | VecExpr::IsNotNull(e) => e.is_fallible(),
            VecExpr::Unary { op, expr } => match op {
                UnaryOp::Not => expr.inferred_type() != Some(DataType::Bool) || expr.is_fallible(),
                UnaryOp::Pos => !is_numeric_opt(expr.inferred_type()) || expr.is_fallible(),
                UnaryOp::Neg => match expr.inferred_type() {
                    Some(DataType::Float32 | DataType::Float64) => expr.is_fallible(),
                    _ => true,
                },
            },
            VecExpr::AndChain(terms) | VecExpr::OrChain(terms) => terms
                .iter()
                .any(|t| t.inferred_type() != Some(DataType::Bool) || t.is_fallible()),
            VecExpr::Binary { left, op, right } => match op {
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                    true
                }
                BinaryOp::Concat => left.is_fallible() || right.is_fallible(),
                BinaryOp::And | BinaryOp::Or => {
                    left.inferred_type() != Some(DataType::Bool)
                        || right.inferred_type() != Some(DataType::Bool)
                        || left.is_fallible()
                        || right.is_fallible()
                }
                BinaryOp::Eq
                | BinaryOp::Ne
                | BinaryOp::Lt
                | BinaryOp::Le
                | BinaryOp::Gt
                | BinaryOp::Ge
                | BinaryOp::IsDistinctFrom
                | BinaryOp::IsNotDistinctFrom => {
                    if left.is_fallible() || right.is_fallible() {
                        return true;
                    }
                    match (left.inferred_type(), right.inferred_type()) {
                        (Some(a), Some(b)) if a == b => false,
                        (Some(a), Some(b)) if is_numeric(a) && is_numeric(b) => false,
                        _ => true,
                    }
                }
            },
            VecExpr::Between {
                expr, low, high, ..
            } => {
                if expr.is_fallible() || low.is_fallible() || high.is_fallible() {
                    return true;
                }
                let et = expr.inferred_type();
                let lt = low.inferred_type();
                let ht = high.inferred_type();
                !(comparable_types_infallible(et, lt) && comparable_types_infallible(et, ht))
            }
            VecExpr::InList {
                expr,
                list,
                const_set,
                ..
            } => {
                if expr.is_fallible() {
                    return true;
                }
                if const_set.is_some()
                    && let Some(et) = expr.inferred_type()
                    && list
                        .first()
                        .and_then(VecExpr::inferred_type)
                        .is_some_and(|lt| lt == et)
                {
                    return false;
                }
                true
            }
            VecExpr::Like { expr, pattern, .. } => {
                expr.inferred_type() != Some(DataType::VarChar)
                    || pattern.inferred_type() != Some(DataType::VarChar)
                    || expr.is_fallible()
                    || pattern.is_fallible()
            }
            VecExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                operand.as_deref().is_some_and(VecExpr::is_fallible)
                    || when_then
                        .iter()
                        .any(|(w, t)| w.is_fallible() || t.is_fallible())
                    || else_expr.as_deref().is_some_and(VecExpr::is_fallible)
            }
            VecExpr::Cast { expr, target } => {
                expr.inferred_type() != Some(*target) || expr.is_fallible()
            }
            VecExpr::ScalarFunc { func, args } => match func {
                ScalarFunc::Lower | ScalarFunc::Upper | ScalarFunc::Trim => {
                    args.first().and_then(VecExpr::inferred_type) != Some(DataType::VarChar)
                        || args.iter().any(VecExpr::is_fallible)
                }
                ScalarFunc::Length => {
                    !matches!(
                        args.first().and_then(VecExpr::inferred_type),
                        Some(DataType::VarChar | DataType::VarBytes)
                    ) || args.iter().any(VecExpr::is_fallible)
                }
                ScalarFunc::Concat => args.iter().any(VecExpr::is_fallible),
                ScalarFunc::Coalesce => args.iter().any(VecExpr::is_fallible),
                ScalarFunc::Abs => match args.first().and_then(VecExpr::inferred_type) {
                    Some(DataType::Float32 | DataType::Float64 | DataType::UInt64) => {
                        args.iter().any(VecExpr::is_fallible)
                    }
                    _ => true,
                },
                ScalarFunc::Substring | ScalarFunc::NullIf => true,
            },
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
        self.eval_non_empty(batch, params)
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

    fn eval_non_empty(&self, batch: &RecordBatch, params: &[Value]) -> Result<ColumnarValue> {
        let len = batch.num_rows();
        match self {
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
                eval_unary(*op, val, len)
            }
            VecExpr::AndChain(terms) => eval_and_chain(terms, batch, params),
            VecExpr::OrChain(terms) => eval_or_chain(terms, batch, params),
            VecExpr::Binary { left, op, right } => match op {
                BinaryOp::And => eval_and_chain(
                    &[left.as_ref().clone(), right.as_ref().clone()],
                    batch,
                    params,
                ),
                BinaryOp::Or => eval_or_chain(
                    &[left.as_ref().clone(), right.as_ref().clone()],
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
            ),
            VecExpr::Cast { expr, target } => {
                let val = expr.eval_non_empty(batch, params)?;
                eval_cast(val, *target)
            }
            VecExpr::ScalarFunc { func, args } => eval_scalar_func(*func, args, batch, params),
        }
    }
}

impl fmt::Display for VecExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            VecExpr::Column { name, .. } => write!(f, "{name}"),
            VecExpr::Param { index } => write!(f, "${}", index + 1),
            VecExpr::Literal(v) => match v {
                Value::VarChar(s) => write!(f, "'{s}'"),
                _ => write!(f, "{}", format_value(v)),
            },
            VecExpr::Unary { op, expr } => match op {
                UnaryOp::Neg => write!(f, "-({expr})"),
                UnaryOp::Pos => write!(f, "+({expr})"),
                UnaryOp::Not => write!(f, "NOT ({expr})"),
            },
            VecExpr::AndChain(terms) => {
                write!(f, "(")?;
                for (i, t) in terms.iter().enumerate() {
                    if i > 0 {
                        write!(f, " AND ")?;
                    }
                    write!(f, "{t}")?;
                }
                write!(f, ")")
            }
            VecExpr::OrChain(terms) => {
                write!(f, "(")?;
                for (i, t) in terms.iter().enumerate() {
                    if i > 0 {
                        write!(f, " OR ")?;
                    }
                    write!(f, "{t}")?;
                }
                write!(f, ")")
            }
            VecExpr::Binary { left, op, right } => {
                let sym = match op {
                    BinaryOp::Add => "+",
                    BinaryOp::Sub => "-",
                    BinaryOp::Mul => "*",
                    BinaryOp::Div => "/",
                    BinaryOp::Mod => "%",
                    BinaryOp::Eq => "=",
                    BinaryOp::Ne => "!=",
                    BinaryOp::Lt => "<",
                    BinaryOp::Le => "<=",
                    BinaryOp::Gt => ">",
                    BinaryOp::Ge => ">=",
                    BinaryOp::IsDistinctFrom => "IS DISTINCT FROM",
                    BinaryOp::IsNotDistinctFrom => "IS NOT DISTINCT FROM",
                    BinaryOp::And => "AND",
                    BinaryOp::Or => "OR",
                    BinaryOp::Concat => "||",
                };
                write!(f, "({left} {sym} {right})")
            }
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
                let kw = match (*negated, *case_insensitive) {
                    (false, false) => "LIKE",
                    (true, false) => "NOT LIKE",
                    (false, true) => "ILIKE",
                    (true, true) => "NOT ILIKE",
                };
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

#[inline]
fn is_numeric_opt(dt: Option<DataType>) -> bool {
    dt.is_some_and(is_numeric)
}

#[inline]
fn comparable_types_infallible(a: Option<DataType>, b: Option<DataType>) -> bool {
    match (a, b) {
        (Some(x), Some(y)) if x == y => true,
        (Some(x), Some(y)) if is_numeric(x) && is_numeric(y) => true,
        _ => false,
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

fn eval_unary(op: UnaryOp, val: ColumnarValue, len: usize) -> Result<ColumnarValue> {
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
                UnaryOp::Not => {
                    let b = ColumnarValue::Array(arr).into_bool_3vl(len)?;
                    Ok(ColumnarValue::Array(Arc::new(not(&b)?)))
                }
                UnaryOp::Pos => {
                    let dt = arrow_type_to_fdb(arr.data_type())?;
                    if is_numeric(dt) {
                        Ok(ColumnarValue::Array(arr))
                    } else {
                        Err(Error::SqlExec(format!(
                            "unary operator {op:?} unsupported for {}",
                            dt.name()
                        )))
                    }
                }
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

fn eval_unary_scalar(op: UnaryOp, v: Value) -> Result<Value> {
    match (op, v) {
        (_, Value::Null) => Ok(Value::Null),
        (UnaryOp::Not, Value::Bool(b)) => Ok(Value::Bool(!b)),
        (
            UnaryOp::Pos,
            v @ (Value::Int32(_)
            | Value::Int64(_)
            | Value::UInt64(_)
            | Value::Float32(_)
            | Value::Float64(_)),
        ) => Ok(v),
        (UnaryOp::Neg, Value::Int32(x)) => x
            .checked_neg()
            .map(Value::Int32)
            .ok_or_else(|| Error::SqlExec("INT32 negation overflow".into())),
        (UnaryOp::Neg, Value::Int64(x)) => x
            .checked_neg()
            .map(Value::Int64)
            .ok_or_else(|| Error::SqlExec("INT64 negation overflow".into())),
        (UnaryOp::Neg, Value::UInt64(x)) => i64::try_from(x)
            .ok()
            .and_then(i64::checked_neg)
            .map(Value::Int64)
            .ok_or_else(|| Error::SqlExec("UINT64 negation overflow".into())),
        (UnaryOp::Neg, Value::Float32(x)) => Ok(Value::Float32(-x)),
        (UnaryOp::Neg, Value::Float64(x)) => Ok(Value::Float64(-x)),
        (op, other) => Err(Error::SqlExec(format!(
            "unary operator {op:?} unsupported for {}",
            other.type_name()
        ))),
    }
}

// =========================================================================
// Kleene 3-Valued Boolean Chains (with Fallible-Branch Short-Circuiting)
// =========================================================================

fn eval_and_chain(
    terms: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    if terms.is_empty() {
        return Ok(ColumnarValue::Scalar(Value::Bool(true)));
    }
    let mut acc = terms[0].eval_non_empty(batch, params)?.into_bool_3vl(len)?;

    for term in &terms[1..] {
        // Fast check: if every row is already definitively FALSE, short-circuit immediately.
        let any_unresolved = if acc.null_count() == 0 {
            acc.true_count() > 0
        } else {
            (0..len).any(|i| acc.is_null(i) || acc.value(i))
        };
        if !any_unresolved {
            break;
        }

        if !term.is_fallible() {
            let rhs = term.eval_non_empty(batch, params)?.into_bool_3vl(len)?;
            acc = and_kleene(&acc, &rhs)?;
            continue;
        }

        // Fallible term: evaluate strictly on rows where `acc != Some(false)`.
        let mut active = Vec::new();
        for i in 0..len {
            if acc.is_null(i) || acc.value(i) {
                active.push(i as u32);
            }
        }
        if active.len() == len {
            let rhs = term.eval_non_empty(batch, params)?.into_bool_3vl(len)?;
            acc = and_kleene(&acc, &rhs)?;
        } else if !active.is_empty() {
            let sub = take_sub_batch(batch, &active)?;
            let rhs_sub = term
                .eval_non_empty(&sub, params)?
                .into_bool_3vl(active.len())?;
            let mut merged: Vec<Option<bool>> = (0..len)
                .map(|i| (!acc.is_null(i)).then(|| acc.value(i)))
                .collect();
            for (sub_i, &orig_idx) in active.iter().enumerate() {
                let l = merged[orig_idx as usize];
                let r = (!rhs_sub.is_null(sub_i)).then(|| rhs_sub.value(sub_i));
                merged[orig_idx as usize] = match (l, r) {
                    (Some(true), Some(true)) => Some(true),
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    _ => None,
                };
            }
            acc = BooleanArray::from(merged);
        }
    }
    Ok(ColumnarValue::Array(Arc::new(acc)))
}

fn eval_or_chain(
    terms: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    if terms.is_empty() {
        return Ok(ColumnarValue::Scalar(Value::Bool(false)));
    }
    let mut acc = terms[0].eval_non_empty(batch, params)?.into_bool_3vl(len)?;

    for term in &terms[1..] {
        // Fast check: if every row is already definitively TRUE, short-circuit immediately.
        if acc.null_count() == 0 && acc.true_count() == len {
            break;
        }

        if !term.is_fallible() {
            let rhs = term.eval_non_empty(batch, params)?.into_bool_3vl(len)?;
            acc = or_kleene(&acc, &rhs)?;
            continue;
        }

        // Fallible term: evaluate strictly on rows where `acc != Some(true)`.
        let mut active = Vec::new();
        for i in 0..len {
            if acc.is_null(i) || !acc.value(i) {
                active.push(i as u32);
            }
        }
        if active.len() == len {
            let rhs = term.eval_non_empty(batch, params)?.into_bool_3vl(len)?;
            acc = or_kleene(&acc, &rhs)?;
        } else if !active.is_empty() {
            let sub = take_sub_batch(batch, &active)?;
            let rhs_sub = term
                .eval_non_empty(&sub, params)?
                .into_bool_3vl(active.len())?;
            let mut merged: Vec<Option<bool>> = (0..len)
                .map(|i| (!acc.is_null(i)).then(|| acc.value(i)))
                .collect();
            for (sub_i, &orig_idx) in active.iter().enumerate() {
                let l = merged[orig_idx as usize];
                let r = (!rhs_sub.is_null(sub_i)).then(|| rhs_sub.value(sub_i));
                merged[orig_idx as usize] = match (l, r) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                };
            }
            acc = BooleanArray::from(merged);
        }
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
    let common = promote_numeric_type(ta, tb).ok_or_else(|| {
        Error::SqlExec(format!(
            "arithmetic {op:?} unsupported for {} and {}",
            ta.name(),
            tb.name()
        ))
    })?;

    let la = lhs.into_array(len, common)?;
    let ra = rhs.into_array(len, common)?;
    let result = eval_arith_arrays(la.as_ref(), op, ra.as_ref(), common)?;
    Ok(ColumnarValue::Array(result))
}

fn map_arith_err(err: ArrowError, ty_name: &'static str) -> Error {
    match err {
        ArrowError::DivideByZero => Error::SqlExec("division by zero".into()),
        ArrowError::ArithmeticOverflow(_) => {
            Error::SqlExec(format!("{ty_name} arithmetic overflow"))
        }
        other => Error::Arrow(other),
    }
}

fn eval_arith_arrays(
    la: &dyn Array,
    op: BinaryOp,
    ra: &dyn Array,
    common: DataType,
) -> Result<ArrayRef> {
    match common {
        DataType::Int32 => {
            let l = la.as_any().downcast_ref::<Int32Array>().unwrap();
            let r = ra.as_any().downcast_ref::<Int32Array>().unwrap();
            match op {
                BinaryOp::Add => Ok(add(l, r).map_err(|e| map_arith_err(e, "INT32"))?),
                BinaryOp::Sub => Ok(sub(l, r).map_err(|e| map_arith_err(e, "INT32"))?),
                BinaryOp::Mul => Ok(mul(l, r).map_err(|e| map_arith_err(e, "INT32"))?),
                BinaryOp::Div | BinaryOp::Mod => {
                    let nulls = NullBuffer::union(l.nulls(), r.nulls());
                    let lv = l.values();
                    let rv = r.values();
                    let mut out = Vec::with_capacity(l.len());
                    for i in 0..l.len() {
                        if nulls.as_ref().is_some_and(|nb| nb.is_null(i)) {
                            out.push(0);
                            continue;
                        }
                        let y = rv[i];
                        if y == 0 {
                            return Err(Error::SqlExec(
                                if op == BinaryOp::Div {
                                    "division by zero"
                                } else {
                                    "modulo by zero"
                                }
                                .into(),
                            ));
                        }
                        let res = if op == BinaryOp::Div {
                            lv[i].checked_div(y)
                        } else {
                            lv[i].checked_rem(y)
                        };
                        out.push(
                            res.ok_or_else(|| Error::SqlExec("INT32 arithmetic overflow".into()))?,
                        );
                    }
                    Ok(Arc::new(Int32Array::new(ScalarBuffer::from(out), nulls)))
                }
                _ => unreachable!(),
            }
        }
        DataType::Int64 => {
            let l = la.as_any().downcast_ref::<Int64Array>().unwrap();
            let r = ra.as_any().downcast_ref::<Int64Array>().unwrap();
            match op {
                BinaryOp::Add => Ok(add(l, r).map_err(|e| map_arith_err(e, "INT64"))?),
                BinaryOp::Sub => Ok(sub(l, r).map_err(|e| map_arith_err(e, "INT64"))?),
                BinaryOp::Mul => Ok(mul(l, r).map_err(|e| map_arith_err(e, "INT64"))?),
                BinaryOp::Div | BinaryOp::Mod => {
                    let nulls = NullBuffer::union(l.nulls(), r.nulls());
                    let lv = l.values();
                    let rv = r.values();
                    let mut out = Vec::with_capacity(l.len());
                    for i in 0..l.len() {
                        if nulls.as_ref().is_some_and(|nb| nb.is_null(i)) {
                            out.push(0);
                            continue;
                        }
                        let y = rv[i];
                        if y == 0 {
                            return Err(Error::SqlExec(
                                if op == BinaryOp::Div {
                                    "division by zero"
                                } else {
                                    "modulo by zero"
                                }
                                .into(),
                            ));
                        }
                        let res = if op == BinaryOp::Div {
                            lv[i].checked_div(y)
                        } else {
                            lv[i].checked_rem(y)
                        };
                        out.push(
                            res.ok_or_else(|| Error::SqlExec("INT64 arithmetic overflow".into()))?,
                        );
                    }
                    Ok(Arc::new(Int64Array::new(ScalarBuffer::from(out), nulls)))
                }
                _ => unreachable!(),
            }
        }
        DataType::UInt64 => {
            let l = la.as_any().downcast_ref::<UInt64Array>().unwrap();
            let r = ra.as_any().downcast_ref::<UInt64Array>().unwrap();
            match op {
                BinaryOp::Add => Ok(add(l, r).map_err(|e| map_arith_err(e, "UINT64"))?),
                BinaryOp::Sub => Ok(sub(l, r).map_err(|e| map_arith_err(e, "UINT64"))?),
                BinaryOp::Mul => Ok(mul(l, r).map_err(|e| map_arith_err(e, "UINT64"))?),
                BinaryOp::Div | BinaryOp::Mod => {
                    let nulls = NullBuffer::union(l.nulls(), r.nulls());
                    let lv = l.values();
                    let rv = r.values();
                    let mut out = Vec::with_capacity(l.len());
                    for i in 0..l.len() {
                        if nulls.as_ref().is_some_and(|nb| nb.is_null(i)) {
                            out.push(0);
                            continue;
                        }
                        let y = rv[i];
                        if y == 0 {
                            return Err(Error::SqlExec(
                                if op == BinaryOp::Div {
                                    "division by zero"
                                } else {
                                    "modulo by zero"
                                }
                                .into(),
                            ));
                        }
                        let res = if op == BinaryOp::Div {
                            lv[i].checked_div(y)
                        } else {
                            lv[i].checked_rem(y)
                        };
                        out.push(
                            res.ok_or_else(|| Error::SqlExec("UINT64 arithmetic overflow".into()))?,
                        );
                    }
                    Ok(Arc::new(UInt64Array::new(ScalarBuffer::from(out), nulls)))
                }
                _ => unreachable!(),
            }
        }
        DataType::Float32 => {
            let l = la.as_any().downcast_ref::<Float32Array>().unwrap();
            let r = ra.as_any().downcast_ref::<Float32Array>().unwrap();
            match op {
                BinaryOp::Add => Ok(add(l, r)?),
                BinaryOp::Sub => Ok(sub(l, r)?),
                BinaryOp::Mul => Ok(mul(l, r)?),
                BinaryOp::Div | BinaryOp::Mod => {
                    let nulls = NullBuffer::union(l.nulls(), r.nulls());
                    let lv = l.values();
                    let rv = r.values();
                    let mut out = Vec::with_capacity(l.len());
                    for i in 0..l.len() {
                        if nulls.as_ref().is_some_and(|nb| nb.is_null(i)) {
                            out.push(0.0);
                            continue;
                        }
                        let y = rv[i];
                        if y == 0.0 {
                            return Err(Error::SqlExec("division by zero".into()));
                        }
                        out.push(if op == BinaryOp::Div {
                            lv[i] / y
                        } else {
                            lv[i] % y
                        });
                    }
                    Ok(Arc::new(Float32Array::new(ScalarBuffer::from(out), nulls)))
                }
                _ => unreachable!(),
            }
        }
        DataType::Float64 => {
            let l = la.as_any().downcast_ref::<Float64Array>().unwrap();
            let r = ra.as_any().downcast_ref::<Float64Array>().unwrap();
            match op {
                BinaryOp::Add => Ok(add(l, r)?),
                BinaryOp::Sub => Ok(sub(l, r)?),
                BinaryOp::Mul => Ok(mul(l, r)?),
                BinaryOp::Div | BinaryOp::Mod => {
                    let nulls = NullBuffer::union(l.nulls(), r.nulls());
                    let lv = l.values();
                    let rv = r.values();
                    let mut out = Vec::with_capacity(l.len());
                    for i in 0..l.len() {
                        if nulls.as_ref().is_some_and(|nb| nb.is_null(i)) {
                            out.push(0.0);
                            continue;
                        }
                        let y = rv[i];
                        if y == 0.0 {
                            return Err(Error::SqlExec("division by zero".into()));
                        }
                        out.push(if op == BinaryOp::Div {
                            lv[i] / y
                        } else {
                            lv[i] % y
                        });
                    }
                    Ok(Arc::new(Float64Array::new(ScalarBuffer::from(out), nulls)))
                }
                _ => unreachable!(),
            }
        }
        _ => unreachable!(),
    }
}

fn eval_arith_scalar(lhs: &Value, op: BinaryOp, rhs: &Value) -> Result<Value> {
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Value::Null);
    }
    let ta = value_data_type(lhs).unwrap();
    let tb = value_data_type(rhs).unwrap();
    let common = promote_numeric_type(ta, tb).ok_or_else(|| {
        Error::SqlExec(format!(
            "arithmetic {op:?} unsupported for {} and {}",
            lhs.type_name(),
            rhs.type_name()
        ))
    })?;
    let a = coerce_value(lhs.clone(), common)?;
    let b = coerce_value(rhs.clone(), common)?;
    match (a, b) {
        (Value::Int32(x), Value::Int32(y)) => {
            let r = match op {
                BinaryOp::Add => x.checked_add(y),
                BinaryOp::Sub => x.checked_sub(y),
                BinaryOp::Mul => x.checked_mul(y),
                BinaryOp::Div => {
                    if y == 0 {
                        return Err(Error::SqlExec("division by zero".into()));
                    }
                    x.checked_div(y)
                }
                BinaryOp::Mod => {
                    if y == 0 {
                        return Err(Error::SqlExec("modulo by zero".into()));
                    }
                    x.checked_rem(y)
                }
                _ => unreachable!(),
            };
            r.map(Value::Int32)
                .ok_or_else(|| Error::SqlExec("INT32 arithmetic overflow".into()))
        }
        (Value::Int64(x), Value::Int64(y)) => {
            let r = match op {
                BinaryOp::Add => x.checked_add(y),
                BinaryOp::Sub => x.checked_sub(y),
                BinaryOp::Mul => x.checked_mul(y),
                BinaryOp::Div => {
                    if y == 0 {
                        return Err(Error::SqlExec("division by zero".into()));
                    }
                    x.checked_div(y)
                }
                BinaryOp::Mod => {
                    if y == 0 {
                        return Err(Error::SqlExec("modulo by zero".into()));
                    }
                    x.checked_rem(y)
                }
                _ => unreachable!(),
            };
            r.map(Value::Int64)
                .ok_or_else(|| Error::SqlExec("INT64 arithmetic overflow".into()))
        }
        (Value::UInt64(x), Value::UInt64(y)) => {
            let r = match op {
                BinaryOp::Add => x.checked_add(y),
                BinaryOp::Sub => x.checked_sub(y),
                BinaryOp::Mul => x.checked_mul(y),
                BinaryOp::Div => {
                    if y == 0 {
                        return Err(Error::SqlExec("division by zero".into()));
                    }
                    x.checked_div(y)
                }
                BinaryOp::Mod => {
                    if y == 0 {
                        return Err(Error::SqlExec("modulo by zero".into()));
                    }
                    x.checked_rem(y)
                }
                _ => unreachable!(),
            };
            r.map(Value::UInt64)
                .ok_or_else(|| Error::SqlExec("UINT64 arithmetic overflow".into()))
        }
        (Value::Float32(x), Value::Float32(y)) => {
            if matches!(op, BinaryOp::Div | BinaryOp::Mod) && y == 0.0 {
                return Err(Error::SqlExec("division by zero".into()));
            }
            Ok(Value::Float32(match op {
                BinaryOp::Add => x + y,
                BinaryOp::Sub => x - y,
                BinaryOp::Mul => x * y,
                BinaryOp::Div => x / y,
                BinaryOp::Mod => x % y,
                _ => unreachable!(),
            }))
        }
        (Value::Float64(x), Value::Float64(y)) => {
            if matches!(op, BinaryOp::Div | BinaryOp::Mod) && y == 0.0 {
                return Err(Error::SqlExec("division by zero".into()));
            }
            Ok(Value::Float64(match op {
                BinaryOp::Add => x + y,
                BinaryOp::Sub => x - y,
                BinaryOp::Mul => x * y,
                BinaryOp::Div => x / y,
                BinaryOp::Mod => x % y,
                _ => unreachable!(),
            }))
        }
        _ => unreachable!(),
    }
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

    for item in list {
        let mut active = Vec::new();
        for (i, &is_matched) in matched.iter().enumerate() {
            if !lhs_null.value(i) && !is_matched {
                active.push(i as u32);
            }
        }
        if active.is_empty() {
            break;
        }
        if !item.is_fallible() || active.len() == len {
            let rv = item.eval_non_empty(batch, params)?;
            let eq = eval_binary_cmp(&lhs, BinaryOp::Eq, &rv, len)?;
            for &idx in &active {
                let i = idx as usize;
                if eq.is_null(i) {
                    saw_null[i] = true;
                } else if eq.value(i) {
                    matched[i] = true;
                }
            }
        } else {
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

    // Fast path: StringViewArray with pre-compiled constant pattern (zero String allocations).
    if let (Some(cp), ColumnarValue::Array(arr)) = (const_pattern, &text_val)
        && matches!(arr.data_type(), ArrowDataType::Utf8View)
    {
        let sv = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
        let mut b = BooleanBufferBuilder::new(len);
        for i in 0..len {
            if sv.is_null(i) {
                b.append(false);
            } else {
                let m = cp.matches(sv.value(i));
                b.append(if negated { !m } else { m });
            }
        }
        return Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
            b.finish(),
            sv.nulls().cloned(),
        ))));
    }

    // Fast path: StringViewArray with runtime scalar pattern (e.g., `$1`).
    if let (ColumnarValue::Array(arr), Some(ColumnarValue::Scalar(Value::VarChar(p)))) =
        (&text_val, &pat_val)
        && matches!(arr.data_type(), ArrowDataType::Utf8View)
    {
        let cp = CompiledLike::compile(p, case_insensitive);
        let sv = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
        let mut b = BooleanBufferBuilder::new(len);
        for i in 0..len {
            if sv.is_null(i) {
                b.append(false);
            } else {
                let m = cp.matches(sv.value(i));
                b.append(if negated { !m } else { m });
            }
        }
        return Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
            b.finish(),
            sv.nulls().cloned(),
        ))));
    }

    // Fast path: StringViewArray with StringViewArray dynamic patterns.
    if let (ColumnarValue::Array(ta), Some(ColumnarValue::Array(pa))) = (&text_val, &pat_val)
        && matches!(ta.data_type(), ArrowDataType::Utf8View)
        && matches!(pa.data_type(), ArrowDataType::Utf8View)
    {
        let ts = ta.as_any().downcast_ref::<StringViewArray>().unwrap();
        let ps = pa.as_any().downcast_ref::<StringViewArray>().unwrap();
        let nulls = NullBuffer::union(ts.nulls(), ps.nulls());
        let mut b = BooleanBufferBuilder::new(len);
        for i in 0..len {
            if nulls.as_ref().is_some_and(|nb| nb.is_null(i)) {
                b.append(false);
            } else {
                let m = like_match(ts.value(i), ps.value(i), case_insensitive);
                b.append(if negated { !m } else { m });
            }
        }
        return Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(
            b.finish(),
            nulls,
        ))));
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
                let m = match const_pattern {
                    Some(cp) => cp.matches(&s),
                    None => like_match(&s, &p, case_insensitive),
                };
                out.push(Some(if negated { !m } else { m }));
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

    // Fast path: both are StringViewArray
    if let (ColumnarValue::Array(la), ColumnarValue::Array(ra)) = (lhs, rhs)
        && matches!(la.data_type(), ArrowDataType::Utf8View)
        && matches!(ra.data_type(), ArrowDataType::Utf8View)
    {
        let ls = la.as_any().downcast_ref::<StringViewArray>().unwrap();
        let rs = ra.as_any().downcast_ref::<StringViewArray>().unwrap();
        let mut builder = StringViewBuilder::with_capacity(len);
        let mut buf = String::new();
        for i in 0..len {
            if ls.is_null(i) || rs.is_null(i) {
                builder.append_null();
            } else {
                buf.clear();
                buf.push_str(ls.value(i));
                buf.push_str(rs.value(i));
                builder.append_value(&buf);
            }
        }
        return Ok(ColumnarValue::Array(Arc::new(builder.finish())));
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
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let op_val = operand
        .map(|o| o.eval_non_empty(batch, params))
        .transpose()?;

    // Track remaining unresolved row indices so untaken WHEN/THEN/ELSE branches are never evaluated.
    let mut remaining: Vec<u32> = (0..len as u32).collect();
    // Collect `(orig_indices, branch_result)` segments for taken branches.
    let mut segments: Vec<(Vec<u32>, ColumnarValue)> = Vec::new();

    for (when_e, then_e) in when_then {
        if remaining.is_empty() {
            break;
        }
        let rem_len = remaining.len();
        let (sub_batch_opt, cond_mask) = if rem_len == len {
            let mask = match &op_val {
                Some(lhs) => {
                    let rhs = when_e.eval_non_empty(batch, params)?;
                    bool_3vl_to_mask(&eval_binary_cmp(lhs, BinaryOp::Eq, &rhs, len)?)
                }
                None => when_e.eval_non_empty(batch, params)?.into_bool_mask(len)?,
            };
            (None, mask)
        } else {
            let sub = take_sub_batch(batch, &remaining)?;
            let mask = match &op_val {
                Some(lhs) => {
                    let sub_lhs = take_columnar_value(lhs, &remaining)?;
                    let sub_rhs = when_e.eval_non_empty(&sub, params)?;
                    bool_3vl_to_mask(&eval_binary_cmp(&sub_lhs, BinaryOp::Eq, &sub_rhs, rem_len)?)
                }
                None => when_e
                    .eval_non_empty(&sub, params)?
                    .into_bool_mask(rem_len)?,
            };
            (Some(sub), mask)
        };

        let true_cnt = cond_mask.true_count();
        if true_cnt == 0 {
            continue;
        }

        if true_cnt == rem_len {
            let taken_indices = std::mem::take(&mut remaining);
            let res = match &sub_batch_opt {
                Some(sub) => then_e.eval_non_empty(sub, params)?,
                None => then_e.eval_non_empty(batch, params)?,
            };
            segments.push((taken_indices, res));
            break;
        }

        let mut matched_indices = Vec::with_capacity(true_cnt);
        let mut next_remaining = Vec::with_capacity(rem_len - true_cnt);
        for (pos, &orig_idx) in remaining.iter().enumerate() {
            if cond_mask.value(pos) {
                matched_indices.push(orig_idx);
            } else {
                next_remaining.push(orig_idx);
            }
        }
        let then_batch = take_sub_batch(batch, &matched_indices)?;
        let res = then_e.eval_non_empty(&then_batch, params)?;
        segments.push((matched_indices, res));
        remaining = next_remaining;
    }

    if !remaining.is_empty() {
        let res = match else_expr {
            Some(e) => {
                if remaining.len() == len {
                    e.eval_non_empty(batch, params)?
                } else {
                    let sub = take_sub_batch(batch, &remaining)?;
                    e.eval_non_empty(&sub, params)?
                }
            }
            None => ColumnarValue::Scalar(Value::Null),
        };
        segments.push((remaining, res));
    }

    assemble_segments(segments, len)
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
) -> Result<ColumnarValue> {
    if segments.is_empty() {
        return Ok(ColumnarValue::Scalar(Value::Null));
    }
    // Single-segment fast path (covers all rows in original order!).
    if segments.len() == 1 && segments[0].0.len() == len {
        return Ok(segments.pop().unwrap().1);
    }

    // Determine whether all non-null segments share a single lossless Arrow DataType.
    let mut unified: Option<DataType> = None;
    let mut all_typed = true;
    for (_, seg_val) in &segments {
        if matches!(seg_val, ColumnarValue::Dynamic(_)) {
            all_typed = false;
            break;
        }
        if let Some(dt) = seg_val.data_type() {
            match unified {
                None => unified = Some(dt),
                Some(prev) => match lossless_common_type(prev, dt) {
                    Some(common) => unified = Some(common),
                    None => {
                        all_typed = false;
                        break;
                    }
                },
            }
        }
    }

    if !all_typed {
        let mut out = vec![Value::Null; len];
        for (indices, seg_val) in segments {
            for (pos, &orig) in indices.iter().enumerate() {
                out[orig as usize] = seg_val.value_at(pos)?;
            }
        }
        return Ok(ColumnarValue::Dynamic(out));
    }

    let Some(target_dt) = unified else {
        // Every taken branch evaluated to NULL.
        return Ok(ColumnarValue::Scalar(Value::Null));
    };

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
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let mut vals = Vec::with_capacity(len);
            for i in 0..len {
                if a.is_null(i) {
                    vals.push(0);
                } else {
                    let x = a.value(i);
                    vals.push(i64::try_from(x).map_err(|_| {
                        Error::SqlExec(format!("integer {x} out of range for INT64"))
                    })?);
                }
            }
            Ok(Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls)))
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

fn eval_scalar_func(
    func: ScalarFunc,
    args: &[VecExpr],
    batch: &RecordBatch,
    params: &[Value],
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    match func {
        ScalarFunc::Coalesce => eval_coalesce(args, batch, params),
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

fn eval_coalesce(args: &[VecExpr], batch: &RecordBatch, params: &[Value]) -> Result<ColumnarValue> {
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
        let val = if rem_len == len {
            arg.eval_non_empty(batch, params)?
        } else {
            let sub = take_sub_batch(batch, &remaining)?;
            arg.eval_non_empty(&sub, params)?
        };
        let is_null = eval_is_null_bool_buf(&val, rem_len);
        let null_cnt = is_null.count_set_bits();
        if null_cnt == rem_len {
            // Every remaining row was NULL for this arg.
            continue;
        }
        if null_cnt == 0 {
            let taken = std::mem::take(&mut remaining);
            segments.push((taken, val));
            break;
        }
        let mut resolved_pos = Vec::with_capacity(rem_len - null_cnt);
        let mut resolved_orig = Vec::with_capacity(rem_len - null_cnt);
        let mut next_remaining = Vec::with_capacity(null_cnt);
        for (pos, &orig) in remaining.iter().enumerate() {
            if is_null.value(pos) {
                next_remaining.push(orig);
            } else {
                resolved_pos.push(pos as u32);
                resolved_orig.push(orig);
            }
        }
        let resolved_val = take_columnar_value(&val, &resolved_pos)?;
        segments.push((resolved_orig, resolved_val));
        remaining = next_remaining;
    }

    if !remaining.is_empty() {
        segments.push((remaining, ColumnarValue::Scalar(Value::Null)));
    }
    assemble_segments(segments, len)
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
        let s = match s_val.value_at(orig as usize)? {
            Value::VarChar(s) => s,
            other => {
                return Err(Error::SqlExec(format!(
                    "SUBSTRING expects VARCHAR, got {}",
                    other.type_name()
                )));
            }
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
            other => {
                let name = arrow_type_to_fdb(other).map_or("UNKNOWN", DataType::name);
                Err(Error::SqlExec(format!(
                    "ABS expects numeric argument, got {name}"
                )))
            }
        },
    }
}

fn eval_abs_scalar(v: Value) -> Result<Value> {
    match v {
        Value::Null => Ok(Value::Null),
        Value::Int32(x) => x
            .checked_abs()
            .map(Value::Int32)
            .ok_or_else(|| Error::SqlExec("ABS(INT32) overflow".into())),
        Value::Int64(x) => x
            .checked_abs()
            .map(Value::Int64)
            .ok_or_else(|| Error::SqlExec("ABS(INT64) overflow".into())),
        Value::UInt64(x) => Ok(Value::UInt64(x)),
        Value::Float32(x) => Ok(Value::Float32(x.abs())),
        Value::Float64(x) => Ok(Value::Float64(x.abs())),
        other => Err(Error::SqlExec(format!(
            "ABS expects numeric argument, got {}",
            other.type_name()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::sql::expr::eval_expr;
    use crate::types::OrdValue;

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
        let vec_expr = VecExpr::from_bound(expr);

        let scalar_res: Result<Vec<Value>> =
            rows.iter().map(|r| eval_expr(expr, r, params)).collect();
        let vec_res = vec_expr.eval(&batch, params).and_then(|cv| {
            let mut out = Vec::with_capacity(rows.len());
            for i in 0..rows.len() {
                out.push(cv.value_at(i)?);
            }
            Ok(out)
        });

        match (scalar_res, vec_res) {
            (Ok(s_vals), Ok(v_vals)) => {
                assert_eq!(s_vals.len(), v_vals.len(), "expr={expr}");
                for (i, (sv, vv)) in s_vals.iter().zip(v_vals.iter()).enumerate() {
                    assert_eq!(
                        OrdValue(sv.clone()),
                        OrdValue(vv.clone()),
                        "row {i} mismatch for expr `{expr}`: scalar={sv:?}, vec={vv:?}"
                    );
                }
            }
            (Err(_), Err(_)) => {}
            (Ok(s), Err(e)) => {
                panic!("scalar succeeded ({s:?}) but VecExpr errored ({e}) for `{expr}`")
            }
            (Err(e), Ok(v)) => {
                panic!("scalar errored ({e}) but VecExpr succeeded ({v:?}) for `{expr}`")
            }
        }
    }

    fn col(index: usize, name: &str, data_type: DataType) -> BoundExpr {
        BoundExpr::ColumnRef {
            index,
            name: name.into(),
            data_type,
        }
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
        assert!(matches!(ve, VecExpr::AndChain(ref v) if v.len() == 2001));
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
    }
}
