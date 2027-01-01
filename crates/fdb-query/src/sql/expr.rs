//! Typed SQL expressions (`BoundExpr`), strict SQL 3-valued NULL evaluation,
//! scalar functions, and predicate pushdown extraction.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt;

use crate::error::{Error, Result};
use crate::exec::ColumnPredicate;
use crate::sql::types::{
    SqlNumber, coerce_implicitly, coerce_value, format_value, infer_binary_type, infer_unary_type,
    numeric_comparison_pivot, promote_numeric_type, unify_branch_types, value_data_type,
};
use crate::types::{DataType, TableSchema, Value};

pub(crate) mod like;

use like::LikeMatcher;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Neg,
    Pos,
    Not,
    /// Integer bitwise complement (`~`).
    BitwiseNot,
}

impl UnaryOp {
    pub(crate) fn format(
        self,
        f: &mut fmt::Formatter<'_>,
        operand: &impl fmt::Display,
    ) -> fmt::Result {
        match self {
            Self::Neg => write!(f, "-({operand})"),
            Self::Pos => write!(f, "+({operand})"),
            Self::Not => write!(f, "NOT ({operand})"),
            Self::BitwiseNot => write!(f, "~({operand})"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    /// Checked `TIMESTAMP + INTERVAL` or `INTERVAL + TIMESTAMP` -> `TIMESTAMP`.
    TsAdd,
    /// Checked `TIMESTAMP - INTERVAL` -> `TIMESTAMP` (subtracts directly without negating `i64::MIN`).
    TsSub,
    /// Checked `TIMESTAMP - TIMESTAMP` -> `INT64` microseconds (duration).
    TsDiff,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    IsDistinctFrom,
    IsNotDistinctFrom,
    And,
    Or,
    Concat,
    /// Integer bitwise AND (`&`).
    BitwiseAnd,
    /// Integer bitwise OR (`|`).
    BitwiseOr,
    /// Integer bitwise XOR (`#`, PostgreSQL spelling).
    BitwiseXor,
    /// Integer left shift (`<<`); the amount must lie in `[0, bit width)`.
    ShiftLeft,
    /// Integer right shift (`>>`): arithmetic for signed types, logical for `UINT64`.
    ShiftRight,
}

impl BinaryOp {
    /// The comparison that is true where this one is false. Values have a total order, also floats, so both
    /// agree about `NULL` and NaN.
    pub(crate) fn negated(self) -> Option<Self> {
        Some(match self {
            Self::Eq => Self::Ne,
            Self::Ne => Self::Eq,
            Self::Lt => Self::Ge,
            Self::Le => Self::Gt,
            Self::Gt => Self::Le,
            Self::Ge => Self::Lt,
            Self::IsDistinctFrom => Self::IsNotDistinctFrom,
            Self::IsNotDistinctFrom => Self::IsDistinctFrom,
            _ => return None,
        })
    }

    /// Whether `self` is one of the integer bitwise operators (FN-4).
    pub(crate) fn is_bitwise(self) -> bool {
        matches!(
            self,
            Self::BitwiseAnd
                | Self::BitwiseOr
                | Self::BitwiseXor
                | Self::ShiftLeft
                | Self::ShiftRight
        )
    }

    pub(crate) fn symbol(self) -> &'static str {
        match self {
            Self::Add | Self::TsAdd => "+",
            Self::Sub | Self::TsSub | Self::TsDiff => "-",
            Self::Mul => "*",
            Self::Div => "/",
            Self::Mod => "%",
            Self::Eq => "=",
            Self::Ne => "!=",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
            Self::IsDistinctFrom => "IS DISTINCT FROM",
            Self::IsNotDistinctFrom => "IS NOT DISTINCT FROM",
            Self::And => "AND",
            Self::Or => "OR",
            Self::Concat => "||",
            Self::BitwiseAnd => "&",
            Self::BitwiseOr => "|",
            Self::BitwiseXor => "#",
            Self::ShiftLeft => "<<",
            Self::ShiftRight => ">>",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarFunc {
    Lower,
    Upper,
    Length,
    Substring,
    Trim,
    Concat,
    Coalesce,
    NullIf,
    Abs,
    Power,
    Sqrt,
    Cbrt,
    Exp,
    Ln,
    Log10,
    Log2,
    LogBase,
    Floor,
    Ceil,
    Round,
    Trunc,
    Sign,
    Mod,
    Pi,
    Degrees,
    Radians,
    Greatest,
    Least,
    /// `ARRAY[e1, e2, ...]` constructor producing the target `DataType::List`.
    MakeArray(DataType),
    ArrayCat,
    ArrayAppend,
    ArrayPrepend,
    ArrayIndex,
    ArraySlice,
    Cardinality,
    ArrayLength,
    ArrayPosition,
    ArrayContains,
    ArrayContainsAll,
    ArrayContainedBy,
    ArrayOverlap,
    ArrayAny(BinaryOp),
    ArrayAll(BinaryOp),
    /// Deterministic XXH3-64 hash over canonical SQL values (`UInt64 NOT NULL`).
    Hash64,
    /// Per-statement pseudo-random `Float64` in `[0.0, 1.0)`.
    Random,
    /// Set the session's `random_seed` in `[-1.0, 1.0]` and return `NULL`.
    SetSeed,
    /// `bit_count(x)`: number of set bits of an integer (two's complement for signed), `INT64`.
    BitCount,
    /// Elements in first-occurrence order without duplicates. NULL elements count as equal.
    ArrayDistinct,
    /// Elements in ascending order, NULL elements last.
    ArraySort,
    /// Internal: the bucket of row `row_number` out of `count` rows in `n` buckets.
    Ntile,
    /// Internal: bytes that sort like the arguments compared as a row. NULL if any is NULL.
    RowKey,
    /// Internal: PostgreSQL text form of a row, such as `(1,foo)`. Never NULL.
    RowText,
}

impl ScalarFunc {
    /// Whether this function is non-deterministic or side-effectful (never constant-folded
    /// and rejected in materialized views per `DBSP-1`).
    pub const fn is_non_deterministic(self) -> bool {
        matches!(self, Self::Random | Self::SetSeed)
    }

    pub(crate) fn inferred_type(
        self,
        mut args: impl Iterator<Item = Option<DataType>>,
    ) -> Option<DataType> {
        match self {
            Self::Lower
            | Self::Upper
            | Self::Substring
            | Self::Trim
            | Self::Concat
            | Self::RowText => Some(DataType::VarChar),
            Self::RowKey => Some(DataType::VarBytes),
            Self::Length
            | Self::Cardinality
            | Self::ArrayLength
            | Self::ArrayPosition
            | Self::BitCount
            | Self::Ntile => Some(DataType::Int64),
            Self::ArrayContains
            | Self::ArrayContainsAll
            | Self::ArrayContainedBy
            | Self::ArrayOverlap
            | Self::ArrayAny(_)
            | Self::ArrayAll(_) => Some(DataType::Bool),
            Self::MakeArray(dt) => Some(dt),
            Self::ArrayCat => unify_branch_types(args),
            Self::ArrayAppend => {
                let a = args.next().flatten();
                let e = args.next().flatten();
                a.or_else(|| e.and_then(|dt| DataType::list_of(dt).ok()))
            }
            Self::ArrayPrepend => {
                let e = args.next().flatten();
                let a = args.next().flatten();
                a.or_else(|| e.and_then(|dt| DataType::list_of(dt).ok()))
            }
            Self::ArrayIndex => args.next().flatten().and_then(DataType::element_type),
            Self::ArraySlice | Self::ArrayDistinct | Self::ArraySort => args.next().flatten(),
            Self::Coalesce | Self::Greatest | Self::Least => unify_branch_types(args),
            Self::NullIf
            | Self::Abs
            | Self::Floor
            | Self::Ceil
            | Self::Round
            | Self::Trunc
            | Self::Sign => args.next().flatten(),
            Self::Mod => match (args.next().flatten(), args.next().flatten()) {
                (Some(a), Some(b)) => promote_numeric_type(a, b),
                (a, b) => a.or(b),
            },
            Self::Power
            | Self::Sqrt
            | Self::Cbrt
            | Self::Exp
            | Self::Ln
            | Self::Log10
            | Self::Log2
            | Self::LogBase
            | Self::Pi
            | Self::Degrees
            | Self::Radians
            | Self::Random => Some(DataType::Float64),
            Self::Hash64 => Some(DataType::UInt64),
            Self::SetSeed => Some(DataType::Bool),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundExpr {
    ColumnRef {
        index: usize,
        name: String,
        data_type: DataType,
    },
    /// 0-based positional parameter (`$1` -> index 0).
    Param {
        index: usize,
    },
    /// Field of a trigger's `OLD` or `NEW` row, by its slot in the event's row image. The image
    /// takes the place of the statement parameters, which a trigger body cannot have.
    Transition {
        index: usize,
        /// Qualified, as in `NEW.price`.
        name: String,
        data_type: DataType,
    },
    Literal(Value),
    Unary {
        op: UnaryOp,
        expr: Box<BoundExpr>,
    },
    Binary {
        left: Box<BoundExpr>,
        op: BinaryOp,
        right: Box<BoundExpr>,
    },
    IsNull(Box<BoundExpr>),
    IsNotNull(Box<BoundExpr>),
    Between {
        expr: Box<BoundExpr>,
        low: Box<BoundExpr>,
        high: Box<BoundExpr>,
        negated: bool,
    },
    InList {
        expr: Box<BoundExpr>,
        list: Vec<BoundExpr>,
        negated: bool,
    },
    Like {
        expr: Box<BoundExpr>,
        pattern: Box<BoundExpr>,
        negated: bool,
        case_insensitive: bool,
    },
    Case {
        operand: Option<Box<BoundExpr>>,
        when_then: Vec<(BoundExpr, BoundExpr)>,
        else_expr: Option<Box<BoundExpr>>,
    },
    Cast {
        expr: Box<BoundExpr>,
        target: DataType,
    },
    ScalarFunc {
        func: ScalarFunc,
        args: Vec<BoundExpr>,
    },
    Udf {
        func: crate::exec::udf::UdfCall,
        args: Vec<BoundExpr>,
    },
}

impl BoundExpr {
    /// Infer the static `DataType` of an expression if known at bind/plan time.
    pub fn inferred_type(&self) -> Option<DataType> {
        match self {
            BoundExpr::ColumnRef { data_type, .. } | BoundExpr::Transition { data_type, .. } => {
                Some(*data_type)
            }
            BoundExpr::Param { .. } => None,
            BoundExpr::Literal(v) => value_data_type(v),
            BoundExpr::Unary { op, expr } => infer_unary_type(*op, || expr.inferred_type()),
            BoundExpr::Binary { op, left, right } => {
                infer_binary_type(*op, || (left.inferred_type(), right.inferred_type()))
            }
            BoundExpr::IsNull(_)
            | BoundExpr::IsNotNull(_)
            | BoundExpr::Between { .. }
            | BoundExpr::InList { .. }
            | BoundExpr::Like { .. } => Some(DataType::Bool),
            BoundExpr::Case {
                when_then,
                else_expr,
                ..
            } => unify_branch_types(
                when_then
                    .iter()
                    .map(|(_, e)| e)
                    .chain(else_expr.as_deref())
                    .map(|e| e.inferred_type()),
            ),
            BoundExpr::Cast { target, .. } => Some(*target),
            BoundExpr::Udf { func, .. } => Some(func.result_type()),
            BoundExpr::ScalarFunc { func, args } => {
                func.inferred_type(args.iter().map(BoundExpr::inferred_type))
            }
        }
    }

    pub fn has_udf(&self) -> bool {
        let mut found = false;
        self.visit_nodes(&mut |node| found |= matches!(node, Self::Udf { .. }));
        found
    }

    /// Collect all referenced column indices in `self`.
    pub fn collect_col_refs(&self, out: &mut BTreeSet<usize>) {
        self.visit_nodes(&mut |leaf| {
            if let BoundExpr::ColumnRef { index, .. } = leaf {
                out.insert(*index);
            }
        });
    }

    /// Whether the value of `self` depends on a statement parameter or a trigger's row, which
    /// are only known when the plan runs.
    #[doc(hidden)]
    pub fn has_params(&self) -> bool {
        let mut found = false;
        self.visit_nodes(&mut |leaf| {
            found |= matches!(leaf, BoundExpr::Param { .. } | BoundExpr::Transition { .. });
        });
        found
    }

    /// Add the parameters in the expression, as positions in the list of their values.
    #[doc(hidden)]
    pub fn collect_params(&self, params: &mut std::collections::BTreeSet<usize>) {
        self.visit_nodes(&mut |leaf| {
            if let BoundExpr::Param { index } = leaf {
                params.insert(*index);
            }
        });
    }

    /// Whether the value can be worked out before a statement runs, if its parameters are known.
    /// That must not call a native function.
    #[doc(hidden)]
    pub fn needs_only_params(&self) -> bool {
        let mut only_params = true;
        self.visit_nodes(&mut |node| {
            only_params &= match node {
                BoundExpr::ColumnRef { .. }
                | BoundExpr::Transition { .. }
                | BoundExpr::Udf { .. } => false,
                BoundExpr::ScalarFunc { func, .. } => !func.is_non_deterministic(),
                _ => true,
            };
        });
        only_params
    }

    /// Visit scalar nodes, flattening AND/OR chains to avoid recursive descent.
    #[doc(hidden)]
    pub fn visit_nodes(&self, visit: &mut dyn FnMut(&BoundExpr)) {
        visit(self);
        match self {
            BoundExpr::ColumnRef { .. }
            | BoundExpr::Param { .. }
            | BoundExpr::Transition { .. }
            | BoundExpr::Literal(_) => {}
            BoundExpr::Unary { expr, .. }
            | BoundExpr::IsNull(expr)
            | BoundExpr::IsNotNull(expr)
            | BoundExpr::Cast { expr, .. } => expr.visit_nodes(visit),
            BoundExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                for item in collect_bound_chain(left, right, *op) {
                    item.visit_nodes(visit);
                }
            }
            BoundExpr::Binary { left, right, .. } => {
                left.visit_nodes(visit);
                right.visit_nodes(visit);
            }
            BoundExpr::Between {
                expr, low, high, ..
            } => {
                expr.visit_nodes(visit);
                low.visit_nodes(visit);
                high.visit_nodes(visit);
            }
            BoundExpr::InList { expr, list, .. } => {
                expr.visit_nodes(visit);
                for item in list {
                    item.visit_nodes(visit);
                }
            }
            BoundExpr::Like { expr, pattern, .. } => {
                expr.visit_nodes(visit);
                pattern.visit_nodes(visit);
            }
            BoundExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                if let Some(op) = operand {
                    op.visit_nodes(visit);
                }
                for (w, t) in when_then {
                    w.visit_nodes(visit);
                    t.visit_nodes(visit);
                }
                if let Some(e) = else_expr {
                    e.visit_nodes(visit);
                }
            }
            BoundExpr::ScalarFunc { args, .. } | BoundExpr::Udf { args, .. } => {
                for arg in args {
                    arg.visit_nodes(visit);
                }
            }
        }
    }

    /// Remap all `ColumnRef` indices using `remap` (returns `None` if an index is unmapped).
    pub fn remap_columns(&self, remap: &[Option<usize>]) -> Option<BoundExpr> {
        self.replace_columns(&|index, name, data_type| {
            Some(BoundExpr::ColumnRef {
                index: (*remap.get(index)?)?,
                name: name.to_string(),
                data_type,
            })
        })
    }

    /// Nodes in `self` and its nesting depth. An AND/OR chain counts as one level, as in the
    /// limits on parsed expressions.
    #[doc(hidden)]
    pub fn size(&self) -> (usize, usize) {
        let (mut nodes, mut deepest) = (0usize, 0);
        let mut stack = vec![(self, 1usize)];
        while let Some((expr, depth)) = stack.pop() {
            nodes += 1;
            deepest = deepest.max(depth);
            let mut push = |e| stack.push((e, depth + 1));
            match expr {
                BoundExpr::ColumnRef { .. }
                | BoundExpr::Param { .. }
                | BoundExpr::Transition { .. }
                | BoundExpr::Literal(_) => {}
                BoundExpr::Unary { expr, .. }
                | BoundExpr::IsNull(expr)
                | BoundExpr::IsNotNull(expr)
                | BoundExpr::Cast { expr, .. } => push(expr),
                BoundExpr::Binary {
                    left,
                    op: op @ (BinaryOp::And | BinaryOp::Or),
                    right,
                } => collect_bound_chain(left, right, *op)
                    .into_iter()
                    .for_each(push),
                BoundExpr::Binary { left, right, .. } => {
                    push(left);
                    push(right);
                }
                BoundExpr::Between {
                    expr, low, high, ..
                } => {
                    push(expr);
                    push(low);
                    push(high);
                }
                BoundExpr::InList { expr, list, .. } => {
                    push(expr);
                    list.iter().for_each(push);
                }
                BoundExpr::Like { expr, pattern, .. } => {
                    push(expr);
                    push(pattern);
                }
                BoundExpr::Case {
                    operand,
                    when_then,
                    else_expr,
                } => operand
                    .as_deref()
                    .into_iter()
                    .chain(when_then.iter().flat_map(|(w, t)| [w, t]))
                    .chain(else_expr.as_deref())
                    .for_each(push),
                BoundExpr::ScalarFunc { args, .. } | BoundExpr::Udf { args, .. } => {
                    args.iter().for_each(push)
                }
            }
        }
        (nodes, deepest)
    }

    /// Replace every `ColumnRef` by `replace(index, name, data_type)`. Returns `None` if one
    /// of them has no replacement.
    #[doc(hidden)]
    pub fn replace_columns(
        &self,
        replace: &dyn Fn(usize, &str, DataType) -> Option<BoundExpr>,
    ) -> Option<BoundExpr> {
        Some(match self {
            BoundExpr::ColumnRef {
                index,
                name,
                data_type,
            } => replace(*index, name, *data_type)?,
            BoundExpr::Param { index } => BoundExpr::Param { index: *index },
            BoundExpr::Transition { .. } => self.clone(),
            BoundExpr::Literal(v) => BoundExpr::Literal(v.clone()),
            BoundExpr::Unary { op, expr } => BoundExpr::Unary {
                op: *op,
                expr: Box::new(expr.replace_columns(replace)?),
            },
            BoundExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let chain = collect_bound_chain(left, right, *op);
                let mut remapped = Vec::with_capacity(chain.len());
                for item in chain {
                    remapped.push(item.replace_columns(replace)?);
                }
                fold_balanced_bound(remapped, *op)
            }
            BoundExpr::Binary { left, op, right } => BoundExpr::Binary {
                left: Box::new(left.replace_columns(replace)?),
                op: *op,
                right: Box::new(right.replace_columns(replace)?),
            },
            BoundExpr::IsNull(e) => BoundExpr::IsNull(Box::new(e.replace_columns(replace)?)),
            BoundExpr::IsNotNull(e) => BoundExpr::IsNotNull(Box::new(e.replace_columns(replace)?)),
            BoundExpr::Between {
                expr,
                low,
                high,
                negated,
            } => BoundExpr::Between {
                expr: Box::new(expr.replace_columns(replace)?),
                low: Box::new(low.replace_columns(replace)?),
                high: Box::new(high.replace_columns(replace)?),
                negated: *negated,
            },
            BoundExpr::InList {
                expr,
                list,
                negated,
            } => {
                let mut new_list = Vec::with_capacity(list.len());
                for item in list {
                    new_list.push(item.replace_columns(replace)?);
                }
                BoundExpr::InList {
                    expr: Box::new(expr.replace_columns(replace)?),
                    list: new_list,
                    negated: *negated,
                }
            }
            BoundExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => BoundExpr::Like {
                expr: Box::new(expr.replace_columns(replace)?),
                pattern: Box::new(pattern.replace_columns(replace)?),
                negated: *negated,
                case_insensitive: *case_insensitive,
            },
            BoundExpr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                let operand = match operand {
                    Some(op) => Some(Box::new(op.replace_columns(replace)?)),
                    None => None,
                };
                let mut wt = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    wt.push((w.replace_columns(replace)?, t.replace_columns(replace)?));
                }
                let else_expr = match else_expr {
                    Some(e) => Some(Box::new(e.replace_columns(replace)?)),
                    None => None,
                };
                BoundExpr::Case {
                    operand,
                    when_then: wt,
                    else_expr,
                }
            }
            BoundExpr::Cast { expr, target } => BoundExpr::Cast {
                expr: Box::new(expr.replace_columns(replace)?),
                target: *target,
            },
            BoundExpr::Udf { func, args } => {
                let mut new_args = Vec::with_capacity(args.len());
                for a in args {
                    new_args.push(a.replace_columns(replace)?);
                }
                BoundExpr::Udf {
                    func: func.clone(),
                    args: new_args,
                }
            }
            BoundExpr::ScalarFunc { func, args } => {
                let mut new_args = Vec::with_capacity(args.len());
                for a in args {
                    new_args.push(a.replace_columns(replace)?);
                }
                BoundExpr::ScalarFunc {
                    func: *func,
                    args: new_args,
                }
            }
        })
    }
}

impl fmt::Display for BoundExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BoundExpr::ColumnRef { name, .. } => write!(f, "{name}"),
            BoundExpr::Param { index } => write!(f, "${}", index + 1),
            BoundExpr::Transition { name, .. } => write!(f, "{name}"),
            BoundExpr::Literal(v) => format_expr_literal(f, v),
            BoundExpr::Unary { op, expr } => op.format(f, expr),
            BoundExpr::Binary {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
            } => {
                let sym = op.symbol();
                let chain = collect_bound_chain(left, right, *op);
                write!(f, "(")?;
                for (i, item) in chain.iter().enumerate() {
                    if i > 0 {
                        write!(f, " {sym} ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, ")")
            }
            BoundExpr::Binary { left, op, right } => write!(f, "({left} {} {right})", op.symbol()),
            BoundExpr::IsNull(e) => write!(f, "({e} IS NULL)"),
            BoundExpr::IsNotNull(e) => write!(f, "({e} IS NOT NULL)"),
            BoundExpr::Between {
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
            BoundExpr::InList {
                expr,
                list,
                negated,
            } => {
                let items: Vec<String> = list.iter().map(ToString::to_string).collect();
                if *negated {
                    write!(f, "({expr} NOT IN ({}))", items.join(", "))
                } else {
                    write!(f, "({expr} IN ({}))", items.join(", "))
                }
            }
            BoundExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => {
                let kw = like_operator(*negated, *case_insensitive);
                write!(f, "({expr} {kw} {pattern})")
            }
            BoundExpr::Case { .. } => write!(f, "CASE ... END"),
            BoundExpr::Cast { expr, target } => write!(f, "CAST({expr} AS {})", target.name()),
            BoundExpr::Udf { func, args } => {
                let items: Vec<String> = args.iter().map(ToString::to_string).collect();
                write!(f, "{func:?}({})", items.join(", "))
            }
            BoundExpr::ScalarFunc { func, args } => {
                let items: Vec<String> = args.iter().map(ToString::to_string).collect();
                write!(f, "{func:?}({})", items.join(", "))
            }
        }
    }
}

pub(crate) fn format_expr_literal(f: &mut fmt::Formatter<'_>, value: &Value) -> fmt::Result {
    match value {
        Value::VarChar(s) => write!(f, "'{s}'"),
        _ => write!(f, "{}", format_value(value)),
    }
}

pub(crate) fn like_operator(negated: bool, case_insensitive: bool) -> &'static str {
    match (negated, case_insensitive) {
        (false, false) => "LIKE",
        (true, false) => "NOT LIKE",
        (false, true) => "ILIKE",
        (true, true) => "NOT ILIKE",
    }
}

/// Evaluate `expr` over `row` and `params` with SQL 3-valued NULL semantics.
pub fn eval_expr(expr: &BoundExpr, row: &[Value], params: &[Value]) -> Result<Value> {
    match expr {
        BoundExpr::ColumnRef { index, .. } => row
            .get(*index)
            .cloned()
            .ok_or_else(|| Error::SqlExec(format!("column index {index} out of bounds"))),
        BoundExpr::Param { index } => params
            .get(*index)
            .cloned()
            .ok_or_else(|| Error::SqlExec(format!("missing SQL parameter ${}", index + 1))),
        BoundExpr::Transition { index, name, .. } => params
            .get(*index)
            .cloned()
            .ok_or_else(|| Error::SqlExec(format!("missing trigger row field {name}"))),
        BoundExpr::Literal(v) => Ok(v.clone()),
        BoundExpr::Unary { op, expr } => eval_unary_scalar(*op, eval_expr(expr, row, params)?),
        BoundExpr::Binary { left, op, right } => match op {
            BinaryOp::And => {
                if !matches!(
                    left.as_ref(),
                    BoundExpr::Binary {
                        op: BinaryOp::And,
                        ..
                    }
                ) && !matches!(
                    right.as_ref(),
                    BoundExpr::Binary {
                        op: BinaryOp::And,
                        ..
                    }
                ) {
                    let lv = eval_bool_opt(left, row, params)?;
                    if lv == Some(false) {
                        return Ok(Value::Bool(false));
                    }
                    let rv = eval_bool_opt(right, row, params)?;
                    return Ok(match (lv, rv) {
                        (Some(true), Some(true)) => Value::Bool(true),
                        (Some(false), _) | (_, Some(false)) => Value::Bool(false),
                        _ => Value::Null,
                    });
                }
                let mut saw_null = false;
                let mut stack = vec![right.as_ref(), left.as_ref()];
                while let Some(cur) = stack.pop() {
                    if let BoundExpr::Binary {
                        left: l,
                        op: BinaryOp::And,
                        right: r,
                    } = cur
                    {
                        stack.push(r.as_ref());
                        stack.push(l.as_ref());
                        continue;
                    }
                    match eval_bool_opt(cur, row, params)? {
                        Some(false) => return Ok(Value::Bool(false)),
                        Some(true) => {}
                        None => saw_null = true,
                    }
                }
                Ok(if saw_null {
                    Value::Null
                } else {
                    Value::Bool(true)
                })
            }
            BinaryOp::Or => {
                if !matches!(
                    left.as_ref(),
                    BoundExpr::Binary {
                        op: BinaryOp::Or,
                        ..
                    }
                ) && !matches!(
                    right.as_ref(),
                    BoundExpr::Binary {
                        op: BinaryOp::Or,
                        ..
                    }
                ) {
                    let lv = eval_bool_opt(left, row, params)?;
                    if lv == Some(true) {
                        return Ok(Value::Bool(true));
                    }
                    let rv = eval_bool_opt(right, row, params)?;
                    return Ok(match (lv, rv) {
                        (Some(true), _) | (_, Some(true)) => Value::Bool(true),
                        (Some(false), Some(false)) => Value::Bool(false),
                        _ => Value::Null,
                    });
                }
                let mut saw_null = false;
                let mut stack = vec![right.as_ref(), left.as_ref()];
                while let Some(cur) = stack.pop() {
                    if let BoundExpr::Binary {
                        left: l,
                        op: BinaryOp::Or,
                        right: r,
                    } = cur
                    {
                        stack.push(r.as_ref());
                        stack.push(l.as_ref());
                        continue;
                    }
                    match eval_bool_opt(cur, row, params)? {
                        Some(true) => return Ok(Value::Bool(true)),
                        Some(false) => {}
                        None => saw_null = true,
                    }
                }
                Ok(if saw_null {
                    Value::Null
                } else {
                    Value::Bool(false)
                })
            }
            BinaryOp::Concat => {
                let lv = eval_expr(left, row, params)?;
                let rv = eval_expr(right, row, params)?;
                if matches!(lv, Value::Null) || matches!(rv, Value::Null) {
                    return Ok(Value::Null);
                }
                Ok(Value::VarChar(format!(
                    "{}{}",
                    format_value(&lv),
                    format_value(&rv)
                )))
            }
            BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                let lv = eval_expr(left, row, params)?;
                let rv = eval_expr(right, row, params)?;
                eval_arith_scalar(&lv, *op, &rv)
            }
            BinaryOp::TsAdd | BinaryOp::TsSub | BinaryOp::TsDiff => {
                let lv = eval_expr(left, row, params)?;
                let rv = eval_expr(right, row, params)?;
                eval_ts_arith_scalar(&lv, *op, &rv)
            }
            BinaryOp::BitwiseAnd
            | BinaryOp::BitwiseOr
            | BinaryOp::BitwiseXor
            | BinaryOp::ShiftLeft
            | BinaryOp::ShiftRight => {
                let lv = eval_expr(left, row, params)?;
                let rv = eval_expr(right, row, params)?;
                eval_bitwise_scalar(&lv, *op, &rv)
            }
            BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => {
                let lv = eval_expr(left, row, params)?;
                let rv = eval_expr(right, row, params)?;
                let eq = match (&lv, &rv) {
                    (Value::Null, Value::Null) => true,
                    (Value::Null, _) | (_, Value::Null) => false,
                    _ => matches!(sql_compare(&lv, &rv)?, Some(Ordering::Equal)),
                };
                Ok(Value::Bool(if matches!(op, BinaryOp::IsDistinctFrom) {
                    !eq
                } else {
                    eq
                }))
            }
            BinaryOp::Eq
            | BinaryOp::Ne
            | BinaryOp::Lt
            | BinaryOp::Le
            | BinaryOp::Gt
            | BinaryOp::Ge => {
                let lv = eval_expr(left, row, params)?;
                let rv = eval_expr(right, row, params)?;
                match sql_compare(&lv, &rv)? {
                    None => Ok(Value::Null),
                    Some(ord) => {
                        let b = match op {
                            BinaryOp::Eq => ord == Ordering::Equal,
                            BinaryOp::Ne => ord != Ordering::Equal,
                            BinaryOp::Lt => ord == Ordering::Less,
                            BinaryOp::Le => ord != Ordering::Greater,
                            BinaryOp::Gt => ord == Ordering::Greater,
                            BinaryOp::Ge => ord != Ordering::Less,
                            _ => unreachable!(),
                        };
                        Ok(Value::Bool(b))
                    }
                }
            }
        },
        BoundExpr::IsNull(e) => {
            let v = eval_expr(e, row, params)?;
            Ok(Value::Bool(matches!(v, Value::Null)))
        }
        BoundExpr::IsNotNull(e) => {
            let v = eval_expr(e, row, params)?;
            Ok(Value::Bool(!matches!(v, Value::Null)))
        }
        BoundExpr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let v = eval_expr(expr, row, params)?;
            let lo = eval_expr(low, row, params)?;
            let hi = eval_expr(high, row, params)?;
            let ge_lo = sql_compare(&v, &lo)?.map(|o| o != Ordering::Less);
            let le_hi = sql_compare(&v, &hi)?.map(|o| o != Ordering::Greater);
            let res = match (ge_lo, le_hi) {
                (Some(true), Some(true)) => Some(true),
                (Some(false), _) | (_, Some(false)) => Some(false),
                _ => None,
            };
            Ok(match res {
                Some(b) => Value::Bool(if *negated { !b } else { b }),
                None => Value::Null,
            })
        }
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_expr(expr, row, params)?;
            if matches!(v, Value::Null) {
                return Ok(Value::Null);
            }
            let mut saw_null = false;
            for item in list {
                let iv = eval_expr(item, row, params)?;
                match sql_compare(&v, &iv)? {
                    Some(Ordering::Equal) => return Ok(Value::Bool(!*negated)),
                    Some(_) => {}
                    None => saw_null = true,
                }
            }
            if saw_null {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(*negated))
            }
        }
        BoundExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let v = eval_expr(expr, row, params)?;
            let p = eval_expr(pattern, row, params)?;
            match (v, p) {
                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                (Value::VarChar(s), Value::VarChar(pat)) => {
                    let matched = like_match(&s, &pat, *case_insensitive);
                    Ok(Value::Bool(if *negated { !matched } else { matched }))
                }
                (a, b) => Err(Error::SqlExec(format!(
                    "LIKE expects VARCHAR arguments, got {} and {}",
                    a.type_name(),
                    b.type_name()
                ))),
            }
        }
        BoundExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            let op_val = match operand {
                Some(e) => Some(eval_expr(e, row, params)?),
                None => None,
            };
            for (w, t) in when_then {
                let matched = match &op_val {
                    Some(lhs) => {
                        let rhs = eval_expr(w, row, params)?;
                        matches!(sql_compare(lhs, &rhs)?, Some(Ordering::Equal))
                    }
                    None => eval_predicate(w, row, params)?,
                };
                if matched {
                    return eval_expr(t, row, params);
                }
            }
            match else_expr {
                Some(e) => eval_expr(e, row, params),
                None => Ok(Value::Null),
            }
        }
        BoundExpr::Cast { expr, target } => {
            let v = eval_expr(expr, row, params)?;
            coerce_value(v, *target)
        }
        BoundExpr::Udf { func, args } => {
            use crate::exec::{ColumnarValue, udf::ActiveRows};
            func.check_arity(args.len())?;
            let args = args
                .iter()
                .zip(func.0.signature.parameters())
                .map(|(a, ty)| {
                    coerce_value(eval_expr(a, row, params)?, ty.to_data_type())
                        .map(ColumnarValue::Scalar)
                })
                .collect::<Result<Vec<_>>>()?;
            ColumnarValue::Array(func.0.call(1, &args, ActiveRows::All)?).value_at(0)
        }
        BoundExpr::ScalarFunc { func, args } => eval_scalar_func(*func, args, row, params),
    }
}

/// Evaluate a boolean predicate (`WHERE` / `HAVING` / `CASE WHEN`); `NULL` is falsy.
pub fn eval_predicate(expr: &BoundExpr, row: &[Value], params: &[Value]) -> Result<bool> {
    Ok(eval_bool_opt(expr, row, params)? == Some(true))
}

fn eval_bool_opt(expr: &BoundExpr, row: &[Value], params: &[Value]) -> Result<Option<bool>> {
    match eval_expr(expr, row, params)? {
        Value::Null => Ok(None),
        Value::Bool(b) => Ok(Some(b)),
        other => Err(Error::SqlExec(format!(
            "expected boolean expression, got {}",
            other.type_name()
        ))),
    }
}

/// SQL 3-valued comparison: returns `Ok(None)` if either side is `NULL`.
pub fn sql_compare(lhs: &Value, rhs: &Value) -> Result<Option<Ordering>> {
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(None);
    }
    match (lhs, rhs) {
        (Value::Bool(a), Value::Bool(b)) => Ok(Some(a.cmp(b))),
        (Value::Int32(a), Value::Int32(b)) => Ok(Some(a.cmp(b))),
        (Value::Int64(a), Value::Int64(b)) => Ok(Some(a.cmp(b))),
        (Value::UInt64(a), Value::UInt64(b)) => Ok(Some(a.cmp(b))),
        (Value::Float32(a), Value::Float32(b)) => Ok(Some(a.total_cmp(b))),
        (Value::Float64(a), Value::Float64(b)) => Ok(Some(a.total_cmp(b))),
        (Value::Timestamp(a), Value::Timestamp(b)) => Ok(Some(a.cmp(b))),
        (Value::VarChar(a), Value::VarChar(b)) => Ok(Some(a.cmp(b))),
        (Value::VarBytes(a), Value::VarBytes(b)) => Ok(Some(a.cmp(b))),
        (Value::Timestamp(a), Value::VarChar(s)) => {
            let b = crate::sql::types::parse_timestamp_micros(s)?;
            Ok(Some(a.cmp(&b)))
        }
        (Value::VarChar(s), Value::Timestamp(b)) => {
            let a = crate::sql::types::parse_timestamp_micros(s)?;
            Ok(Some(a.cmp(b)))
        }
        (
            Value::List {
                elem: e1,
                depth: d1,
                values: a,
            },
            Value::List {
                elem: e2,
                depth: d2,
                values: b,
            },
        ) => {
            if d1 != d2 || (e1 != e2 && !(e1.is_numeric() && e2.is_numeric())) {
                return Err(Error::SqlExec(format!(
                    "cannot compare {} and {}",
                    lhs.type_name(),
                    rhs.type_name()
                )));
            }
            for (x, y) in a.iter().zip(b.iter()) {
                let ord = match (x, y) {
                    (Value::Null, Value::Null) => Ordering::Equal,
                    (Value::Null, _) => Ordering::Greater,
                    (_, Value::Null) => Ordering::Less,
                    (x, y) => sql_compare(x, y)?.unwrap(),
                };
                if ord != Ordering::Equal {
                    return Ok(Some(ord));
                }
            }
            Ok(Some(a.len().cmp(&b.len())))
        }
        (a, b) => {
            if let (Some(a), Some(b)) = (SqlNumber::from_value(a), SqlNumber::from_value(b)) {
                return Ok(Some(a.cmp(b)));
            }
            Err(Error::SqlExec(format!(
                "cannot compare {} and {}",
                a.type_name(),
                b.type_name()
            )))
        }
    }
}

/// Validate a shift amount against the bit width of the shifted type.
#[inline]
pub(crate) fn checked_shift_amount(amount: i128, bits: u32) -> Result<u32> {
    if (0..i128::from(bits)).contains(&amount) {
        Ok(amount as u32)
    } else {
        Err(Error::SqlExec(format!(
            "shift amount {amount} out of range [0, {bits})"
        )))
    }
}

/// Apply an integer bitwise operator to two native operands of the same width.
macro_rules! bitwise_native {
    ($op:expr, $x:expr, $y:expr) => {
        match $op {
            BinaryOp::BitwiseAnd => $x & $y,
            BinaryOp::BitwiseOr => $x | $y,
            BinaryOp::BitwiseXor => $x ^ $y,
            _ => unreachable!(),
        }
    };
}

fn bitwise_int_operand(v: &Value) -> Option<i128> {
    match *v {
        Value::Int32(x) => Some(i128::from(x)),
        Value::Int64(x) => Some(i128::from(x)),
        Value::UInt64(x) => Some(i128::from(x)),
        _ => None,
    }
}

/// Scalar FN-4 bitwise operators (`&`, `|`, `#`, `<<`, `>>`). Types follow
/// [`bitwise_result_type`](super::types::bitwise_result_type); a negative signed operand mixed
/// with `UINT64` and a shift amount outside `[0, bit width)` raise `Error::SqlExec`.
pub(crate) fn eval_bitwise_scalar(lhs: &Value, op: BinaryOp, rhs: &Value) -> Result<Value> {
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Value::Null);
    }
    let unsupported = || {
        Error::SqlExec(format!(
            "operator {} unsupported for {} and {}",
            op.symbol(),
            lhs.type_name(),
            rhs.type_name()
        ))
    };
    let (Some(ta), Some(tb)) = (value_data_type(lhs), value_data_type(rhs)) else {
        return Err(unsupported());
    };
    let common = super::types::bitwise_result_type(op, ta, tb).ok_or_else(unsupported)?;
    let (Some(a), Some(b)) = (bitwise_int_operand(lhs), bitwise_int_operand(rhs)) else {
        return Err(unsupported());
    };
    if matches!(op, BinaryOp::ShiftLeft | BinaryOp::ShiftRight) {
        return match common {
            DataType::Int32 => {
                let n = checked_shift_amount(b, 32)?;
                let x = a as i32;
                Ok(Value::Int32(if op == BinaryOp::ShiftLeft {
                    x << n
                } else {
                    x >> n
                }))
            }
            DataType::Int64 => {
                let n = checked_shift_amount(b, 64)?;
                let x = a as i64;
                Ok(Value::Int64(if op == BinaryOp::ShiftLeft {
                    x << n
                } else {
                    x >> n
                }))
            }
            DataType::UInt64 => {
                let n = checked_shift_amount(b, 64)?;
                let x = a as u64;
                Ok(Value::UInt64(if op == BinaryOp::ShiftLeft {
                    x << n
                } else {
                    x >> n
                }))
            }
            _ => unreachable!(),
        };
    }
    match common {
        DataType::Int32 => Ok(Value::Int32(bitwise_native!(op, a as i32, b as i32))),
        DataType::Int64 => Ok(Value::Int64(bitwise_native!(op, a as i64, b as i64))),
        DataType::UInt64 => {
            let to_u64 = |x: i128| {
                u64::try_from(x)
                    .map_err(|_| Error::SqlExec(format!("integer {x} out of range for UINT64")))
            };
            Ok(Value::UInt64(bitwise_native!(op, to_u64(a)?, to_u64(b)?)))
        }
        _ => unreachable!(),
    }
}

/// `bit_count(x)` over an integer (FN-4); signed values count their two's complement bits.
pub(crate) fn eval_bit_count_scalar(v: &Value) -> Result<Value> {
    match *v {
        Value::Null => Ok(Value::Null),
        Value::Int32(x) => Ok(Value::Int64(i64::from(x.count_ones()))),
        Value::Int64(x) => Ok(Value::Int64(i64::from(x.count_ones()))),
        Value::UInt64(x) => Ok(Value::Int64(i64::from(x.count_ones()))),
        ref other => Err(Error::SqlExec(format!(
            "BIT_COUNT unsupported for {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn eval_unary_scalar(op: UnaryOp, v: Value) -> Result<Value> {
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
        (UnaryOp::BitwiseNot, Value::Int32(x)) => Ok(Value::Int32(!x)),
        (UnaryOp::BitwiseNot, Value::Int64(x)) => Ok(Value::Int64(!x)),
        (UnaryOp::BitwiseNot, Value::UInt64(x)) => Ok(Value::UInt64(!x)),
        (op, other) => Err(Error::SqlExec(format!(
            "unary operator {op:?} unsupported for {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn eval_abs_scalar(v: Value) -> Result<Value> {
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

pub(crate) fn value_to_f64(v: &Value, fn_name: &'static str) -> Result<Option<f64>> {
    match v {
        Value::Null => Ok(None),
        Value::Int32(x) => Ok(Some(f64::from(*x))),
        Value::Int64(x) => Ok(Some(*x as f64)),
        Value::UInt64(x) => Ok(Some(*x as f64)),
        Value::Float32(x) => Ok(Some(f64::from(*x))),
        Value::Float64(x) => Ok(Some(*x)),
        other => Err(Error::SqlExec(format!(
            "{fn_name} expects numeric argument, got {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn value_to_scale(v: &Value, fn_name: &'static str) -> Result<Option<i64>> {
    match v {
        Value::Null => Ok(None),
        Value::Int32(x) => Ok(Some(i64::from(*x))),
        Value::Int64(x) => Ok(Some(*x)),
        Value::UInt64(x) => i64::try_from(*x)
            .map(Some)
            .map_err(|_| Error::SqlExec(format!("{fn_name} scale {x} out of range for INT64"))),
        other => Err(Error::SqlExec(format!(
            "{fn_name} scale expects integer argument, got {}",
            other.type_name()
        ))),
    }
}

#[inline]
pub(crate) fn eval_sqrt_f64(x: f64) -> Result<f64> {
    if x < 0.0 {
        return Err(Error::SqlExec("SQRT of negative number".into()));
    }
    Ok(x.sqrt())
}

#[inline]
pub(crate) fn eval_ln_f64(x: f64) -> Result<f64> {
    if x <= 0.0 {
        return Err(Error::SqlExec("LN of non-positive number".into()));
    }
    Ok(x.ln())
}

#[inline]
pub(crate) fn eval_log10_f64(x: f64) -> Result<f64> {
    if x <= 0.0 {
        return Err(Error::SqlExec("LOG10 of non-positive number".into()));
    }
    Ok(x.log10())
}

#[inline]
pub(crate) fn eval_log2_f64(x: f64) -> Result<f64> {
    if x <= 0.0 {
        return Err(Error::SqlExec("LOG2 of non-positive number".into()));
    }
    Ok(x.log2())
}

#[inline]
pub(crate) fn eval_log_base_f64(base: f64, x: f64) -> Result<f64> {
    if base <= 0.0 || base == 1.0 {
        return Err(Error::SqlExec(
            "LOG base must be positive and not equal to 1".into(),
        ));
    }
    if x <= 0.0 {
        return Err(Error::SqlExec("LOG of non-positive number".into()));
    }
    Ok(x.log(base))
}

#[inline]
pub(crate) fn eval_power_f64(base: f64, exp: f64) -> Result<f64> {
    if base == 0.0 && exp < 0.0 {
        return Err(Error::SqlExec(
            "POWER of zero raised to a negative exponent".into(),
        ));
    }
    if base < 0.0 && exp.is_finite() && exp.fract() != 0.0 {
        return Err(Error::SqlExec(
            "POWER of negative number raised to a non-integer exponent".into(),
        ));
    }
    Ok(base.powf(exp))
}

pub(crate) fn eval_unary_float_math_scalar(func: ScalarFunc, v: &Value) -> Result<Value> {
    let fn_name = match func {
        ScalarFunc::Sqrt => "SQRT",
        ScalarFunc::Cbrt => "CBRT",
        ScalarFunc::Exp => "EXP",
        ScalarFunc::Ln => "LN",
        ScalarFunc::Log10 => "LOG10",
        ScalarFunc::Log2 => "LOG2",
        ScalarFunc::Degrees => "DEGREES",
        ScalarFunc::Radians => "RADIANS",
        _ => unreachable!(),
    };
    let Some(x) = value_to_f64(v, fn_name)? else {
        return Ok(Value::Null);
    };
    let out = match func {
        ScalarFunc::Sqrt => eval_sqrt_f64(x)?,
        ScalarFunc::Cbrt => x.cbrt(),
        ScalarFunc::Exp => x.exp(),
        ScalarFunc::Ln => eval_ln_f64(x)?,
        ScalarFunc::Log10 => eval_log10_f64(x)?,
        ScalarFunc::Log2 => eval_log2_f64(x)?,
        ScalarFunc::Degrees => x.to_degrees(),
        ScalarFunc::Radians => x.to_radians(),
        _ => unreachable!(),
    };
    Ok(Value::Float64(out))
}

pub(crate) fn eval_binary_float_math_scalar(
    func: ScalarFunc,
    lhs: &Value,
    rhs: &Value,
) -> Result<Value> {
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Value::Null);
    }
    let fn_name = match func {
        ScalarFunc::Power => "POWER",
        ScalarFunc::LogBase => "LOG",
        _ => unreachable!(),
    };
    let a = value_to_f64(lhs, fn_name)?.unwrap();
    let b = value_to_f64(rhs, fn_name)?.unwrap();
    let out = match func {
        ScalarFunc::Power => eval_power_f64(a, b)?,
        ScalarFunc::LogBase => eval_log_base_f64(a, b)?,
        _ => unreachable!(),
    };
    Ok(Value::Float64(out))
}

pub(crate) fn eval_floor_ceil_scalar(v: Value, is_ceil: bool) -> Result<Value> {
    let fn_name = if is_ceil { "CEIL" } else { "FLOOR" };
    match v {
        Value::Null => Ok(Value::Null),
        Value::Int32(x) => Ok(Value::Int32(x)),
        Value::Int64(x) => Ok(Value::Int64(x)),
        Value::UInt64(x) => Ok(Value::UInt64(x)),
        Value::Float32(x) => Ok(Value::Float32(if is_ceil { x.ceil() } else { x.floor() })),
        Value::Float64(x) => Ok(Value::Float64(if is_ceil { x.ceil() } else { x.floor() })),
        other => Err(Error::SqlExec(format!(
            "{fn_name} expects numeric argument, got {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn eval_sign_scalar(v: Value) -> Result<Value> {
    match v {
        Value::Null => Ok(Value::Null),
        Value::Int32(x) => Ok(Value::Int32(x.signum())),
        Value::Int64(x) => Ok(Value::Int64(x.signum())),
        Value::UInt64(x) => Ok(Value::UInt64(u64::from(x > 0))),
        Value::Float32(x) => Ok(Value::Float32(if x.is_nan() {
            x
        } else if x > 0.0 {
            1.0
        } else if x < 0.0 {
            -1.0
        } else {
            0.0
        })),
        Value::Float64(x) => Ok(Value::Float64(if x.is_nan() {
            x
        } else if x > 0.0 {
            1.0
        } else if x < 0.0 {
            -1.0
        } else {
            0.0
        })),
        other => Err(Error::SqlExec(format!(
            "SIGN expects numeric argument, got {}",
            other.type_name()
        ))),
    }
}

#[inline]
pub(crate) fn eval_round_trunc_f64(x: f64, scale: i64, is_round: bool) -> f64 {
    if !x.is_finite() {
        return x;
    }
    let apply = |v: f64| if is_round { v.round() } else { v.trunc() };
    if scale == 0 {
        return apply(x);
    }
    if scale > 0 {
        if scale > 325 {
            return x;
        }
        if scale <= 308 {
            let factor = 10_f64.powi(scale as i32);
            let scaled = x * factor;
            return if scaled.is_finite() {
                apply(scaled) / factor
            } else {
                x
            };
        }
        let f1 = 10_f64.powi(300);
        let f2 = 10_f64.powi((scale - 300) as i32);
        let s1 = x * f1;
        if !s1.is_finite() {
            return x;
        }
        let s2 = s1 * f2;
        return if s2.is_finite() {
            (apply(s2) / f2) / f1
        } else {
            x
        };
    }
    let k = scale.unsigned_abs();
    if k > 308 {
        return 0.0_f64.copysign(x);
    }
    let factor = 10_f64.powi(k as i32);
    apply(x / factor) * factor
}

#[inline]
pub(crate) fn eval_round_trunc_int128(v: i128, scale: i64, is_round: bool) -> i128 {
    if scale >= 0 {
        return v;
    }
    let k = scale.unsigned_abs();
    if k >= 20 {
        return 0;
    }
    let p = 10_i128.pow(k as u32);
    let q = v / p;
    if !is_round {
        return q * p;
    }
    let r = v % p;
    let half = p / 2;
    let rq = if r >= half {
        q + 1
    } else if r <= -half {
        q - 1
    } else {
        q
    };
    rq * p
}

pub(crate) fn eval_round_trunc_scalar(
    val: Value,
    scale_val: Option<&Value>,
    is_round: bool,
) -> Result<Value> {
    let fn_name = if is_round { "ROUND" } else { "TRUNC" };
    if matches!(val, Value::Null) || matches!(scale_val, Some(Value::Null)) {
        return Ok(Value::Null);
    }
    let scale = match scale_val {
        Some(sv) => value_to_scale(sv, fn_name)?.unwrap(),
        None => 0,
    };
    match val {
        Value::Int32(x) => {
            let res = eval_round_trunc_int128(i128::from(x), scale, is_round);
            i32::try_from(res)
                .map(Value::Int32)
                .map_err(|_| Error::SqlExec(format!("{fn_name}(INT32) overflow")))
        }
        Value::Int64(x) => {
            let res = eval_round_trunc_int128(i128::from(x), scale, is_round);
            i64::try_from(res)
                .map(Value::Int64)
                .map_err(|_| Error::SqlExec(format!("{fn_name}(INT64) overflow")))
        }
        Value::UInt64(x) => {
            let res = eval_round_trunc_int128(i128::from(x), scale, is_round);
            u64::try_from(res)
                .map(Value::UInt64)
                .map_err(|_| Error::SqlExec(format!("{fn_name}(UINT64) overflow")))
        }
        Value::Float32(x) => Ok(Value::Float32(
            eval_round_trunc_f64(f64::from(x), scale, is_round) as f32,
        )),
        Value::Float64(x) => Ok(Value::Float64(eval_round_trunc_f64(x, scale, is_round))),
        other => Err(Error::SqlExec(format!(
            "{fn_name} expects numeric argument, got {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn eval_mod_scalar(lhs: &Value, rhs: &Value) -> Result<Value> {
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Value::Null);
    }
    let ta = value_data_type(lhs).unwrap();
    let tb = value_data_type(rhs).unwrap();
    let common = promote_numeric_type(ta, tb).ok_or_else(|| {
        Error::SqlExec(format!(
            "MOD expects numeric arguments, got {} and {}",
            lhs.type_name(),
            rhs.type_name()
        ))
    })?;
    let a = coerce_value(lhs.clone(), common)?;
    let b = coerce_value(rhs.clone(), common)?;
    match (a, b) {
        (Value::Int32(x), Value::Int32(y)) => {
            if y == 0 {
                return Err(Error::SqlExec("modulo by zero".into()));
            }
            Ok(Value::Int32(if y == -1 { 0 } else { x % y }))
        }
        (Value::Int64(x), Value::Int64(y)) => {
            if y == 0 {
                return Err(Error::SqlExec("modulo by zero".into()));
            }
            Ok(Value::Int64(if y == -1 { 0 } else { x % y }))
        }
        (Value::UInt64(x), Value::UInt64(y)) => {
            if y == 0 {
                return Err(Error::SqlExec("modulo by zero".into()));
            }
            Ok(Value::UInt64(x % y))
        }
        (Value::Float32(x), Value::Float32(y)) => {
            if y == 0.0 {
                return Err(Error::SqlExec("modulo by zero".into()));
            }
            Ok(Value::Float32(x % y))
        }
        (Value::Float64(x), Value::Float64(y)) => {
            if y == 0.0 {
                return Err(Error::SqlExec("modulo by zero".into()));
            }
            Ok(Value::Float64(x % y))
        }
        _ => unreachable!(),
    }
}

pub(crate) fn eval_ts_arith_scalar(lhs: &Value, op: BinaryOp, rhs: &Value) -> Result<Value> {
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Value::Null);
    }
    match (op, lhs, rhs) {
        (BinaryOp::TsAdd, Value::Timestamp(ts), Value::Int64(dur))
        | (BinaryOp::TsAdd, Value::Int64(dur), Value::Timestamp(ts)) => ts
            .checked_add(*dur)
            .map(Value::Timestamp)
            .ok_or_else(|| Error::SqlExec("TIMESTAMP arithmetic overflow".into())),
        (BinaryOp::TsSub, Value::Timestamp(ts), Value::Int64(dur)) => ts
            .checked_sub(*dur)
            .map(Value::Timestamp)
            .ok_or_else(|| Error::SqlExec("TIMESTAMP arithmetic overflow".into())),
        (BinaryOp::TsDiff, Value::Timestamp(a), Value::Timestamp(b)) => a
            .checked_sub(*b)
            .map(Value::Int64)
            .ok_or_else(|| Error::SqlExec("TIMESTAMP arithmetic overflow".into())),
        _ => Err(Error::SqlExec(format!(
            "arithmetic {op:?} unsupported for {} and {}",
            lhs.type_name(),
            rhs.type_name()
        ))),
    }
}

pub(crate) fn eval_arith_scalar(lhs: &Value, op: BinaryOp, rhs: &Value) -> Result<Value> {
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
            let r = match op {
                BinaryOp::Add => x + y,
                BinaryOp::Sub => x - y,
                BinaryOp::Mul => x * y,
                BinaryOp::Div => x / y,
                BinaryOp::Mod => x % y,
                _ => unreachable!(),
            };
            Ok(Value::Float32(r))
        }
        (Value::Float64(x), Value::Float64(y)) => {
            if matches!(op, BinaryOp::Div | BinaryOp::Mod) && y == 0.0 {
                return Err(Error::SqlExec("division by zero".into()));
            }
            let r = match op {
                BinaryOp::Add => x + y,
                BinaryOp::Sub => x - y,
                BinaryOp::Mul => x * y,
                BinaryOp::Div => x / y,
                BinaryOp::Mod => x % y,
                _ => unreachable!(),
            };
            Ok(Value::Float64(r))
        }
        _ => unreachable!(),
    }
}

fn eval_scalar_func(
    func: ScalarFunc,
    args: &[BoundExpr],
    row: &[Value],
    params: &[Value],
) -> Result<Value> {
    match func {
        ScalarFunc::Coalesce => {
            for arg in args {
                let v = eval_expr(arg, row, params)?;
                if !matches!(v, Value::Null) {
                    return Ok(v);
                }
            }
            Ok(Value::Null)
        }
        ScalarFunc::NullIf => {
            let a = eval_expr(&args[0], row, params)?;
            let b = eval_expr(&args[1], row, params)?;
            if matches!(sql_compare(&a, &b)?, Some(Ordering::Equal)) {
                Ok(Value::Null)
            } else {
                Ok(a)
            }
        }
        ScalarFunc::Lower => match eval_expr(&args[0], row, params)? {
            Value::Null => Ok(Value::Null),
            Value::VarChar(s) => Ok(Value::VarChar(s.to_lowercase())),
            other => Err(Error::SqlExec(format!(
                "LOWER expects VARCHAR, got {}",
                other.type_name()
            ))),
        },
        ScalarFunc::Upper => match eval_expr(&args[0], row, params)? {
            Value::Null => Ok(Value::Null),
            Value::VarChar(s) => Ok(Value::VarChar(s.to_uppercase())),
            other => Err(Error::SqlExec(format!(
                "UPPER expects VARCHAR, got {}",
                other.type_name()
            ))),
        },
        ScalarFunc::Trim => match eval_expr(&args[0], row, params)? {
            Value::Null => Ok(Value::Null),
            Value::VarChar(s) => Ok(Value::VarChar(s.trim().to_string())),
            other => Err(Error::SqlExec(format!(
                "TRIM expects VARCHAR, got {}",
                other.type_name()
            ))),
        },
        ScalarFunc::Length => match eval_expr(&args[0], row, params)? {
            Value::Null => Ok(Value::Null),
            Value::VarChar(s) => Ok(Value::Int64(s.chars().count() as i64)),
            Value::VarBytes(b) => Ok(Value::Int64(b.len() as i64)),
            other => Err(Error::SqlExec(format!(
                "LENGTH expects VARCHAR or VARBYTES, got {}",
                other.type_name()
            ))),
        },
        ScalarFunc::Concat => {
            let mut out = String::new();
            for arg in args {
                let v = eval_expr(arg, row, params)?;
                if !matches!(v, Value::Null) {
                    out.push_str(&format_value(&v));
                }
            }
            Ok(Value::VarChar(out))
        }
        ScalarFunc::Substring => {
            let s = match eval_expr(&args[0], row, params)? {
                Value::Null => return Ok(Value::Null),
                Value::VarChar(s) => s,
                other => {
                    return Err(Error::SqlExec(format!(
                        "SUBSTRING expects VARCHAR, got {}",
                        other.type_name()
                    )));
                }
            };
            let start = match eval_expr(&args[1], row, params)? {
                Value::Null => return Ok(Value::Null),
                v => match coerce_value(v, DataType::Int64)? {
                    Value::Int64(n) => n,
                    _ => unreachable!(),
                },
            };
            let start_offset = i128::from(start) - 1;
            let first = start_offset.max(0);
            let chars = s.chars().skip(usize::try_from(first).unwrap_or(usize::MAX));
            let result = if args.len() == 3 {
                let len = match eval_expr(&args[2], row, params)? {
                    Value::Null => return Ok(Value::Null),
                    v => match coerce_value(v, DataType::Int64)? {
                        Value::Int64(n) => n,
                        _ => unreachable!(),
                    },
                };
                if len < 0 {
                    return Err(Error::SqlExec("negative substring length".into()));
                }
                let count = (start_offset + i128::from(len)).max(0) - first;
                chars
                    .take(usize::try_from(count).unwrap_or(usize::MAX))
                    .collect()
            } else {
                chars.collect()
            };
            Ok(Value::VarChar(result))
        }
        ScalarFunc::Abs => eval_abs_scalar(eval_expr(&args[0], row, params)?),
        ScalarFunc::Pi => Ok(Value::Float64(std::f64::consts::PI)),
        ScalarFunc::Sqrt
        | ScalarFunc::Cbrt
        | ScalarFunc::Exp
        | ScalarFunc::Ln
        | ScalarFunc::Log10
        | ScalarFunc::Log2
        | ScalarFunc::Degrees
        | ScalarFunc::Radians => {
            let v = eval_expr(&args[0], row, params)?;
            eval_unary_float_math_scalar(func, &v)
        }
        ScalarFunc::Power | ScalarFunc::LogBase => {
            let a = eval_expr(&args[0], row, params)?;
            let b = eval_expr(&args[1], row, params)?;
            eval_binary_float_math_scalar(func, &a, &b)
        }
        ScalarFunc::Floor => eval_floor_ceil_scalar(eval_expr(&args[0], row, params)?, false),
        ScalarFunc::Ceil => eval_floor_ceil_scalar(eval_expr(&args[0], row, params)?, true),
        ScalarFunc::Sign => eval_sign_scalar(eval_expr(&args[0], row, params)?),
        ScalarFunc::BitCount => eval_bit_count_scalar(&eval_expr(&args[0], row, params)?),
        ScalarFunc::Round => {
            let v = eval_expr(&args[0], row, params)?;
            let s = if args.len() == 2 {
                Some(eval_expr(&args[1], row, params)?)
            } else {
                None
            };
            eval_round_trunc_scalar(v, s.as_ref(), true)
        }
        ScalarFunc::Trunc => {
            let v = eval_expr(&args[0], row, params)?;
            let s = if args.len() == 2 {
                Some(eval_expr(&args[1], row, params)?)
            } else {
                None
            };
            eval_round_trunc_scalar(v, s.as_ref(), false)
        }
        ScalarFunc::Mod => {
            let a = eval_expr(&args[0], row, params)?;
            let b = eval_expr(&args[1], row, params)?;
            eval_mod_scalar(&a, &b)
        }
        ScalarFunc::Greatest | ScalarFunc::Least => {
            let is_greatest = func == ScalarFunc::Greatest;
            let mut best: Option<Value> = None;
            for arg in args {
                let v = eval_expr(arg, row, params)?;
                if matches!(v, Value::Null) {
                    continue;
                }
                match &best {
                    None => best = Some(v),
                    Some(cur) => {
                        let ord = sql_compare(&v, cur)?.unwrap();
                        if (is_greatest && ord == Ordering::Greater)
                            || (!is_greatest && ord == Ordering::Less)
                        {
                            best = Some(v);
                        }
                    }
                }
            }
            Ok(best.unwrap_or(Value::Null))
        }
        ScalarFunc::MakeArray(target_dt) => {
            let mut vals = Vec::with_capacity(args.len());
            for arg in args {
                vals.push(eval_expr(arg, row, params)?);
            }
            eval_make_array_scalar(target_dt, vals)
        }
        ScalarFunc::ArrayCat => {
            let a = eval_expr(&args[0], row, params)?;
            let b = eval_expr(&args[1], row, params)?;
            eval_array_cat_scalar(a, b)
        }
        ScalarFunc::ArrayAppend => {
            let a = eval_expr(&args[0], row, params)?;
            let e = eval_expr(&args[1], row, params)?;
            eval_array_append_scalar(a, e)
        }
        ScalarFunc::ArrayPrepend => {
            let e = eval_expr(&args[0], row, params)?;
            let a = eval_expr(&args[1], row, params)?;
            eval_array_prepend_scalar(e, a)
        }
        ScalarFunc::ArrayIndex => {
            let a = eval_expr(&args[0], row, params)?;
            let idx = eval_expr(&args[1], row, params)?;
            eval_array_index_scalar(&a, &idx)
        }
        ScalarFunc::ArraySlice => {
            let a = eval_expr(&args[0], row, params)?;
            let lo = eval_expr(&args[1], row, params)?;
            let hi = eval_expr(&args[2], row, params)?;
            eval_array_slice_scalar(&a, &lo, &hi)
        }
        ScalarFunc::ArrayDistinct => eval_array_distinct_scalar(eval_expr(&args[0], row, params)?),
        ScalarFunc::ArraySort => eval_array_sort_scalar(eval_expr(&args[0], row, params)?),
        ScalarFunc::Ntile => eval_ntile_scalar(
            &eval_expr(&args[0], row, params)?,
            &eval_expr(&args[1], row, params)?,
            &eval_expr(&args[2], row, params)?,
        ),
        ScalarFunc::RowKey | ScalarFunc::RowText => {
            let mut vals = Vec::with_capacity(args.len());
            for arg in args {
                vals.push(eval_expr(arg, row, params)?);
            }
            Ok(if func == ScalarFunc::RowKey {
                row_key(&vals).map_or(Value::Null, Value::VarBytes)
            } else {
                Value::VarChar(row_text(&vals))
            })
        }
        ScalarFunc::Cardinality => {
            let a = eval_expr(&args[0], row, params)?;
            eval_cardinality_scalar(&a)
        }
        ScalarFunc::ArrayLength => {
            let a = eval_expr(&args[0], row, params)?;
            let dim = eval_expr(&args[1], row, params)?;
            eval_array_length_scalar(&a, &dim)
        }
        ScalarFunc::ArrayPosition => {
            let a = eval_expr(&args[0], row, params)?;
            let e = eval_expr(&args[1], row, params)?;
            eval_array_position_scalar(&a, &e)
        }
        ScalarFunc::ArrayContains => {
            let a = eval_expr(&args[0], row, params)?;
            let e = eval_expr(&args[1], row, params)?;
            eval_array_contains_scalar(&a, &e)
        }
        ScalarFunc::ArrayContainsAll => {
            let a = eval_expr(&args[0], row, params)?;
            let b = eval_expr(&args[1], row, params)?;
            eval_array_contains_all_scalar(&a, &b)
        }
        ScalarFunc::ArrayContainedBy => {
            let a = eval_expr(&args[0], row, params)?;
            let b = eval_expr(&args[1], row, params)?;
            eval_array_contains_all_scalar(&b, &a)
        }
        ScalarFunc::ArrayOverlap => {
            let a = eval_expr(&args[0], row, params)?;
            let b = eval_expr(&args[1], row, params)?;
            eval_array_overlap_scalar(&a, &b)
        }
        ScalarFunc::ArrayAny(op) => {
            let lhs = eval_expr(&args[0], row, params)?;
            let arr = eval_expr(&args[1], row, params)?;
            eval_array_quantified_scalar(&lhs, op, &arr, false)
        }
        ScalarFunc::ArrayAll(op) => {
            let lhs = eval_expr(&args[0], row, params)?;
            let arr = eval_expr(&args[1], row, params)?;
            eval_array_quantified_scalar(&lhs, op, &arr, true)
        }
        ScalarFunc::Hash64 => {
            let mut vals = Vec::with_capacity(args.len());
            for arg in args {
                vals.push(eval_expr(arg, row, params)?);
            }
            Ok(Value::UInt64(eval_hash64_scalar(&vals)))
        }
        ScalarFunc::Random => Ok(Value::Float64(crate::exec::xxh3::next_random_f64())),
        ScalarFunc::SetSeed => {
            let v = eval_expr(&args[0], row, params)?;
            eval_setseed_scalar(&v)
        }
    }
}

/// Bucket of the 1-based `row_number` when `count` rows are split into `buckets` groups whose
/// sizes differ by at most one, larger groups first.
pub(crate) fn eval_ntile_scalar(row_number: &Value, count: &Value, n: &Value) -> Result<Value> {
    let int = |v: &Value| match coerce_value(v.clone(), DataType::Int64)? {
        Value::Int64(v) => Ok(Some(v)),
        _ => Ok::<_, Error>(None),
    };
    let (Some(row_number), Some(count), Some(n)) = (int(row_number)?, int(count)?, int(n)?) else {
        return Ok(Value::Null);
    };
    if n <= 0 {
        return Err(Error::SqlExec(
            "argument of NTILE must be greater than zero".into(),
        ));
    }
    let (size, larger) = (count / n, count % n);
    let row = row_number - 1;
    // `larger < n` and `size + 1 <= count + 1`, and their product is at most `count + n`.
    let in_larger = i128::from(larger) * (i128::from(size) + 1);
    let bucket = if i128::from(row) < in_larger {
        i128::from(row) / (i128::from(size) + 1)
    } else {
        (i128::from(row) - in_larger) / i128::from(size) + i128::from(larger)
    };
    Ok(Value::Int64(bucket as i64 + 1))
}

/// Order-preserving encoding of a row, or `None` if a field is NULL.
pub(crate) fn row_key(vals: &[Value]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(vals.len() * 9);
    for v in vals {
        if matches!(v, Value::Null) {
            return None;
        }
        crate::index::key::encode_value(v, &mut out);
    }
    Some(out)
}

/// PostgreSQL text form of a row. Distinct rows have distinct texts: NULL is empty and an
/// empty string is quoted.
pub(crate) fn row_text(vals: &[Value]) -> String {
    let mut out = String::from("(");
    for (i, v) in vals.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        if matches!(v, Value::Null) {
            continue;
        }
        let text = crate::sql::types::format_value(v);
        let special = |c: char| c.is_whitespace() || matches!(c, ',' | '(' | ')' | '"' | '\\');
        if text.is_empty() || text.contains(special) {
            out.push('"');
            for c in text.chars() {
                if matches!(c, '"' | '\\') {
                    out.push(c);
                }
                out.push(c);
            }
            out.push('"');
        } else {
            out.push_str(&text);
        }
    }
    out.push(')');
    out
}

fn map_list(a: Value, name: &str, f: impl FnOnce(Vec<Value>) -> Vec<Value>) -> Result<Value> {
    match a {
        Value::Null => Ok(Value::Null),
        Value::List {
            elem,
            depth,
            values,
        } => Ok(Value::List {
            elem,
            depth,
            values: f(values),
        }),
        other => Err(Error::SqlExec(format!(
            "{name} expects array, got {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn eval_array_sort_scalar(a: Value) -> Result<Value> {
    map_list(a, "ARRAY_SORT", |values| {
        let mut values = values;
        values.sort_by(array_element_cmp);
        values
    })
}

pub(crate) fn eval_array_distinct_scalar(a: Value) -> Result<Value> {
    map_list(a, "ARRAY_DISTINCT", |values| {
        let mut order: Vec<usize> = (0..values.len()).collect();
        order.sort_by(|&a, &b| array_element_cmp(&values[a], &values[b]).then(a.cmp(&b)));
        let mut keep = vec![false; values.len()];
        for (i, &pos) in order.iter().enumerate() {
            keep[pos] = i == 0 || array_element_cmp(&values[order[i - 1]], &values[pos]).is_ne();
        }
        values
            .into_iter()
            .zip(keep)
            .filter_map(|(v, keep)| keep.then_some(v))
            .collect()
    })
}

/// Total order of array elements: the SQL order with NULL last.
fn array_element_cmp(a: &Value, b: &Value) -> Ordering {
    match (matches!(a, Value::Null), matches!(b, Value::Null)) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        // Elements of one array share a type, so they always compare.
        (false, false) => sql_compare(a, b).ok().flatten().unwrap_or(Ordering::Equal),
    }
}

pub(crate) fn eval_hash64_scalar(vals: &[Value]) -> u64 {
    let mut buf = Vec::with_capacity(4 + vals.len() * 20);
    buf.extend_from_slice(&(vals.len() as u32).to_le_bytes());
    for v in vals {
        crate::exec::join_core::encode_join_key_value(v, true, &mut buf, true);
    }
    crate::exec::xxh3::xxh3_64(&buf)
}

pub(crate) fn eval_setseed_scalar(v: &Value) -> Result<Value> {
    if matches!(v, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::Float64(f) = coerce_value(v.clone(), DataType::Float64)? else {
        unreachable!()
    };
    if !f.is_finite() || !(-1.0..=1.0).contains(&f) {
        return Err(Error::SqlExec(format!(
            "setseed argument {f} out of range: must be finite and in [-1.0, 1.0]"
        )));
    }
    let canonical = if f == 0.0 { 0.0 } else { f };
    crate::exec::xxh3::apply_current_setseed(canonical);
    Ok(Value::Null)
}

pub(crate) fn eval_make_array_scalar(target_dt: DataType, raw: Vec<Value>) -> Result<Value> {
    let (elem, depth) = target_dt.list_parts().ok_or_else(|| {
        Error::SqlExec(format!(
            "MakeArray target must be an array type, got {}",
            target_dt.name()
        ))
    })?;
    let child_dt = target_dt.element_type().unwrap();
    let mut values = Vec::with_capacity(raw.len());
    for item in raw {
        values.push(coerce_implicitly(item, child_dt)?);
    }
    crate::types::validate_list_element_count(&values)?;
    Ok(Value::List {
        elem,
        depth,
        values,
    })
}

pub(crate) fn eval_array_cat_scalar(a: Value, b: Value) -> Result<Value> {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return Ok(Value::Null);
    }
    let (ta, tb) = (value_data_type(&a).unwrap(), value_data_type(&b).unwrap());
    let target = match (ta, tb) {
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
            let unified =
                crate::sql::types::lossless_common_type(e1.to_data_type(), e2.to_data_type())
                    .ok_or_else(|| {
                        Error::SqlExec(format!(
                            "cannot concatenate {} and {}",
                            ta.name(),
                            tb.name()
                        ))
                    })?;
            DataType::List {
                elem: crate::types::ScalarType::from_data_type(unified).unwrap(),
                depth: d1,
            }
        }
        _ => {
            return Err(Error::SqlExec(format!(
                "ARRAY_CAT expects two arrays of matching depth, got {} and {}",
                ta.name(),
                tb.name()
            )));
        }
    };
    let Value::List {
        elem,
        depth,
        mut values,
    } = coerce_implicitly(a, target)?
    else {
        unreachable!()
    };
    let Value::List { values: bvals, .. } = coerce_implicitly(b, target)? else {
        unreachable!()
    };
    values.extend(bvals);
    crate::types::validate_list_element_count(&values)?;
    Ok(Value::List {
        elem,
        depth,
        values,
    })
}

pub(crate) fn eval_array_append_scalar(a: Value, e: Value) -> Result<Value> {
    if matches!(a, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::List {
        elem,
        depth,
        mut values,
    } = a
    else {
        return Err(Error::SqlExec(format!(
            "ARRAY_APPEND expects array as first argument, got {}",
            a.type_name()
        )));
    };
    let child_dt = DataType::List { elem, depth }.element_type().unwrap();
    let coerced = coerce_implicitly(e, child_dt)?;
    values.push(coerced);
    crate::types::validate_list_element_count(&values)?;
    Ok(Value::List {
        elem,
        depth,
        values,
    })
}

pub(crate) fn eval_array_prepend_scalar(e: Value, a: Value) -> Result<Value> {
    if matches!(a, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::List {
        elem,
        depth,
        values,
    } = a
    else {
        return Err(Error::SqlExec(format!(
            "ARRAY_PREPEND expects array as second argument, got {}",
            a.type_name()
        )));
    };
    let child_dt = DataType::List { elem, depth }.element_type().unwrap();
    let coerced = coerce_implicitly(e, child_dt)?;
    let mut out = Vec::with_capacity(values.len() + 1);
    out.push(coerced);
    out.extend(values);
    crate::types::validate_list_element_count(&out)?;
    Ok(Value::List {
        elem,
        depth,
        values: out,
    })
}

pub(crate) fn value_to_i64_index(v: &Value, fn_name: &'static str) -> Result<Option<i64>> {
    match v {
        Value::Null => Ok(None),
        Value::Int32(x) => Ok(Some(i64::from(*x))),
        Value::Int64(x) => Ok(Some(*x)),
        Value::UInt64(x) => i64::try_from(*x)
            .map(Some)
            .map_err(|_| Error::SqlExec(format!("{fn_name} index {x} out of range for INT64"))),
        other => Err(Error::SqlExec(format!(
            "{fn_name} expects integer index, got {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn eval_array_index_scalar(a: &Value, idx: &Value) -> Result<Value> {
    if matches!(a, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::List { values, .. } = a else {
        return Err(Error::SqlExec(format!(
            "subscript expects array, got {}",
            a.type_name()
        )));
    };
    let Some(i) = value_to_i64_index(idx, "array subscript")? else {
        return Ok(Value::Null);
    };
    if i < 1 {
        return Ok(Value::Null);
    }
    let zero_based = (i - 1) as usize;
    Ok(values.get(zero_based).cloned().unwrap_or(Value::Null))
}

pub(crate) fn eval_array_slice_scalar(a: &Value, lo: &Value, hi: &Value) -> Result<Value> {
    if matches!(a, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::List {
        elem,
        depth,
        values,
    } = a
    else {
        return Err(Error::SqlExec(format!(
            "slice expects array, got {}",
            a.type_name()
        )));
    };
    let Some(lo_i) = value_to_i64_index(lo, "array slice")? else {
        return Ok(Value::Null);
    };
    let Some(hi_i) = value_to_i64_index(hi, "array slice")? else {
        return Ok(Value::Null);
    };
    let len = values.len();
    let sliced = if lo_i > hi_i || hi_i < 1 || len == 0 {
        Vec::new()
    } else {
        let start = (lo_i.max(1) - 1).min(len as i64) as usize;
        let end = hi_i.min(len as i64) as usize;
        if start >= end {
            Vec::new()
        } else {
            values[start..end].to_vec()
        }
    };
    Ok(Value::List {
        elem: *elem,
        depth: *depth,
        values: sliced,
    })
}

fn leaf_cardinality(depth: u8, values: &[Value]) -> i64 {
    if depth <= 1 {
        return values.len() as i64;
    }
    let mut total = 0i64;
    for item in values {
        if let Value::List {
            depth: d,
            values: inner,
            ..
        } = item
        {
            total = total.saturating_add(leaf_cardinality(d.get(), inner));
        }
    }
    total
}

pub(crate) fn eval_cardinality_scalar(a: &Value) -> Result<Value> {
    match a {
        Value::Null => Ok(Value::Null),
        Value::List { depth, values, .. } => {
            Ok(Value::Int64(leaf_cardinality(depth.get(), values)))
        }
        other => Err(Error::SqlExec(format!(
            "CARDINALITY expects array, got {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn eval_array_length_scalar(a: &Value, dim: &Value) -> Result<Value> {
    if matches!(a, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::List { depth, values, .. } = a else {
        return Err(Error::SqlExec(format!(
            "ARRAY_LENGTH expects array, got {}",
            a.type_name()
        )));
    };
    let Some(d) = value_to_i64_index(dim, "ARRAY_LENGTH")? else {
        return Ok(Value::Null);
    };
    if d < 1 || d > i64::from(depth.get()) {
        return Ok(Value::Null);
    }
    fn dim_len(values: &[Value], remaining_dim: i64) -> Option<i64> {
        if values.is_empty() {
            return None;
        }
        if remaining_dim == 1 {
            return Some(values.len() as i64);
        }
        for item in values {
            if let Value::List { values: inner, .. } = item {
                return dim_len(inner, remaining_dim - 1);
            }
        }
        None
    }
    Ok(dim_len(values, d).map_or(Value::Null, Value::Int64))
}

pub(crate) fn eval_array_position_scalar(a: &Value, e: &Value) -> Result<Value> {
    if matches!(a, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::List { values, .. } = a else {
        return Err(Error::SqlExec(format!(
            "ARRAY_POSITION expects array, got {}",
            a.type_name()
        )));
    };
    for (idx, item) in values.iter().enumerate() {
        let eq = match (item, e) {
            (Value::Null, Value::Null) => true,
            (Value::Null, _) | (_, Value::Null) => false,
            (x, y) => matches!(sql_compare(x, y)?, Some(Ordering::Equal)),
        };
        if eq {
            return Ok(Value::Int64((idx + 1) as i64));
        }
    }
    Ok(Value::Null)
}

pub(crate) fn eval_array_contains_scalar(a: &Value, e: &Value) -> Result<Value> {
    if matches!(a, Value::Null) {
        return Ok(Value::Null);
    }
    let pos = eval_array_position_scalar(a, e)?;
    Ok(Value::Bool(!matches!(pos, Value::Null)))
}

fn check_compatible_list_pair(a: &Value, b: &Value, op_name: &'static str) -> Result<()> {
    match (a, b) {
        (
            Value::List {
                elem: e1,
                depth: d1,
                ..
            },
            Value::List {
                elem: e2,
                depth: d2,
                ..
            },
        ) if d1 == d2 && (e1 == e2 || (e1.is_numeric() && e2.is_numeric())) => Ok(()),
        _ => Err(Error::SqlExec(format!(
            "{op_name} requires arrays of compatible types, got {} and {}",
            a.type_name(),
            b.type_name()
        ))),
    }
}

pub(crate) fn eval_array_contains_all_scalar(a: &Value, b: &Value) -> Result<Value> {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return Ok(Value::Null);
    }
    check_compatible_list_pair(a, b, "array containment")?;
    let (Value::List { values: av, .. }, Value::List { values: bv, .. }) = (a, b) else {
        unreachable!()
    };
    if bv.is_empty() {
        return Ok(Value::Bool(true));
    }
    if av.is_empty() {
        return Ok(Value::Bool(false));
    }
    if av.len().saturating_mul(bv.len()) <= 64 {
        for needle in bv {
            let mut found = false;
            for item in av {
                let eq = match (item, needle) {
                    (Value::Null, Value::Null) => true,
                    (Value::Null, _) | (_, Value::Null) => false,
                    (x, y) => matches!(sql_compare(x, y)?, Some(Ordering::Equal)),
                };
                if eq {
                    found = true;
                    break;
                }
            }
            if !found {
                return Ok(Value::Bool(false));
            }
        }
        return Ok(Value::Bool(true));
    }
    let mut set = std::collections::HashSet::with_capacity(av.len());
    let mut buf = Vec::new();
    for item in av {
        buf.clear();
        crate::exec::join_core::encode_join_key_value(item, true, &mut buf, false);
        set.insert(buf.clone());
    }
    for needle in bv {
        buf.clear();
        crate::exec::join_core::encode_join_key_value(needle, true, &mut buf, false);
        if !set.contains(&buf) {
            return Ok(Value::Bool(false));
        }
    }
    Ok(Value::Bool(true))
}

pub(crate) fn eval_array_overlap_scalar(a: &Value, b: &Value) -> Result<Value> {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return Ok(Value::Null);
    }
    check_compatible_list_pair(a, b, "array overlap")?;
    let (Value::List { values: av, .. }, Value::List { values: bv, .. }) = (a, b) else {
        unreachable!()
    };
    if av.is_empty() || bv.is_empty() {
        return Ok(Value::Bool(false));
    }
    if av.len().saturating_mul(bv.len()) <= 64 {
        for x in av {
            for y in bv {
                let eq = match (x, y) {
                    (Value::Null, Value::Null) => true,
                    (Value::Null, _) | (_, Value::Null) => false,
                    (x, y) => matches!(sql_compare(x, y)?, Some(Ordering::Equal)),
                };
                if eq {
                    return Ok(Value::Bool(true));
                }
            }
        }
        return Ok(Value::Bool(false));
    }
    let (small, large) = if av.len() <= bv.len() {
        (av, bv)
    } else {
        (bv, av)
    };
    let mut set = std::collections::HashSet::with_capacity(small.len());
    let mut buf = Vec::new();
    for item in small {
        buf.clear();
        crate::exec::join_core::encode_join_key_value(item, true, &mut buf, false);
        set.insert(buf.clone());
    }
    for item in large {
        buf.clear();
        crate::exec::join_core::encode_join_key_value(item, true, &mut buf, false);
        if set.contains(&buf) {
            return Ok(Value::Bool(true));
        }
    }
    Ok(Value::Bool(false))
}

#[inline]
pub(crate) fn cmp_op_matches(ord: Ordering, op: BinaryOp) -> bool {
    match op {
        BinaryOp::Eq => ord == Ordering::Equal,
        BinaryOp::Ne => ord != Ordering::Equal,
        BinaryOp::Lt => ord == Ordering::Less,
        BinaryOp::Le => ord != Ordering::Greater,
        BinaryOp::Gt => ord == Ordering::Greater,
        BinaryOp::Ge => ord != Ordering::Less,
        _ => unreachable!(),
    }
}

pub(crate) fn eval_array_quantified_scalar(
    lhs: &Value,
    op: BinaryOp,
    arr: &Value,
    is_all: bool,
) -> Result<Value> {
    if matches!(arr, Value::Null) {
        return Ok(Value::Null);
    }
    let Value::List { values, .. } = arr else {
        return Err(Error::SqlExec(format!(
            "quantified ANY/ALL expects array on right-hand side, got {}",
            arr.type_name()
        )));
    };
    if values.is_empty() {
        return Ok(Value::Bool(is_all));
    }
    if matches!(lhs, Value::Null) {
        return Ok(Value::Null);
    }
    let mut saw_null = false;
    for item in values {
        match sql_compare(lhs, item)? {
            None => saw_null = true,
            Some(ord) => {
                let m = cmp_op_matches(ord, op);
                if !is_all && m {
                    return Ok(Value::Bool(true));
                }
                if is_all && !m {
                    return Ok(Value::Bool(false));
                }
            }
        }
    }
    if saw_null {
        Ok(Value::Null)
    } else {
        Ok(Value::Bool(is_all))
    }
}

/// Match SQL `LIKE` / `ILIKE`, with `%` for any sequence, `_` for one code point,
/// and `\` to escape the next character. A final `\` is literal.
pub fn like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    LikeMatcher::default().matches(text, pattern, case_insensitive)
}

/// What every text begins with that matches `pattern`.
#[doc(hidden)]
pub fn like_start(pattern: &str) -> String {
    let mut start = String::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '%' | '_' => break,
            '\\' => start.push(chars.next().unwrap_or(c)),
            _ => start.push(c),
        }
    }
    start
}

/// Iteratively collect all contiguous operands of a `BinaryOp::And` or `BinaryOp::Or` tree
/// in exact left-to-right order.
#[doc(hidden)]
pub fn collect_bound_chain<'a>(
    left: &'a BoundExpr,
    right: &'a BoundExpr,
    target: BinaryOp,
) -> Vec<&'a BoundExpr> {
    let mut out = Vec::new();
    let mut stack = vec![right, left];
    while let Some(cur) = stack.pop() {
        if let BoundExpr::Binary { left, op, right } = cur
            && *op == target
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(cur);
        }
    }
    out
}

/// Fold a non-empty list of `BoundExpr`s into a balanced binary tree of `op` nodes
/// (height `ceil(log2(N))`), preserving exact left-to-right leaf order with zero recursion.
pub(crate) fn fold_balanced_bound(mut items: Vec<BoundExpr>, op: BinaryOp) -> BoundExpr {
    debug_assert!(!items.is_empty());
    while items.len() > 1 {
        let mut next = Vec::with_capacity(items.len().div_ceil(2));
        let mut iter = items.into_iter();
        while let Some(left) = iter.next() {
            if let Some(right) = iter.next() {
                next.push(BoundExpr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                });
            } else {
                next.push(left);
            }
        }
        items = next;
    }
    items.pop().unwrap()
}

/// Fold a non-empty list of predicates into a balanced tree, preserving leaf order.
#[doc(hidden)]
pub fn fold_balanced_col_pred(mut items: Vec<ColumnPredicate>, is_and: bool) -> ColumnPredicate {
    debug_assert!(!items.is_empty());
    while items.len() > 1 {
        let mut next = Vec::with_capacity(items.len().div_ceil(2));
        let mut iter = items.into_iter();
        while let Some(left) = iter.next() {
            if let Some(right) = iter.next() {
                next.push(if is_and {
                    ColumnPredicate::And(Box::new(left), Box::new(right))
                } else {
                    ColumnPredicate::Or(Box::new(left), Box::new(right))
                });
            } else {
                next.push(left);
            }
        }
        items = next;
    }
    items.pop().unwrap()
}

/// Split top-level `AND` conjuncts into a flat list iteratively.
pub fn split_conjuncts(expr: &BoundExpr) -> Vec<BoundExpr> {
    let mut out = Vec::new();
    let mut stack = vec![expr];
    while let Some(e) = stack.pop() {
        if let BoundExpr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } = e
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(e.clone());
        }
    }
    out
}

/// Combine conjuncts back into a balanced `AND` expression.
pub fn combine_conjuncts(exprs: Vec<BoundExpr>) -> Option<BoundExpr> {
    if exprs.is_empty() {
        return None;
    }
    Some(fold_balanced_bound(exprs, BinaryOp::And))
}

/// Try converting a `BoundExpr` (whose `ColumnRef` indices already match the projected Arrow batch
/// columns) into a vectorized `ColumnPredicate` for `ArrowPaxBatch::filter_with_predicate`.
pub fn try_to_column_predicate(
    expr: &BoundExpr,
    batch_col_types: &[DataType],
    params: &[Value],
) -> Option<ColumnPredicate> {
    match expr {
        BoundExpr::IsNull(inner) => match inner.as_ref() {
            BoundExpr::ColumnRef { index, .. } => Some(ColumnPredicate::IsNull { col: *index }),
            _ => None,
        },
        BoundExpr::IsNotNull(inner) => match inner.as_ref() {
            BoundExpr::ColumnRef { index, .. } => Some(ColumnPredicate::IsNotNull { col: *index }),
            _ => None,
        },
        BoundExpr::Binary {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => {
            let chain = collect_bound_chain(left, right, *op);
            let mut preds = Vec::with_capacity(chain.len());
            for item in chain {
                preds.push(try_to_column_predicate(item, batch_col_types, params)?);
            }
            Some(fold_balanced_col_pred(preds, *op == BinaryOp::And))
        }
        BoundExpr::Binary { left, op, right } => {
            let (col_idx, raw_val, effective_op) = match (left.as_ref(), right.as_ref()) {
                (BoundExpr::ColumnRef { index, .. }, rhs) => {
                    let v = eval_constant_expr(rhs, params)?;
                    (*index, v, *op)
                }
                (lhs, BoundExpr::ColumnRef { index, .. }) => {
                    let v = eval_constant_expr(lhs, params)?;
                    let flipped = match op {
                        BinaryOp::Eq => BinaryOp::Eq,
                        BinaryOp::Ne => BinaryOp::Ne,
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::Le => BinaryOp::Ge,
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::Ge => BinaryOp::Le,
                        _ => return None,
                    };
                    (*index, v, flipped)
                }
                _ => return None,
            };
            let target_ty = *batch_col_types.get(col_idx)?;
            let source_ty = value_data_type(&raw_val)?;
            let (value, order) = match (source_ty, target_ty) {
                (source, target) if source == target => (raw_val, Ordering::Equal),
                (DataType::VarChar, DataType::Timestamp) => {
                    (coerce_value(raw_val, target_ty).ok()?, Ordering::Equal)
                }
                _ => numeric_comparison_pivot(&raw_val, target_ty)?,
            };
            let adjusted_op = match (order, effective_op) {
                (Ordering::Equal, op) => op,
                // No typed column value between the pivot and the original
                // constant exists. Translate comparison bounds accordingly.
                (Ordering::Less, BinaryOp::Lt | BinaryOp::Le) => BinaryOp::Le,
                (Ordering::Less, BinaryOp::Gt | BinaryOp::Ge) => BinaryOp::Gt,
                (Ordering::Greater, BinaryOp::Lt | BinaryOp::Le) => BinaryOp::Lt,
                (Ordering::Greater, BinaryOp::Gt | BinaryOp::Ge) => BinaryOp::Ge,
                (_, BinaryOp::Eq | BinaryOp::Ne) => {
                    // This constant cannot equal any non-NULL value of the
                    // column type. Keep a NULL result for NULL inputs.
                    let eq = Box::new(ColumnPredicate::Eq {
                        col: col_idx,
                        value: value.clone(),
                    });
                    let ne = Box::new(ColumnPredicate::Ne {
                        col: col_idx,
                        value,
                    });
                    return Some(if effective_op == BinaryOp::Eq {
                        ColumnPredicate::And(eq, ne)
                    } else {
                        ColumnPredicate::Or(eq, ne)
                    });
                }
                _ => return None,
            };
            Some(match adjusted_op {
                BinaryOp::Eq => ColumnPredicate::Eq {
                    col: col_idx,
                    value,
                },
                BinaryOp::Ne => ColumnPredicate::Ne {
                    col: col_idx,
                    value,
                },
                BinaryOp::Lt => ColumnPredicate::Lt {
                    col: col_idx,
                    value,
                },
                BinaryOp::Le => ColumnPredicate::Le {
                    col: col_idx,
                    value,
                },
                BinaryOp::Gt => ColumnPredicate::Gt {
                    col: col_idx,
                    value,
                },
                BinaryOp::Ge => ColumnPredicate::Ge {
                    col: col_idx,
                    value,
                },
                _ => return None,
            })
        }
        _ => None,
    }
}

/// Try converting a `BoundExpr` targeting a base table schema into a `ColumnPredicate`
/// for DBSP materialized views (no runtime params allowed).
pub fn try_to_view_predicate(expr: &BoundExpr, schema: &TableSchema) -> Option<ColumnPredicate> {
    let col_types: Vec<DataType> = schema.columns.iter().map(|c| c.data_type).collect();
    try_to_column_predicate(expr, &col_types, &[])
}

/// Evaluate an expression if it contains no `ColumnRef`s.
pub fn eval_constant_expr(expr: &BoundExpr, params: &[Value]) -> Option<Value> {
    if expr.has_udf() {
        return None;
    }
    let mut cols = BTreeSet::new();
    expr.collect_col_refs(&mut cols);
    if !cols.is_empty() {
        return None;
    }
    eval_expr(expr, &[], params).ok()
}
